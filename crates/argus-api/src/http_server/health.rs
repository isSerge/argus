//! Liveness (`/health`) and readiness (`/ready`) probes.
//!
//! Both fold database and ingestor checks into one verdict, but track
//! different signals: `/health` poll-loop liveness (last completed cycle),
//! `/ready` block-indexing progress — so upstream stalls surface on `/ready`
//! alone and the two endpoints can disagree by design.

use std::{
    sync::atomic::{AtomicBool, Ordering},
    time::Duration,
};

use axum::{
    extract::State,
    http::StatusCode,
    response::{IntoResponse, Json},
};
use serde_json::json;

use super::ApiState;

// Bounded so a hung DB returns `error` before the container `HEALTHCHECK` curl timeout expires.
const DB_PROBE_TIMEOUT: Duration = Duration::from_secs(3);

async fn check_db(state: &ApiState) -> bool {
    check_db_future(state.repo.health_check()).await
}

// Split from `check_db` so tests can drive a synthetic future through the same
// timeout path under paused time instead of stubbing the whole repo.
async fn check_db_future(
    fut: impl std::future::Future<Output = Result<(), argus_core::persistence::PersistenceError>>,
) -> bool {
    match tokio::time::timeout(DB_PROBE_TIMEOUT, fut).await {
        Ok(Ok(())) => true,
        Ok(Err(_)) => false,
        Err(_) => {
            tracing::warn!(timeout_secs = DB_PROBE_TIMEOUT.as_secs(), "DB health check timed out");
            false
        }
    }
}

/// Builds one probe verdict: 200/`ok_status` only when the database is up and
/// the ingestor reads `"ok"`; any other ingestor value still renders verbatim
/// in the 503 body so callers can distinguish `starting` from `stale`.
fn probe_response(
    db_ok: bool,
    ingestor: &str,
    ok_status: &str,
    err_status: &str,
) -> (StatusCode, Json<serde_json::Value>) {
    if db_ok && ingestor == "ok" {
        (
            StatusCode::OK,
            Json(json!({ "status": ok_status, "checks": { "database": "ok", "ingestor": "ok" } })),
        )
    } else {
        (
            StatusCode::SERVICE_UNAVAILABLE,
            Json(json!({
                "status": err_status,
                "checks": {
                    "database": if db_ok { "ok" } else { "error" },
                    "ingestor": ingestor,
                }
            })),
        )
    }
}

/// Logs only verdict flips: `warn!` entering unhealthy, `info!` with `up_msg`
/// on recovery. Boot-side silence is provided by the initial values on
/// [`super::ApiState::health_ok`] / [`super::ApiState::ready_ok`]; `up_msg`
/// varies by endpoint because first-ever readiness is not a "recovery".
fn log_flip(
    flag: &AtomicBool,
    probe: &'static str,
    up_msg: &'static str,
    ok: bool,
    db_status: &'static str,
    ingestor: &str,
    secs_since_activity: Option<u64>,
) {
    match (flag.swap(ok, Ordering::Relaxed), ok) {
        (true, false) => tracing::warn!(
            probe,
            database = db_status,
            ingestor,
            secs_since_activity,
            "Health probe transitioned to unhealthy"
        ),
        (false, true) => {
            tracing::info!(probe, database = db_status, ingestor, secs_since_activity, "{up_msg}")
        }
        _ => {}
    }
}

/// Reports liveness: the database responds and the poll loop or block
/// pipeline progressed within the staleness threshold (`last_poll_ok_at` /
/// `last_progress_at`, falling back to `start_time` before the first signal).
pub async fn health(State(state): State<ApiState>) -> impl IntoResponse {
    let db_ok = check_db(&state).await;

    let metrics = state.app_metrics.metrics.read().await;
    let reference =
        metrics.last_poll_ok_at.max(metrics.last_progress_at).unwrap_or(metrics.start_time);
    let ingestor_ok = reference.elapsed()
        <= Duration::from_secs(state.config.server.health_staleness_threshold_secs);
    let age_secs = reference.elapsed().as_secs();

    let ingestor = if ingestor_ok { "ok" } else { "stale" };
    let response = probe_response(db_ok, ingestor, "ok", "unhealthy");
    log_flip(
        &state.health_ok,
        "health",
        "Health probe recovered",
        response.0 == StatusCode::OK,
        if db_ok { "ok" } else { "error" },
        ingestor,
        Some(age_secs),
    );
    response
}

/// Reports readiness: the database responds and the ingestor processed at
/// least one block recently (`starting` until then, `stale` afterwards).
pub async fn ready(State(state): State<ApiState>) -> impl IntoResponse {
    let db_ok = check_db(&state).await;

    let threshold = Duration::from_secs(state.config.server.health_staleness_threshold_secs);
    let metrics = state.app_metrics.metrics.read().await;
    let secs_since_progress = metrics.last_progress_at.map(|t| t.elapsed().as_secs());
    let ingestor = match metrics.last_progress_at {
        None => "starting",
        Some(t) if t.elapsed() > threshold => "stale",
        Some(_) => "ok",
    };

    let response = probe_response(db_ok, ingestor, "ready", "not_ready");
    log_flip(
        &state.ready_ok,
        "ready",
        "Readiness probe became ready",
        response.0 == StatusCode::OK,
        if db_ok { "ok" } else { "error" },
        ingestor,
        secs_since_progress,
    );
    response
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::{
        fmt,
        sync::{Arc, Mutex},
    };
    use tracing::{
        Event, Id, Level, Metadata, Subscriber,
        field::{Field, Visit},
        span::{Attributes, Record},
        subscriber::{set_default, with_default},
    };

    /// `(level, message)` pairs of every event dispatched while installed;
    /// hand-rolled to avoid a `tracing-subscriber` dev-dependency.
    #[derive(Clone, Default)]
    struct Recording(Arc<Mutex<Vec<(Level, String)>>>);

    struct RecordingSubscriber(Recording);

    impl Subscriber for RecordingSubscriber {
        fn enabled(&self, _: &Metadata<'_>) -> bool {
            true
        }

        fn new_span(&self, _: &Attributes<'_>) -> Id {
            Id::from_u64(1)
        }

        fn record_follows_from(&self, _: &Id, _: &Id) {}

        fn record(&self, _: &Id, _: &Record<'_>) {}

        fn event(&self, event: &Event<'_>) {
            let mut visitor = MessageVisitor(String::new());
            event.record(&mut visitor);
            let Recording(events) = &self.0;
            events.lock().unwrap().push((*event.metadata().level(), visitor.0));
        }

        fn enter(&self, _: &Id) {}
        fn exit(&self, _: &Id) {}
    }

    struct MessageVisitor(String);

    impl Visit for MessageVisitor {
        fn record_debug(&mut self, field: &Field, value: &dyn fmt::Debug) {
            if field.name() == "message" {
                self.0 = format!("{value:?}");
            }
        }
    }

    fn capture(flip: impl FnOnce()) -> Vec<(Level, String)> {
        let recording = Recording::default();
        with_default(RecordingSubscriber(recording.clone()), flip);
        recording.0.lock().unwrap().clone()
    }

    fn drive(
        probe: &'static str,
        up_msg: &'static str,
        boot: bool,
        seq: &[bool],
    ) -> Vec<(Level, String)> {
        let flag = AtomicBool::new(boot);
        capture(|| {
            for &ok in seq {
                log_flip(&flag, probe, up_msg, ok, "ok", "ok", Some(0));
            }
        })
    }

    #[test]
    fn same_state_is_silent() {
        assert!(drive("health", "Health probe recovered", true, &[true, true]).is_empty());
        assert!(drive("ready", "Readiness probe became ready", false, &[false, false]).is_empty());
    }

    #[test]
    fn healthy_to_unhealthy_emits_warn() {
        let events = drive("health", "Health probe recovered", true, &[false]);
        assert_eq!(events, [(Level::WARN, "Health probe transitioned to unhealthy".to_owned())]);
    }

    #[test]
    fn recovery_emits_info_with_probe_specific_message() {
        let events = drive("health", "Health probe recovered", false, &[true]);
        assert_eq!(events, [(Level::INFO, "Health probe recovered".to_owned())]);

        let events = drive("ready", "Readiness probe became ready", false, &[true]);
        assert_eq!(events, [(Level::INFO, "Readiness probe became ready".to_owned())]);
    }

    #[tokio::test(start_paused = true)]
    async fn db_probe_timeout_returns_false_and_warns() {
        let start = tokio::time::Instant::now();
        let recording = Recording::default();
        // Thread-scoped default survives the `.await`; the closure-based
        // `with_default` helper cannot span one.
        let _guard = set_default(RecordingSubscriber(recording.clone()));

        let ok = check_db_future(std::future::pending::<
            Result<(), argus_core::persistence::PersistenceError>,
        >())
        .await;

        assert!(!ok);
        assert_eq!(start.elapsed(), DB_PROBE_TIMEOUT);
        let events = recording.0.lock().unwrap().clone();
        assert_eq!(events, [(Level::WARN, "DB health check timed out".to_owned())]);
    }
}
