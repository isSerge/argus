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
    matches!(tokio::time::timeout(DB_PROBE_TIMEOUT, state.repo.health_check()).await, Ok(Ok(())))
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

/// Logs only verdict flips: `warn!` entering unhealthy, `info!` on recovery;
/// `flag` is initialized to the expected boot side (healthy / not-ready) so
/// that first matching observation stays silent.
fn log_flip(
    flag: &AtomicBool,
    probe: &'static str,
    ok: bool,
    db_status: &'static str,
    ingestor: &str,
    secs_since_progress: Option<u64>,
) {
    match (flag.swap(ok, Ordering::Relaxed), ok) {
        (true, false) => tracing::warn!(
            probe,
            database = db_status,
            ingestor,
            secs_since_progress,
            "Health probe transitioned to unhealthy"
        ),
        (false, true) => tracing::info!(
            probe,
            database = db_status,
            ingestor,
            secs_since_progress,
            "Health probe recovered"
        ),
        _ => {}
    }
}

/// Reports liveness: the database responds and the poll loop or block
/// pipeline progressed within the staleness threshold (`last_poll_ok_at` /
/// `last_progress_at`, falling back to `start_time` before the first signal).
pub async fn health(State(state): State<ApiState>) -> impl IntoResponse {
    let db_ok = check_db(&state).await;

    let metrics = state.app_metrics.metrics.read().await;
    let reference = metrics.last_poll_ok_at.max(metrics.last_progress_at).unwrap_or(metrics.start_time);
    let ingestor_ok = reference.elapsed()
        <= Duration::from_secs(state.config.server.health_staleness_threshold_secs);
    let secs_since_progress = metrics.last_progress_at.map(|t| t.elapsed().as_secs());

    let ingestor = if ingestor_ok { "ok" } else { "stale" };
    let response = probe_response(db_ok, ingestor, "ok", "unhealthy");
    log_flip(
        &state.health_ok,
        "health",
        response.0 == StatusCode::OK,
        if db_ok { "ok" } else { "error" },
        ingestor,
        secs_since_progress,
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
        response.0 == StatusCode::OK,
        if db_ok { "ok" } else { "error" },
        ingestor,
        secs_since_progress,
    );
    response
}
