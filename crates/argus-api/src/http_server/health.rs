//! Liveness (`/health`) and readiness (`/ready`) probes.
//!
//! Both fold database and ingestor checks into one verdict, but track
//! different signals: `/health` poll-loop liveness (last completed cycle),
//! `/ready` block-indexing progress — so upstream stalls surface on `/ready`
//! alone and the two endpoints can disagree by design.

use std::time::Duration;

use axum::{
    extract::State,
    http::StatusCode,
    response::{IntoResponse, Json},
};
use serde_json::json;

use super::ApiState;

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

/// Reports liveness: the database responds and the poll loop completed an
/// ingestion cycle within the staleness threshold (none yet counts as fresh).
pub async fn health(State(state): State<ApiState>) -> impl IntoResponse {
    let db_ok = state.repo.health_check().await.is_ok();

    let metrics = state.app_metrics.metrics.read().await;
    let reference = metrics.last_poll_ok_at.unwrap_or(metrics.start_time);
    let ingestor_ok = reference.elapsed()
        <= Duration::from_secs(state.config.server.health_staleness_threshold_secs);
    drop(metrics);

    probe_response(db_ok, if ingestor_ok { "ok" } else { "stale" }, "ok", "unhealthy")
}

/// Reports readiness: the database responds and the ingestor processed at
/// least one block recently (`starting` until then, `stale` afterwards).
pub async fn ready(State(state): State<ApiState>) -> impl IntoResponse {
    let db_ok = state.repo.health_check().await.is_ok();

    let threshold = Duration::from_secs(state.config.server.health_staleness_threshold_secs);
    let metrics = state.app_metrics.metrics.read().await;
    let ingestor = if metrics.latest_processed_block == 0 {
        "starting"
    } else if metrics.last_progress_at.is_none_or(|t| t.elapsed() > threshold) {
        "stale"
    } else {
        "ok"
    };
    drop(metrics);

    probe_response(db_ok, ingestor, "ready", "not_ready")
}
