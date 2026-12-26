//! HTTP server module

mod abi;
mod actions;
mod auth;
mod error;
mod health;
mod monitors;
mod status;
#[cfg(test)]
mod test_support;

use std::{future::Future, net::SocketAddr, sync::Arc, sync::atomic::AtomicBool};

use abi::{delete_abi, get_abi_by_name, list_abis, upload_abi};
use actions::{create_action, delete_action, get_action_details, get_actions, update_action};
use argus_core::{config::AppConfig, metrics::AppMetrics, persistence::traits::AppRepository};
use argus_monitor::{MonitorPersistenceValidator, MonitorValidator};
use auth::auth;
use axum::{
    Router, middleware,
    routing::{delete, get, patch, post, put},
};
use error::ApiError;
use monitors::{
    create_monitor, delete_monitor, get_monitor_details, get_monitors, update_monitor,
    update_monitor_status,
};
use status::status;
use tokio::sync::watch;

/// Shared application state for the HTTP server.
#[derive(Clone)]
pub struct ApiState {
    /// The application configuration.
    config: Arc<AppConfig>,
    /// The application repository.
    repo: Arc<dyn AppRepository>,
    /// The application metrics.
    app_metrics: AppMetrics,
    /// A channel to notify configuration changes.
    config_tx: watch::Sender<()>,
    /// Shared persistence validator used by handlers to validate payloads.
    monitor_persistence_validator: Arc<MonitorPersistenceValidator>,
    /// Probe flip trackers: `/health` boots `true`, `/ready` `false`, so the
    /// first observation on the expected boot side stays silent.
    health_ok: Arc<AtomicBool>,
    ready_ok: Arc<AtomicBool>,
}

impl ApiState {
    /// Signals the supervisor to reload monitors after a persisted write.
    ///
    /// A dead receiver means the supervisor loop has exited (shutdown): the write is already
    /// persisted, so this only warns — the change applies after restart. Action writes signal
    /// too, but the reload never reads actions: they are a startup snapshot, applied on restart.
    fn notify_config_change(&self, op: &str) {
        signal_config_change(&self.config_tx, op);
    }
}

/// Free-fn form of [`ApiState::notify_config_change`], drivable without an `ApiState`.
fn signal_config_change(config_tx: &watch::Sender<()>, op: &str) {
    if config_tx.send(()).is_err() {
        tracing::warn!(
            op,
            "Configuration change persisted, but the supervisor is not running; it will apply after restart"
        );
    }
}

/// Runs the HTTP server until `shutdown` resolves; then stops accepting connections, lets
/// in-flight requests finish, and returns.
pub async fn run_server_from_config(
    config: Arc<AppConfig>,
    repo: Arc<dyn AppRepository>,
    app_metrics: AppMetrics,
    config_tx: watch::Sender<()>,
    monitor_validator: Arc<MonitorValidator>,
    shutdown: impl Future<Output = ()> + Send + 'static,
) {
    let addr: SocketAddr =
        config.server.listen_address.parse().expect("Invalid server.listen_address format");

    if config.server.api_key.is_none() {
        panic!("`server.api_key` or `ARGUS_API_KEY` must be set to run the API server");
    }

    // Create a shared persistence validator using the repo and provided business
    // validator.
    let monitor_persistence_validator = Arc::new(MonitorPersistenceValidator::new(
        repo.clone(),
        &config.network_id,
        monitor_validator.clone(),
    ));

    let state = ApiState {
        config,
        repo,
        app_metrics,
        config_tx,
        monitor_persistence_validator,
        health_ok: Arc::new(AtomicBool::new(true)),
        ready_ok: Arc::new(AtomicBool::new(false)),
    };

    let app = Router::new()
        .route("/health", get(health::health))
        .route("/ready", get(health::ready))
        .route("/status", get(status))
        // Monitors routes
        .route(
            "/monitors",
            post(create_monitor).route_layer(middleware::from_fn_with_state(state.clone(), auth)),
        )
        .route("/monitors", get(get_monitors))
        .route("/monitors/{id}", get(get_monitor_details))
        .route(
            "/monitors/{id}",
            delete(delete_monitor).route_layer(middleware::from_fn_with_state(state.clone(), auth)),
        )
        .route(
            "/monitors/{id}",
            put(update_monitor).route_layer(middleware::from_fn_with_state(state.clone(), auth)),
        )
        .route(
            "/monitors/{id}/status",
            patch(update_monitor_status)
                .route_layer(middleware::from_fn_with_state(state.clone(), auth)),
        )
        // ABI routes
        .route(
            "/abis",
            post(upload_abi).route_layer(middleware::from_fn_with_state(state.clone(), auth)),
        )
        .route("/abis", get(list_abis))
        .route("/abis/{name}", get(get_abi_by_name))
        .route(
            "/abis/{name}",
            delete(delete_abi).route_layer(middleware::from_fn_with_state(state.clone(), auth)),
        )
        // Actions routes
        .route("/actions", get(get_actions))
        .route("/actions/{id}", get(get_action_details))
        .route(
            "/actions",
            post(create_action).route_layer(middleware::from_fn_with_state(state.clone(), auth)),
        )
        .route(
            "/actions/{id}",
            put(update_action).route_layer(middleware::from_fn_with_state(state.clone(), auth)),
        )
        .route(
            "/actions/{id}",
            delete(delete_action).route_layer(middleware::from_fn_with_state(state.clone(), auth)),
        )
        .with_state(state);

    let listener = tokio::net::TcpListener::bind(addr).await.expect("Failed to bind address");

    tracing::info!("HTTP server listening on {}", addr);

    axum::serve(listener, app.into_make_service())
        .with_graceful_shutdown(async move {
            shutdown.await;
            tracing::info!("HTTP server shutting down; draining in-flight requests.");
        })
        .await
        .expect("Server failed");

    tracing::info!("HTTP server stopped; in-flight requests drained.");
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::http_server::test_support::capture;
    use tracing::Level;

    #[test]
    fn signal_config_change_reaches_a_live_receiver() {
        let (tx, rx) = watch::channel(());

        signal_config_change(&tx, "create_monitor");

        assert!(rx.has_changed().unwrap());
    }

    #[test]
    fn signal_config_change_warns_once_when_the_supervisor_is_gone() {
        let (tx, rx) = watch::channel(());
        drop(rx);

        let events = capture(|| signal_config_change(&tx, "create_monitor"));

        assert_eq!(events.len(), 1);
        assert_eq!(events[0].0, Level::WARN);
        assert!(events[0].1.contains("supervisor is not running"));
    }
}
