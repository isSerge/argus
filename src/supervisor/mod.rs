//! The Supervisor module manages the lifecycle of the Argus application.
//!
//! This module implements the **Supervisor Pattern**, a design pattern used to
//! manage the lifecycle of multiple, concurrent, long-running services. It acts
//! as the top-level owner of all major components of the application, such as
//! the data source, block processor, and filtering engine.
//!
//! ## Responsibilities
//!
//! - **Initialization**: The `SupervisorBuilder` constructs and "wires" all
//!   services together, injecting necessary dependencies like configuration and
//!   database connections.
//! - **Lifecycle Management**: The `Supervisor` starts all services and manages
//!   their lifetimes.
//! - **Graceful Shutdown**: It listens for shutdown signals (like Ctrl+C or
//!   SIGTERM) and orchestrates a clean shutdown of all managed services.
//! - **Task Supervision**: It monitors the health of each service. If a
//!   critical service fails (panics or returns an error), the supervisor will
//!   shut down all other services to ensure the application exits cleanly
//!   rather than continuing in a partially-functional state.

mod builder;

use std::{collections::HashMap, future::Future, sync::Arc, time::Duration};

use argus_api::http_server;
use argus_core::{
    config::AppConfig,
    models::{BlockData, CorrelatedBlockData, monitor::Monitor, monitor_match::MonitorMatch},
    persistence::{
        error::PersistenceError,
        traits::{AppRepository, KeyValueStore, OutboxRepository},
    },
    providers::traits::{DataSource, DataSourceError},
};
use argus_dispatch::{ActionDispatcher, error::ActionDispatcherError};
use argus_engine::{
    alert_manager::AlertManager, block_ingestor::BlockIngestor, block_processor::BlockProcessor,
    filtering::FilteringEngine, outbox_processor::OutboxProcessor,
};
use argus_monitor::{MonitorManager, MonitorValidationError, MonitorValidator};
use argus_providers::rpc::ProviderError;
use builder::SupervisorBuilder;
use thiserror::Error;
use tokio::{signal, sync::mpsc, task::JoinSet};

use crate::context::AppMetrics;

/// Represents the set of errors that can occur during the supervisor's
/// operation.
#[derive(Debug, Error)]
pub enum SupervisorError {
    /// A required configuration was not provided to the `SupervisorBuilder`.
    #[error("Missing configuration for Supervisor")]
    MissingConfig,

    /// A state repository was not provided to the `SupervisorBuilder`.
    #[error("Missing state repository for Supervisor")]
    MissingStateRepository,

    /// An app metrics was not provided to the `SupervisorBuilder`.
    #[error("Missing app metrics for Supervisor")]
    MissingAppMetrics,

    /// An ABI service was not provided to the `SupervisorBuilder`.
    #[error("Missing ABI service for Supervisor")]
    MissingAbiService,

    /// A notification service was not provided to the `SupervisorBuilder`.
    #[error("Missing notification service for Supervisor")]
    MissingNotificationService,

    /// A data source was not provided to the `SupervisorBuilder`.
    #[error("Missing data source for Supervisor")]
    MissingDataSource,

    /// An error occurred while trying to load monitors from the state
    /// repository.
    #[error("Failed to load monitors from state repository: {0}")]
    MonitorLoadError(#[from] PersistenceError),

    /// A critical error occurred in the data source during block fetching.
    #[error("Data source error: {0}")]
    DataSourceError(#[from] DataSourceError),

    /// The channel for communicating with a downstream service was closed
    /// unexpectedly.
    #[error("Channel closed")]
    ChannelClosed,

    /// An error occurred during monitor validation.
    #[error("Monitor validation error: {0}")]
    MonitorValidationError(#[from] MonitorValidationError),

    /// An error occurred due to an invalid configuration.
    #[error("Invalid configuration: {0}")]
    InvalidConfiguration(String),

    /// A script compiler was not provided to the `SupervisorBuilder`.
    #[error("Missing script compiler for Supervisor")]
    MissingScriptCompiler,

    /// An error occurred while trying to create a provider.
    #[error("Provider creation failed: {0}")]
    ProviderError(#[from] ProviderError),

    /// A provider was not provided to the `SupervisorBuilder`.
    #[error("Missing provider for Supervisor")]
    MissingProvider,

    /// An error occurred in the action dispatcher.
    #[error("Action dispatcher error: {0}")]
    ActionDispatcher(#[from] ActionDispatcherError),
}

/// Names every supervised task so a forced drain can say which ones straggled.
type Roles = HashMap<tokio::task::Id, &'static str>;

fn spawn(
    tasks: &mut JoinSet<()>,
    roles: &mut Roles,
    role: &'static str,
    task: impl Future<Output = ()> + Send + 'static,
) {
    let id = tasks.spawn(task).id();
    roles.insert(id, role);
}

fn log_join_failure(joined: Result<(), tokio::task::JoinError>) {
    if let Err(e) = joined {
        tracing::error!("A supervised task failed during shutdown: {e}");
    }
}

/// One wall-clock budget for the whole shutdown: the drain may spend up to three quarters,
/// cleanup gets the rest, and a phase that outlives it is abandoned.
struct Shutdown {
    start: tokio::time::Instant,
    drain_by: tokio::time::Instant,
    deadline: tokio::time::Instant,
}

/// How the supervised tasks stopped.
enum Drain {
    Graceful,
    /// The tasks aborted at the drain deadline.
    Forced {
        stragglers: Vec<&'static str>,
    },
}

impl Shutdown {
    fn start(timeout: Duration) -> Self {
        let start = tokio::time::Instant::now();
        Self { start, drain_by: start + timeout.mul_f64(0.75), deadline: start + timeout }
    }

    fn exhausted(&self) -> bool {
        tokio::time::Instant::now() >= self.deadline
    }

    fn elapsed_ms(&self) -> u128 {
        self.start.elapsed().as_millis()
    }

    fn budget_ms(&self) -> u128 {
        (self.deadline - self.start).as_millis()
    }

    /// Joins `tasks` until `drain_by`, then aborts and joins the rest. Finished tasks are not
    /// stragglers; panics are logged, never propagated.
    async fn drain(&self, tasks: &mut JoinSet<()>, roles: &Roles) -> Drain {
        let drained = tokio::time::timeout_at(self.drain_by, async {
            while let Some(res) = tasks.join_next_with_id().await {
                log_join_failure(res.map(|_| ()));
            }
        })
        .await
        .is_ok();
        if drained {
            return Drain::Graceful;
        }
        tasks.abort_all();
        let mut stragglers = Vec::new();
        while let Some(res) = tasks.join_next_with_id().await {
            match res {
                Ok((_, ())) => {}
                Err(e) if e.is_cancelled() => {
                    stragglers.push(roles.get(&e.id()).copied().unwrap_or("unnamed task"));
                }
                Err(e) => log_join_failure(Err(e)),
            }
        }
        if stragglers.is_empty() { Drain::Graceful } else { Drain::Forced { stragglers } }
    }

    /// Runs `cleanup` if budget remains, logging its start and its cut at the deadline; `None`
    /// when it did not run to completion.
    async fn cleanup<F: Future>(&self, cleanup: F) -> Option<F::Output> {
        if self.exhausted() {
            tracing::warn!(
                elapsed_ms = self.elapsed_ms(),
                budget_ms = self.budget_ms(),
                "Shutdown budget exhausted; cleanup skipped."
            );
            return None;
        }
        tracing::info!("Starting graceful resource cleanup...");
        match tokio::time::timeout_at(self.deadline, cleanup).await {
            Ok(output) => Some(output),
            Err(_) => {
                tracing::warn!(
                    elapsed_ms = self.elapsed_ms(),
                    budget_ms = self.budget_ms(),
                    "Cleanup cut short at the shutdown deadline."
                );
                None
            }
        }
    }
}

/// The primary runtime manager for the application.
///
/// The Supervisor owns all the major components (services) and is responsible
/// for their startup, shutdown, and health monitoring. Once `run` is called, it
/// becomes
///  the main process loop for the entire application.
pub struct Supervisor<T: AppRepository + KeyValueStore + OutboxRepository + 'static> {
    /// Shared application configuration.
    config: Arc<AppConfig>,

    /// The persistent state repository for managing application state.
    state: Arc<T>,

    /// The shared application metrics.
    app_metrics: AppMetrics,

    /// The data source for fetching new blockchain data (e.g., from an RPC
    /// endpoint).
    data_source: Arc<dyn DataSource>,

    /// The service responsible for matching decoded data against user-defined
    /// monitors.
    filtering: Arc<dyn FilteringEngine>,

    /// The alert manager that handles sending alerts based on
    /// matched monitors.
    alert_manager: Arc<AlertManager<T>>,

    /// A token used to signal a graceful shutdown to all supervised tasks.
    cancellation_token: tokio_util::sync::CancellationToken,

    /// A set of all spawned tasks that the supervisor is actively managing.
    join_set: JoinSet<()>,

    /// The manager responsible for handling monitors.
    monitor_manager: Arc<MonitorManager>,

    /// Shared monitor validator for validating monitor configs in HTTP
    /// handlers.
    monitor_validator: Arc<MonitorValidator>,

    /// The action dispatcher responsible for executing actions based on monitor
    /// matches.
    action_dispatcher: Arc<ActionDispatcher>,
}

impl<T: AppRepository + KeyValueStore + OutboxRepository + 'static> Supervisor<T> {
    /// Creates a new Supervisor instance with all its required components.
    ///
    /// This is typically called by the `SupervisorBuilder` after it has
    /// assembled all the necessary dependencies.
    #[allow(clippy::too_many_arguments)]
    pub fn new(
        config: AppConfig,
        state: Arc<T>,
        app_metrics: AppMetrics,
        data_source: Box<dyn DataSource>,
        filtering: Arc<dyn FilteringEngine>,
        alert_manager: Arc<AlertManager<T>>,
        monitor_manager: Arc<MonitorManager>,
        monitor_validator: Arc<MonitorValidator>,
        action_dispatcher: Arc<ActionDispatcher>,
    ) -> Self {
        Self {
            config: Arc::new(config),
            state,
            app_metrics,
            data_source: Arc::from(data_source),
            filtering,
            alert_manager,
            cancellation_token: tokio_util::sync::CancellationToken::new(),
            join_set: JoinSet::new(),
            monitor_manager,
            monitor_validator,
            action_dispatcher,
        }
    }

    /// Starts the supervisor and all its managed services.
    ///
    /// This method is the main entry point for the application's runtime. It
    /// performs the following steps:
    /// 1. Listens for `SIGINT` (Ctrl+C) and `SIGTERM` alongside task health.
    /// 2. Spawns the `FilteringEngine` as a long-running background task.
    /// 3. Enters the main `select!` loop, which concurrently:
    ///    - Listens for the shutdown signal.
    ///    - Monitors the health of all spawned tasks via the `JoinSet`.
    /// 4. Upon shutdown, it joins the tasks and cleans up within one `shutdown_timeout` budget,
    ///    of which the drain may spend up to three quarters.
    pub async fn run(mut self) -> Result<(), SupervisorError> {
        // Process signals are inputs to the supervision loop, not supervised services: a task
        // failure must not wait on a signal listener to drain.
        #[cfg(unix)]
        let signal_received = async {
            let interrupt = signal::unix::signal(signal::unix::SignalKind::interrupt());
            let terminate = signal::unix::signal(signal::unix::SignalKind::terminate());
            match (interrupt, terminate) {
                (Ok(mut interrupt), Ok(mut terminate)) => tokio::select! {
                    _ = interrupt.recv() => "SIGINT (Ctrl+C)",
                    _ = terminate.recv() => "SIGTERM",
                },
                (Err(e), _) | (_, Err(e)) => panic!("Failed to register signal handler: {e}"),
            }
        };
        #[cfg(not(unix))]
        let signal_received = async {
            let _ = signal::ctrl_c().await;
            "SIGINT (Ctrl+C)"
        };
        tokio::pin!(signal_received);

        // --- Service Initialization ---
        let mut roles = Roles::new();

        // Create the channel that connects the BlockIngestor to the BlockProcessor.
        let (raw_blocks_tx, raw_blocks_rx) =
            mpsc::channel::<BlockData>(self.config.block_chunk_size as usize * 2);

        // Create the channel that connects the BlockProcessor to the FilteringEngine.
        let (correlated_blocks_tx, correlated_blocks_rx) =
            mpsc::channel::<CorrelatedBlockData>(self.config.block_chunk_size as usize * 2);

        // Create the channel that connects the FilteringEngine to the AlertManager.
        let (monitor_matches_tx, mut monitor_matches_rx) =
            mpsc::channel::<Vec<MonitorMatch>>(self.config.notification_channel_capacity as usize);

        // Create the channel for configuration updates.
        let (config_tx, mut config_rx) = tokio::sync::watch::channel(());

        // Spawn the HTTP server as a background task if enabled.
        if self.config.server.api_key.is_some() {
            tracing::info!("Starting HTTP server...");
            let server_config_clone = Arc::clone(&self.config);
            let server_repo_clone = Arc::clone(&self.state);
            let monitor_validator_clone = Arc::clone(&self.monitor_validator);
            let app_metrics_clone = self.app_metrics.clone();
            let http_shutdown = self.cancellation_token.clone().cancelled_owned();
            spawn(&mut self.join_set, &mut roles, "HTTP server", async move {
                http_server::run_server_from_config(
                    server_config_clone,
                    server_repo_clone,
                    app_metrics_clone,
                    config_tx,
                    monitor_validator_clone,
                    http_shutdown,
                )
                .await;
            });
        } else {
            tracing::warn!("HTTP server is disabled because no API key is configured.");
        }

        // --- Task Spawning ---

        // Spawn the BlockIngestor service.
        let block_ingestor = BlockIngestor::new(
            Arc::clone(&self.config),
            Arc::clone(&self.state),
            self.app_metrics.clone(),
            Arc::clone(&self.data_source),
            Arc::clone(&self.filtering),
            raw_blocks_tx,
            self.cancellation_token.clone(),
        );
        spawn(&mut self.join_set, &mut roles, "block ingestor", async move {
            block_ingestor.run().await;
        });

        // Spawn the BlockProcessor service.
        let block_processor = BlockProcessor::new(
            Arc::clone(&self.config),
            Arc::clone(&self.state),
            self.app_metrics.clone(),
            self.monitor_manager.clone(),
            raw_blocks_rx,
            correlated_blocks_tx,
            self.cancellation_token.clone(),
        );
        spawn(&mut self.join_set, &mut roles, "block processor", async move {
            block_processor.run().await;
        });

        // Spawn the FilteringEngine service.
        let filtering_engine_clone = Arc::clone(&self.filtering);
        spawn(&mut self.join_set, &mut roles, "filtering engine", async move {
            filtering_engine_clone.run(correlated_blocks_rx, monitor_matches_tx).await;
        });

        // Spawn the AlertManager's main processing loop.
        let alert_manager_clone = Arc::clone(&self.alert_manager);
        spawn(&mut self.join_set, &mut roles, "alert manager", async move {
            while let Some(matches) = monitor_matches_rx.recv().await {
                if let Err(e) = alert_manager_clone.process_matches_batch(&matches).await {
                    tracing::error!("Failed to process monitor matches batch: {}", e);
                }
            }
        });

        // Spawn the AlertManager's background aggregation dispatcher.
        let dispatcher_alert_manager = Arc::clone(&self.alert_manager);
        let aggregation_check_interval = self.config.aggregation_check_interval_secs;
        let dispatcher_token = self.cancellation_token.clone();
        spawn(&mut self.join_set, &mut roles, "aggregation dispatcher", async move {
            dispatcher_alert_manager
                .run_aggregation_dispatcher(aggregation_check_interval, dispatcher_token)
                .await;
        });

        // Spawn the OutboxProcessor service
        let outbox_processor = Arc::new(OutboxProcessor::new(
            self.state.clone(),
            self.action_dispatcher.clone(),
            self.config.outbox.clone(),
        ));

        let op_clone = outbox_processor.clone();
        let op_token = self.cancellation_token.clone();

        spawn(&mut self.join_set, &mut roles, "outbox processor", async move {
            op_clone.run(op_token).await;
        });

        // --- Main Supervisor Loop ---
        // This loop is now only responsible for monitoring task health and shutdown
        // signals.

        loop {
            tokio::select! {
                maybe_result = self.join_set.join_next() => {
                    match maybe_result {
                        Some(Ok(_)) => {
                            // Task completed successfully, continue monitoring.
                        }
                        Some(Err(e)) => {
                            tracing::error!("A critical task failed: {:?}. Initiating shutdown.", e);
                            self.cancellation_token.cancel();
                        }
                        None => {
                            // All tasks have completed.
                            break;
                        }
                    }
                }
                _ = self.cancellation_token.cancelled() => {
                    // Cancellation requested externally, break the loop.
                    break;
                }
                // Listen for configuration change signals to reload monitors.
                _ = config_rx.changed() => {
                    tracing::info!("Configuration change signal received, reloading monitors...");
                    match self.state.get_monitors(&self.config.network_id).await {
                        Ok(monitors) => {
                            self.monitor_manager.update(monitors);
                            tracing::info!("Monitors reloaded successfully.");
                        }
                        Err(e) => {
                            tracing::error!("Failed to reload monitors from database: {}", e);
                        }
                    }
                }
                sig = &mut signal_received => {
                    tracing::info!("{sig} received, initiating graceful shutdown.");
                    self.cancellation_token.cancel();
                    break;
                }
            }
        }

        // In-flight API writes during shutdown must see a dead receiver, so the lost reload is logged.
        drop(config_rx);

        // --- Graceful Shutdown ---

        let shutdown = Shutdown::start(self.config.shutdown_timeout);

        // Services exit via cancellation or upstream channel closure; the HTTP server only once
        // in-flight requests have drained. Stragglers are aborted at the drain deadline to keep
        // cleanup's reserve — a handler parked that long may still write during cleanup, which
        // SQLite serializes.
        match shutdown.drain(&mut self.join_set, &roles).await {
            Drain::Graceful => tracing::info!("All supervised tasks have completed."),
            Drain::Forced { stragglers } => tracing::warn!(
                ?stragglers,
                elapsed_ms = shutdown.elapsed_ms(),
                budget_ms = shutdown.budget_ms(),
                "Supervised tasks exceeded the drain deadline; aborted them."
            ),
        }

        let cleanup_logic = async {
            // Shutdown the alert manager to flush any pending notifications.
            self.alert_manager.shutdown().await;

            // Drain the outbox to attempt delivery of any pending notifications before
            // exit.
            tracing::info!("Performing final outbox drain...");
            match outbox_processor.drain_queue().await {
                Ok(count) => tracing::info!("Final drain complete. Sent {} notifications.", count),
                Err(e) => tracing::error!("Failed to perform final outbox drain: {}", e),
            }

            // Flush/Close Network Connections (NATS, etc.)
            self.action_dispatcher.shutdown().await;

            if let Err(e) = self.state.flush().await {
                tracing::error!(error = %e, "Failed to flush pending writes, but continuing cleanup.");
            }
            if let Err(e) = self.state.cleanup().await {
                tracing::error!(error = %e, "Failed to perform state repository cleanup, but continuing.");
            }
            match self.state.get_last_processed_block(&self.config.network_id).await {
                Ok(Some(last_block)) => tracing::info!(
                    last_processed_block = last_block,
                    "Final state: last processed block recorded."
                ),
                Ok(None) => tracing::info!("Final state: no blocks have been processed yet."),
                Err(e) => {
                    tracing::warn!(error = %e, "Could not retrieve final state during cleanup.")
                }
            }
        };

        if shutdown.cleanup(cleanup_logic).await.is_some() {
            tracing::info!("Cleanup completed successfully.");
        }

        tracing::info!("Supervisor shutdown complete.");
        Ok(())
    }

    /// Returns a new `SupervisorBuilder` instance.
    ///
    /// This is the public entry point for creating a supervisor.
    pub fn builder() -> SupervisorBuilder<(), ()> {
        SupervisorBuilder::new()
    }

    /// Updates the monitors managed by the `MonitorManager`
    pub fn update_monitors(&self, monitors: Vec<Monitor>) {
        self.monitor_manager.update(monitors)
    }
}

#[cfg(test)]
mod tests {
    use std::future::pending;

    use tokio::{
        sync::oneshot,
        task::JoinSet,
        time::{Duration, Instant},
    };

    use super::*;

    const BUDGET: Duration = Duration::from_secs(10);

    /// A join set holding one named task, as `run` spawns them.
    fn named(
        role: &'static str,
        task: impl Future<Output = ()> + Send + 'static,
    ) -> (JoinSet<()>, Roles) {
        let mut tasks = JoinSet::new();
        let mut roles = Roles::new();
        spawn(&mut tasks, &mut roles, role, task);
        (tasks, roles)
    }

    /// Cleanup observes task completion: tasks are joined, never aborted, while budget remains.
    #[tokio::test(start_paused = true)]
    async fn drain_joins_tasks_then_cleanup_runs_on_the_remaining_budget() {
        let shutdown = Shutdown::start(BUDGET);
        let (done_tx, done_rx) = oneshot::channel();
        let (mut tasks, roles) = named("block processor", async {
            tokio::time::sleep(Duration::from_secs(2)).await;
            done_tx.send(()).unwrap();
        });

        assert!(matches!(shutdown.drain(&mut tasks, &roles).await, Drain::Graceful));
        let cleanup = async { done_rx.await.expect("task finished before cleanup started") };
        assert_eq!(shutdown.cleanup(cleanup).await, Some(()));
        assert!(Instant::now() < shutdown.deadline);
    }

    /// Stragglers are aborted at the drain deadline — not the shutdown deadline — and named, and
    /// cleanup still runs on the reserve.
    #[tokio::test(start_paused = true)]
    async fn drain_aborts_stragglers_at_the_drain_deadline_and_leaves_the_cleanup_reserve() {
        let shutdown = Shutdown::start(BUDGET);
        let (mut tasks, roles) = named("block ingestor", pending());
        let mut cleanup_polled = false;

        let drain = shutdown.drain(&mut tasks, &roles).await;
        assert!(matches!(drain, Drain::Forced { stragglers } if stragglers == ["block ingestor"]));
        assert!(tasks.is_empty());
        assert_eq!(Instant::now(), shutdown.drain_by);
        assert_eq!(
            shutdown
                .cleanup(async {
                    cleanup_polled = true;
                })
                .await,
            Some(())
        );
        assert!(cleanup_polled);
    }

    /// Cleanup gets what is left of the budget, not a fresh one.
    #[tokio::test(start_paused = true)]
    async fn cleanup_is_cut_at_the_shutdown_deadline() {
        let shutdown = Shutdown::start(BUDGET);
        let (mut tasks, roles) = named("block processor", async {
            tokio::time::sleep(Duration::from_secs(5)).await;
        });
        shutdown.drain(&mut tasks, &roles).await;

        let cleanup = async {
            tokio::time::sleep(Duration::from_secs(6)).await;
        };
        assert_eq!(shutdown.cleanup(cleanup).await, None);
        assert_eq!(Instant::now(), shutdown.deadline);
    }

    /// A budget with no reserve leaves cleanup skipped unpollled (tokio polls the future before
    /// its delay, hence the explicit deadline check).
    #[tokio::test(start_paused = true)]
    async fn cleanup_is_skipped_unpolled_when_the_budget_is_exhausted() {
        let shutdown = Shutdown::start(Duration::ZERO);
        let mut cleanup_polled = false;

        assert_eq!(
            shutdown
                .cleanup(async {
                    cleanup_polled = true;
                })
                .await,
            None
        );
        assert!(!cleanup_polled);
    }
}

#[cfg(test)]
mod run_tests {
    use std::{
        collections::HashMap,
        net::SocketAddr,
        sync::{
            Arc,
            atomic::{AtomicBool, Ordering},
        },
        time::Duration,
    };

    use argus_abi::AbiService;
    use argus_core::{
        config::{AppConfig, RhaiConfig, ServerConfig},
        models::{NetworkId, action::ActionConfig},
        providers::traits::{DataSourceError, MockDataSource},
    };
    use argus_engine::filtering::RhaiFilteringEngine;
    use argus_monitor::test_utils::create_monitor_validator;
    use argus_rhai::RhaiCompiler;
    use argus_store::SqliteStateRepository;
    use tokio::{
        io::{AsyncReadExt, AsyncWriteExt},
        net::{TcpListener, TcpStream},
    };

    use super::*;

    const MONITOR_BODY: &str = r#"{"name":"Shutdown Monitor","network":"testnet","address":null,"abi_name":null,"filter_script":"true","actions":[]}"#;

    /// Reads one HTTP head (up to the blank line) and returns its status line.
    async fn read_status_line(stream: &mut TcpStream) -> String {
        let mut head = Vec::new();
        let mut byte = [0u8; 1];
        while !head.ends_with(b"\r\n\r\n") {
            stream.read_exact(&mut byte).await.expect("read head");
            head.push(byte[0]);
        }
        String::from_utf8(head).expect("utf-8").lines().next().expect("status line").to_string()
    }

    /// Connects to `address` within a deadline, retrying while the server is still starting.
    async fn connect(address: SocketAddr) -> TcpStream {
        tokio::time::timeout(Duration::from_secs(5), async {
            loop {
                if let Ok(stream) = TcpStream::connect(address).await {
                    break stream;
                }
                tokio::time::sleep(Duration::from_millis(20)).await;
            }
        })
        .await
        .expect("HTTP server must come up")
    }

    #[tokio::test]
    async fn run_answers_in_flight_writes_before_returning() {
        let repo = SqliteStateRepository::new("sqlite::memory:").await.expect("repo");
        repo.run_migrations().await.expect("migrations");
        let repo = Arc::new(repo);
        let listener = TcpListener::bind("127.0.0.1:0").await.expect("bind");
        let address = listener.local_addr().expect("address");
        drop(listener);
        let config = AppConfig {
            server: ServerConfig {
                listen_address: address.to_string(),
                api_key: Some("test-key".to_string()),
                ..Default::default()
            },
            polling_interval_ms: Duration::from_millis(50),
            // `AppConfig`'s derived `Default` carries zeros that `run` cannot start with
            // (`mpsc::channel(0)` and `tokio::time::interval(ZERO)` panic, and a zero
            // shutdown budget aborts the drain).
            block_chunk_size: 100,
            notification_channel_capacity: 1024,
            aggregation_check_interval_secs: Duration::from_secs(5),
            shutdown_timeout: Duration::from_secs(30),
            ..Default::default()
        };

        // The ingestor polls the chain head on that interval; the first poll after `fail` is set
        // panics, which the supervisor treats as a critical task failure.
        let fail = Arc::new(AtomicBool::new(false));
        let mut data_source = MockDataSource::new();
        {
            let fail = Arc::clone(&fail);
            data_source.expect_get_current_block_number().returning(move || {
                assert!(!fail.swap(false, Ordering::SeqCst), "simulated task failure");
                Err(DataSourceError::BlockNotFound(0))
            });
        }

        let actions: Arc<HashMap<String, ActionConfig>> = Arc::new(HashMap::new());
        let http_base_config = config.http_base_config.clone();
        let abi_service = Arc::new(AbiService::new());
        let rhai_config = RhaiConfig::default();
        let monitor_manager = Arc::new(MonitorManager::new(
            Vec::new(),
            Arc::new(RhaiCompiler::new(rhai_config.clone())),
            abi_service.clone(),
        ));
        let filtering: Arc<dyn FilteringEngine> =
            Arc::new(RhaiFilteringEngine::new(abi_service, rhai_config, monitor_manager.clone()));
        let supervisor = Supervisor::new(
            config,
            Arc::clone(&repo),
            AppMetrics::default(),
            Box::new(data_source),
            filtering,
            Arc::new(
                AlertManager::new(Arc::clone(&repo), Arc::clone(&actions))
                    .await
                    .expect("alert manager"),
            ),
            monitor_manager,
            Arc::new(create_monitor_validator(&[], None).await),
            Arc::new(ActionDispatcher::new(actions, http_base_config).await.expect("dispatcher")),
        );
        let mut run = tokio::spawn(supervisor.run());

        // Hyper answers `100 Continue` only once the handler starts reading the body, so seeing it
        // means the request is in flight; the withheld body keeps the handler parked.
        let mut stream = connect(address).await;
        let request_head = format!(
            "POST /monitors HTTP/1.1\r\nHost: {address}\r\nAuthorization: Bearer test-key\r\n\
             Content-Type: application/json\r\nContent-Length: {}\r\nExpect: 100-continue\r\n\r\n",
            MONITOR_BODY.len()
        );
        stream.write_all(request_head.as_bytes()).await.expect("send request head");
        assert_eq!(read_status_line(&mut stream).await, "HTTP/1.1 100 Continue");

        fail.store(true, Ordering::SeqCst);

        // Shutdown starts: the listener closes while the request is still parked…
        tokio::time::timeout(Duration::from_secs(5), async {
            while TcpStream::connect(address).await.is_ok() {
                tokio::time::sleep(Duration::from_millis(20)).await;
            }
        })
        .await
        .expect("listener must close once shutdown starts");
        // …and `run` keeps draining instead of returning.
        assert!(
            tokio::time::timeout(Duration::from_secs(1), &mut run).await.is_err(),
            "run must wait for the in-flight request"
        );

        // Releasing the body lets the handler run: the write is persisted and answered.
        stream.write_all(MONITOR_BODY.as_bytes()).await.expect("send body");
        assert_eq!(read_status_line(&mut stream).await, "HTTP/1.1 201 Created");

        tokio::time::timeout(Duration::from_secs(5), run)
            .await
            .expect("run must return once drained")
            .expect("run task panicked")
            .expect("run must succeed");
        let monitors = repo.get_monitors(&NetworkId::default()).await.expect("monitors");
        assert_eq!(
            monitors.iter().map(|monitor| monitor.name.as_str()).collect::<Vec<_>>(),
            ["Shutdown Monitor"]
        );
    }
}
