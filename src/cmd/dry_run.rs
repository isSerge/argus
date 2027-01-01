//! This module provides functionality to execute a dry run of the monitoring
//! process over a specified block range.

use std::{collections::HashMap, sync::Arc};

use argus_core::{
    models::monitor_match::MonitorMatch,
    persistence::{
        error::PersistenceError,
        traits::{KeyValueStore, OutboxRepository},
    },
    providers::traits::{DataSource, DataSourceError},
};
use argus_dispatch::error::ActionDispatcherError;
use argus_engine::{
    alert_manager::{AlertManager, AlertManagerError},
    block_processor::process_blocks_batch,
    filtering::{FilteringEngine, RhaiError, RhaiFilteringEngine},
    outbox_processor::OutboxProcessor,
};
use argus_monitor::MonitorManager;
use argus_providers::{EvmRpcSource, block_fetcher, rpc::ProviderError};
use clap::Parser;
use dashmap::DashMap;
use rayon::prelude::*;
use thiserror::Error;

use crate::context::{AppContextBuilder, AppContextError};

/// Errors that can occur during the execution of a dry run.
#[derive(Error, Debug)]
pub enum DryRunError {
    /// An error occurred while loading the application configuration.
    #[error("Config error: {0}")]
    Config(#[from] config::ConfigError),

    /// An error occurred with the blockchain provider.
    #[error("Provider error: {0}")]
    Provider(#[from] ProviderError),

    /// An error occurred while fetching data from the blockchain.
    #[error("Data source error: {0}")]
    DataSource(#[from] DataSourceError),

    /// An error occurred during the block processing stage.
    #[error("Block processor error: {0}")]
    BlockProcessor(#[from] Box<dyn std::error::Error + Send + Sync>),

    /// An error occurred within the filtering engine, likely during script
    /// execution.
    #[error("Filtering engine error: {0}")]
    Filtering(#[from] RhaiError),

    /// An error occurred while serializing the final report to JSON.
    #[error("JSON serialization error: {0}")]
    Json(#[from] serde_json::Error),

    /// An error occurred in the alert manager.
    #[error("Alert manager error: {0}")]
    AlertManager(#[from] AlertManagerError),

    /// An error occurred with the block range specified for the dry run.
    #[error("Invalid block range: {from} - {to}")]
    InvalidBlockRange {
        /// The starting block number.
        from: u64,
        /// The ending block number.
        to: u64,
    },

    /// An error occurred in the action dispatcher.
    #[error("Action dispatcher error: {0}")]
    ActionDispatcher(#[from] ActionDispatcherError),

    /// An error occurred during application context initialization.
    #[error("App context error: {0}")]
    AppContext(#[from] AppContextError),

    /// An error occurred while interacting with the state repository.
    #[error("State repository error: {0}")]
    StateRepository(#[from] PersistenceError),
}

/// A command to perform a dry run of monitors over a specified block range.
///
/// This command initializes the application's services in a one-shot mode to
/// test monitor configurations against historical blockchain data. It fetches,
/// processes, and filters data for each block in the range, dispatches real
/// notifications for any matches, and prints a final summary report of all
/// matches to standard output.
#[derive(Parser, Debug)]
pub struct DryRunArgs {
    /// Path to configuration directory containing app, monitor and action
    /// configs
    #[arg(short, long)]
    config_dir: Option<String>,
    /// The starting block number for the dry run (inclusive).
    #[arg(long)]
    from: u64,
    /// The ending block number for the dry run (inclusive).
    #[arg(long)]
    to: u64,
}

/// The main entry point for the `dry-run` command.
///
/// This function orchestrates the entire dry run process:
/// 1. Loads the main application configuration.
/// 2. Initializes all necessary services via `AppContextBuilder`.
/// 3. Calls `run_dry_run_loop` to execute the core processing logic.
/// 4. Prints a summary report of all matches and dispatched notifications.
pub async fn execute(args: DryRunArgs) -> Result<(), DryRunError> {
    let context = AppContextBuilder::new(args.config_dir, None)
        .database_url("sqlite::memory:".to_string())
        .build()
        .await?;

    // Extract the services we need from the context
    let config = &context.config;
    let provider = context.provider.clone();
    let monitor_manager = context.monitor_manager.clone();
    let filtering_engine = context.filtering_engine;
    let alert_manager = context.alert_manager.clone();
    let outbox_processor = OutboxProcessor::new(
        context.repo.clone(),
        context.action_dispatcher.clone(),
        config.outbox.clone(),
    );

    // Init EVM data source for fetching blockchain data.
    let evm_source = EvmRpcSource::new(provider, monitor_manager.registry_provider());

    // Execute the core processing loop.
    let matches = run_dry_run_loop(
        args.from,
        args.to,
        Box::new(evm_source),
        filtering_engine,
        alert_manager.clone(),
        monitor_manager.clone(),
        block_fetcher::FetchConfig::new(config.concurrency as usize, config.log_chunk_size),
    )
    .await?;

    // Flush any pending notifications to ensure all matches are processed before we
    // print the report.
    alert_manager.flush().await?;

    // Drain the outbox
    let successful_count = outbox_processor.drain_queue().await.map_err(|e| {
        DryRunError::ActionDispatcher(ActionDispatcherError::ExecutionError(e.to_string()))
    })?;

    tracing::info!("Outbox drained. {} notifications successfully delivered.", successful_count);

    // Shutdown action dispatcher
    context.action_dispatcher.shutdown().await;

    // Get actual dispatch statistics from AlertManager
    let generated_alerts = alert_manager.get_generated_alerts();

    // Print the summary report.
    print_summary_report(args.from, args.to, &matches, generated_alerts, successful_count);

    Ok(())
}

/// Calculates the total number of blocks in a range (inclusive).
fn calculate_total_blocks(from_block: u64, to_block: u64) -> u64 {
    to_block - from_block + 1
}

/// Groups matches by monitor name and returns a count for each monitor.
fn group_matches_by_monitor(matches: &[MonitorMatch]) -> HashMap<String, usize> {
    let mut matches_by_monitor: HashMap<String, usize> = HashMap::new();
    for m in matches {
        *matches_by_monitor.entry(m.monitor_name.clone()).or_insert(0) += 1;
    }
    matches_by_monitor
}

/// Validates that a block range is valid (from <= to).
fn validate_block_range(from_block: u64, to_block: u64) -> Result<(), DryRunError> {
    if from_block > to_block {
        Err(DryRunError::InvalidBlockRange { from: from_block, to: to_block })
    } else {
        Ok(())
    }
}

/// Calculates the end block for a batch, ensuring it doesn't exceed the target
/// block.
fn calculate_batch_end_block(current_block: u64, batch_size: u64, target_block: u64) -> u64 {
    (current_block + batch_size - 1).min(target_block)
}

/// Prints a summary report of the dry run results.
fn print_summary_report(
    from_block: u64,
    to_block: u64,
    matches: &[MonitorMatch],
    generated_alerts: &DashMap<String, usize>,
    successful_count: usize,
) {
    let total_blocks = calculate_total_blocks(from_block, to_block);
    let total_matches = matches.len();
    let matches_by_monitor = group_matches_by_monitor(matches);

    println!("\nDry Run Report");
    println!("==============");

    println!("\nSummary");
    println!("-------");
    println!("- Blocks Processed: {} to {} ({} blocks)", from_block, to_block, total_blocks);
    println!("- Total Matches Found: {}", total_matches);

    println!("\nMatches by Monitor");
    println!("------------------");
    if matches_by_monitor.is_empty() {
        println!("- No matches found.");
    } else {
        for (monitor_name, count) in &matches_by_monitor {
            println!("- \"{}\": {}", monitor_name, count);
        }
    }

    println!("\nNotifications Generated (Enqueued)");
    println!("----------------");
    if generated_alerts.is_empty() {
        println!("- No alerts generated.");
    } else {
        for entry in generated_alerts.iter() {
            println!("- \"{}\": {}", entry.key(), entry.value());
        }
    }

    println!("\nDelivery Status");
    println!("---------------");
    println!("- Total Successfully Delivered: {}", successful_count);
}

/// The core processing logic for the dry run.
///
/// # Arguments
///
/// * `from_block` - The starting block number.
/// * `to_block` - The ending block number.
/// * `data_source` - A boxed trait object for fetching blockchain data.
/// * `filtering_engine` - The service for evaluating data against monitor
///   scripts.
/// * `alert_manager` - The service for managing alerts and notifications.
/// * `monitor_manager` - The monitor manager service.
/// * `concurrency` - The level of concurrency for block fetching.
///
/// # Returns
///
/// A `Result` containing a vector of all `MonitorMatch`es found during the run,
/// or a `DryRunError`.
async fn run_dry_run_loop<T: KeyValueStore + OutboxRepository>(
    from_block: u64,
    to_block: u64,
    data_source: Box<dyn DataSource>,
    filtering_engine: Arc<RhaiFilteringEngine>,
    alert_manager: Arc<AlertManager<T>>,
    monitor_manager: Arc<MonitorManager>,
    fetch_cfg: block_fetcher::FetchConfig,
) -> Result<Vec<MonitorMatch>, DryRunError> {
    // Define a batch size for processing blocks in chunks.
    const BATCH_SIZE: u64 = 50;

    let mut matches: Vec<MonitorMatch> = Vec::new();
    let mut current_block = from_block;

    tracing::info!(
        from = from_block,
        to = to_block,
        batch_size = BATCH_SIZE,
        "Starting block processing..."
    );

    // Check if block sequence is valid
    validate_block_range(from_block, to_block)?;

    // The outer loop now iterates over batches of blocks.
    while current_block <= to_block {
        let batch_end_block = calculate_batch_end_block(current_block, BATCH_SIZE, to_block);
        tracing::info!(from = current_block, to = batch_end_block, "Fetching block batch...");

        // Capture references for the concurrent processing
        let data_source_ref = data_source.as_ref();
        let needs_receipts = filtering_engine.requires_receipt_data();

        // Use the reusable concurrent fetching function
        let block_data_batch = {
            let _span =
                tracing::info_span!("fetch_blocks", from = current_block, to = batch_end_block)
                    .entered();
            block_fetcher::fetch_blocks_concurrent(
                data_source_ref,
                needs_receipts,
                current_block,
                batch_end_block,
                fetch_cfg,
            )
            .await?
        };

        // Process the entire collected batch in one call.
        if !block_data_batch.is_empty() {
            tracing::info!(count = block_data_batch.len(), "Processing block batch...");

            let decoded_blocks_batch = {
                let _span = tracing::info_span!("process_blocks").entered();
                process_blocks_batch(block_data_batch, monitor_manager.clone()).await?
            };

            // Evaluate all items across the batch in parallel using Rayon.
            // spawn_blocking moves the CPU-bound work off the tokio runtime.
            let engine = filtering_engine.clone();
            let batch_matches = {
                let span = tracing::info_span!("rayon_eval");
                tokio::task::spawn_blocking(move || -> Result<Vec<MonitorMatch>, RhaiError> {
                    let _guard = span.enter();
                    decoded_blocks_batch
                        .into_par_iter()
                        .flat_map(|block| block.items.into_par_iter())
                        .try_fold(Vec::new, |mut acc, item| {
                            acc.extend(engine.evaluate_item(&item)?);
                            Ok(acc)
                        })
                        .try_reduce(Vec::new, |mut acc, mut item_matches| {
                            acc.append(&mut item_matches);
                            Ok(acc)
                        })
                })
                .await
                .map_err(|e| DryRunError::BlockProcessor(Box::new(e)))??
            };
            if !batch_matches.is_empty() {
                // Process all the matches found in the batch in one shot.
                alert_manager.process_matches_batch(&batch_matches).await?;

                // Extend the main matches vector with the processed matches.
                matches.extend(batch_matches);
            }
        }

        // Move to the next batch.
        current_block = batch_end_block + 1;
    }
    tracing::info!("Block processing finished.");

    alert_manager.flush().await?;
    tracing::info!("Dispatched any pending aggregated notifications.");

    Ok(matches)
}

#[cfg(test)]
mod tests {
    use std::{collections::HashMap, sync::Arc};

    use alloy::primitives::U256;
    use argus_abi::AbiService;
    use argus_core::{
        config::RhaiConfig,
        models::{action::ActionConfig, monitor_match::MatchData},
        providers::traits::MockDataSource,
        test_utils::{ActionBuilder, BlockBuilder, MonitorBuilder, TransactionBuilder},
    };
    use argus_engine::{alert_manager::AlertManager, filtering::RhaiFilteringEngine};
    use argus_rhai::RhaiCompiler;
    use argus_store::SqliteStateRepository;
    use mockall::predicate::eq;
    use serde_json::json;

    use super::*;

    // A helper function to create a test state repository
    async fn create_test_repo() -> Arc<SqliteStateRepository> {
        let repo = SqliteStateRepository::new("sqlite::memory:")
            .await
            .expect("Failed to connect to in-memory db");
        repo.run_migrations().await.expect("Failed to run migrations");
        Arc::new(repo)
    }

    // A helper function to create an AlertManager with a mock state repository.
    async fn create_test_alert_manager(
        actions: Arc<HashMap<String, ActionConfig>>,
    ) -> Arc<AlertManager<SqliteStateRepository>> {
        let state_repo = create_test_repo().await;
        Arc::new(AlertManager::new(state_repo, actions).await.unwrap())
    }

    const FETCH_CFG: block_fetcher::FetchConfig =
        block_fetcher::FetchConfig { concurrency: 4, log_chunk_size: 0 };

    #[tokio::test]
    async fn test_run_dry_run_loop_succeeds() {
        // Arrange
        let from_block = 100;
        let to_block = 100;
        let monitor_script = "tx.value > parse_bigint(\"10000000000000000000\")";

        // Create a mock data source
        let mut mock_data_source = MockDataSource::new();
        mock_data_source.expect_fetch_block_only().with(eq(from_block)).times(1).returning(
            |block_num| {
                let tx = TransactionBuilder::new().value(U256::MAX).block_number(block_num).build();
                let block = BlockBuilder::new().number(block_num).transaction(tx).build();
                Ok(block)
            },
        );
        mock_data_source.expect_fetch_logs_for_range().returning(|_, _| Ok(vec![]));

        // Create a monitor that will match the transaction
        let monitor = MonitorBuilder::new()
            .filter_script(monitor_script)
            .actions(vec!["test-action".to_string()])
            .build();

        // Initialize other services
        let abi_service = Arc::new(AbiService::new());
        let rhai_config = RhaiConfig::default();
        let rhai_compiler = Arc::new(RhaiCompiler::new(rhai_config.clone()));
        let monitors = vec![monitor];
        let monitor_manager = Arc::new(MonitorManager::new(
            monitors.clone(),
            rhai_compiler.clone(),
            abi_service.clone(),
        ));
        let filtering_engine = Arc::new(RhaiFilteringEngine::new(
            abi_service.clone(),
            rhai_config,
            monitor_manager.clone(),
        ));
        let actions = HashMap::from([(
            "test-action".to_string(),
            ActionBuilder::new("test-action")
                .slack_config(
                    "https://hooks.slack.com/services/T00000000/B00000000/XXXXXXXXXXXXXXXXXXXXXXXX",
                )
                .build(),
        )]);
        let alert_manager = create_test_alert_manager(Arc::new(actions)).await;

        // Act
        let result = run_dry_run_loop(
            from_block,
            to_block,
            Box::new(mock_data_source),
            filtering_engine,
            alert_manager,
            monitor_manager,
            FETCH_CFG,
        )
        .await;

        // Assert
        assert!(result.is_ok());
        let matches = result.unwrap();
        assert_eq!(matches.len(), 1);
        assert_eq!(matches[0].block_number, from_block);
        assert!(matches!(matches[0].match_data, MatchData::Transaction { .. }));
    }

    #[tokio::test]
    async fn test_run_run_loop_no_match() {
        // Arrange
        let from_block = 100;
        let to_block = 100;
        let monitor_script = "tx.value > parse_bigint(\"100\")"; // Condition will not be met

        // Create a mock data source
        let mut mock_data_source = MockDataSource::new();
        mock_data_source.expect_fetch_block_only().with(eq(from_block)).times(1).returning(
            |block_num| {
                let tx = TransactionBuilder::new()
                    .value(U256::from(50)) // Value is less than the script's condition
                    .block_number(block_num)
                    .build();
                let block = BlockBuilder::new().number(block_num).transaction(tx).build();
                Ok(block)
            },
        );
        mock_data_source.expect_fetch_logs_for_range().returning(|_, _| Ok(vec![]));

        let monitor = MonitorBuilder::new().filter_script(monitor_script).build();

        // Initialize other services
        let abi_service = Arc::new(AbiService::new());
        let rhai_config = RhaiConfig::default();
        let rhai_compiler = Arc::new(RhaiCompiler::new(rhai_config.clone()));
        let monitors = vec![monitor];
        let monitor_manager = Arc::new(MonitorManager::new(
            monitors.clone(),
            rhai_compiler.clone(),
            abi_service.clone(),
        ));
        let filtering_engine = Arc::new(RhaiFilteringEngine::new(
            abi_service.clone(),
            rhai_config,
            monitor_manager.clone(),
        ));
        let alert_manager = create_test_alert_manager(Arc::new(HashMap::new())).await;

        // Act
        let result = run_dry_run_loop(
            from_block,
            to_block,
            Box::new(mock_data_source),
            filtering_engine,
            alert_manager,
            monitor_manager,
            FETCH_CFG,
        )
        .await;

        // Assert
        assert!(result.is_ok());
        let matches = result.unwrap();
        assert!(matches.is_empty());
    }

    #[tokio::test]
    async fn test_run_dry_run_loop_requires_receipts() {
        // Arrange
        let from_block = 100;
        let to_block = 100;
        let monitor_script = "tx.status == 1"; // Requires receipt data

        // Create a mock data source
        let mut mock_data_source = MockDataSource::new();
        mock_data_source.expect_fetch_block_only().with(eq(from_block)).times(1).returning(
            |block_num| {
                let tx = TransactionBuilder::new().block_number(block_num).build();
                let block = BlockBuilder::new().number(block_num).transaction(tx).build();
                Ok(block)
            },
        );
        mock_data_source.expect_fetch_logs_for_range().returning(|_, _| Ok(vec![]));

        // This is the key assertion for this test: fetch_receipts must be called.
        mock_data_source.expect_fetch_receipts().times(1).returning(|_, _| Ok(Default::default()));

        let monitor = MonitorBuilder::new().filter_script(monitor_script).build();

        // Initialize other services
        let abi_service = Arc::new(AbiService::new());
        let rhai_config = RhaiConfig::default();
        let rhai_compiler = Arc::new(RhaiCompiler::new(rhai_config.clone()));
        let monitors = vec![monitor];
        let monitor_manager = Arc::new(MonitorManager::new(
            monitors.clone(),
            rhai_compiler.clone(),
            abi_service.clone(),
        ));
        let filtering_engine = Arc::new(RhaiFilteringEngine::new(
            abi_service.clone(),
            rhai_config,
            monitor_manager.clone(),
        ));
        let alert_manager = create_test_alert_manager(Arc::new(HashMap::new())).await;

        // Act
        let result = run_dry_run_loop(
            from_block,
            to_block,
            Box::new(mock_data_source),
            filtering_engine,
            alert_manager,
            monitor_manager,
            FETCH_CFG,
        )
        .await;

        // Assert
        assert!(result.is_ok());
    }

    #[tokio::test]
    async fn test_run_dry_run_loop_data_source_error() {
        // Arrange
        let from_block = 100;
        let to_block = 100;
        let monitor_script = "tx.value > parse_bigint(\"100\")";

        // Create a mock data source that returns an error
        let mut mock_data_source = MockDataSource::new();
        mock_data_source
            .expect_fetch_block_only()
            .with(eq(from_block))
            .times(1)
            .returning(|_| Err(DataSourceError::BlockNotFound(100)));
        // fetch_logs_for_range runs concurrently via tokio::join! and must also be
        // mocked
        mock_data_source.expect_fetch_logs_for_range().returning(|_, _| Ok(vec![]));

        let monitor = MonitorBuilder::new().filter_script(monitor_script).build();

        // Initialize other services
        let abi_service = Arc::new(AbiService::new());
        let rhai_config = RhaiConfig::default();
        let rhai_compiler = Arc::new(RhaiCompiler::new(rhai_config.clone()));
        let monitors = vec![monitor];
        let monitor_manager = Arc::new(MonitorManager::new(
            monitors.clone(),
            rhai_compiler.clone(),
            abi_service.clone(),
        ));
        let filtering_engine = Arc::new(RhaiFilteringEngine::new(
            abi_service.clone(),
            rhai_config,
            monitor_manager.clone(),
        ));
        let alert_manager = create_test_alert_manager(Arc::new(HashMap::new())).await;

        // Act
        let result = run_dry_run_loop(
            from_block,
            to_block,
            Box::new(mock_data_source),
            filtering_engine,
            alert_manager,
            monitor_manager,
            FETCH_CFG,
        )
        .await;

        // Assert
        assert!(result.is_err());
        let err = result.unwrap_err();
        assert!(matches!(err, DryRunError::DataSource(_)));
    }

    #[tokio::test]
    async fn test_run_dry_run_loop_multiple_blocks() {
        // Arrange
        let from_block = 100;
        let to_block = 101;
        let monitor_script = "tx.value > parse_bigint(\"10000000000000000000\")";

        // Create a mock data source
        let mut mock_data_source = MockDataSource::new();

        // Block 100 - with matching tx
        mock_data_source.expect_fetch_block_only().with(eq(100)).times(1).returning(|block_num| {
            let tx = TransactionBuilder::new().value(U256::MAX).block_number(block_num).build();
            let block = BlockBuilder::new().number(block_num).transaction(tx).build();
            Ok(block)
        });

        // Block 101 - with non-matching tx
        mock_data_source.expect_fetch_block_only().with(eq(101)).times(1).returning(|block_num| {
            let tx =
                TransactionBuilder::new().value(U256::from(10)).block_number(block_num).build();
            let block = BlockBuilder::new().number(block_num).transaction(tx).build();
            Ok(block)
        });
        mock_data_source.expect_fetch_logs_for_range().returning(|_, _| Ok(vec![]));

        // Create a monitor that will match the transaction
        let monitor = MonitorBuilder::new()
            .filter_script(monitor_script)
            .actions(vec!["test-action".to_string()])
            .build();

        // Initialize other services
        let abi_service = Arc::new(AbiService::new());
        let rhai_config = RhaiConfig::default();
        let rhai_compiler = Arc::new(RhaiCompiler::new(rhai_config.clone()));
        let monitors = vec![monitor];
        let monitor_manager = Arc::new(MonitorManager::new(
            monitors.clone(),
            rhai_compiler.clone(),
            abi_service.clone(),
        ));
        let filtering_engine = Arc::new(RhaiFilteringEngine::new(
            abi_service.clone(),
            rhai_config,
            monitor_manager.clone(),
        ));
        let actions = HashMap::from([(
            "test-action".to_string(),
            ActionBuilder::new("test-action")
                .slack_config(
                    "https://hooks.slack.com/services/T00000000/B00000000/XXXXXXXXXXXXXXXXXXXXXXXX",
                )
                .build(),
        )]);
        let alert_manager = create_test_alert_manager(Arc::new(actions)).await;

        // Act
        let result = run_dry_run_loop(
            from_block,
            to_block,
            Box::new(mock_data_source),
            filtering_engine,
            alert_manager,
            monitor_manager,
            FETCH_CFG,
        )
        .await;

        // Assert
        assert!(result.is_ok());
        let matches = result.unwrap();
        assert_eq!(matches.len(), 1);
        assert_eq!(matches[0].block_number, 100);
    }

    #[tokio::test]
    async fn test_run_dry_run_loop_invalid_block_range() {
        // Arrange
        let from_block = 101;
        let to_block = 100; // Invalid range

        // Create a mock data source (should not be called)
        let mock_data_source = MockDataSource::new();

        // Initialize other services with minimal setup
        let abi_service = Arc::new(AbiService::new());
        let rhai_config = RhaiConfig::default();
        let rhai_compiler = Arc::new(RhaiCompiler::new(rhai_config.clone()));
        let monitors = vec![];
        let monitor_manager = Arc::new(MonitorManager::new(
            monitors.clone(),
            rhai_compiler.clone(),
            abi_service.clone(),
        ));
        let filtering_engine = Arc::new(RhaiFilteringEngine::new(
            abi_service.clone(),
            rhai_config,
            monitor_manager.clone(),
        ));
        let alert_manager = create_test_alert_manager(Arc::new(HashMap::new())).await;

        // Act
        let result = run_dry_run_loop(
            from_block,
            to_block,
            Box::new(mock_data_source),
            filtering_engine,
            alert_manager,
            monitor_manager,
            FETCH_CFG,
        )
        .await;

        // Assert
        assert!(result.is_err());
        let err = result.unwrap_err();
        assert!(matches!(err, DryRunError::InvalidBlockRange { from: 101, to: 100 }));
    }

    #[test]
    fn test_calculate_total_blocks() {
        assert_eq!(calculate_total_blocks(100, 102), 3);
        assert_eq!(calculate_total_blocks(100, 100), 1);
        assert_eq!(calculate_total_blocks(1, 1000), 1000);
        // Test near max without overflow
        assert_eq!(calculate_total_blocks(u64::MAX - 1, u64::MAX), 2);
    }

    #[test]
    fn test_group_matches_by_monitor() {
        let matches = vec![
            MonitorMatch::builder(
                1,
                "Monitor A".to_string(),
                "Action".to_string(),
                100,
                Default::default(),
            )
            .transaction_match(json!({}))
            .decoded_call(None)
            .build(),
            MonitorMatch::builder(
                2,
                "Monitor B".to_string(),
                "Action".to_string(),
                101,
                Default::default(),
            )
            .transaction_match(json!({}))
            .decoded_call(None)
            .build(),
            MonitorMatch::builder(
                3,
                "Monitor A".to_string(),
                "Action".to_string(),
                102,
                Default::default(),
            )
            .transaction_match(json!({}))
            .decoded_call(None)
            .build(),
        ];

        let grouped = group_matches_by_monitor(&matches);
        assert_eq!(grouped.len(), 2);
        assert_eq!(grouped.get("Monitor A"), Some(&2));
        assert_eq!(grouped.get("Monitor B"), Some(&1));

        // Test empty matches
        let empty_grouped = group_matches_by_monitor(&[]);
        assert!(empty_grouped.is_empty());
    }

    #[test]
    fn test_validate_block_range() {
        // Valid ranges
        assert!(validate_block_range(100, 200).is_ok());
        assert!(validate_block_range(100, 100).is_ok());
        assert!(validate_block_range(0, u64::MAX).is_ok());

        // Invalid ranges
        let result = validate_block_range(101, 100);
        assert!(result.is_err());
        assert!(matches!(
            result.unwrap_err(),
            DryRunError::InvalidBlockRange { from: 101, to: 100 }
        ));

        let result = validate_block_range(u64::MAX, 0);
        assert!(result.is_err());
    }

    #[test]
    fn test_calculate_batch_end_block() {
        const BATCH_SIZE: u64 = 50;

        // Normal batch
        assert_eq!(calculate_batch_end_block(100, BATCH_SIZE, 200), 149);

        // Batch would exceed target
        assert_eq!(calculate_batch_end_block(180, BATCH_SIZE, 200), 200);

        // Single block
        assert_eq!(calculate_batch_end_block(100, BATCH_SIZE, 100), 100);

        // Edge case: batch size 1
        assert_eq!(calculate_batch_end_block(100, 1, 200), 100);
    }

    #[test]
    fn test_dry_run_error_display() {
        let error = DryRunError::InvalidBlockRange { from: 101, to: 100 };
        let error_string = format!("{}", error);
        assert!(error_string.contains("Invalid block range: 101 - 100"));

        let config_error =
            DryRunError::Config(config::ConfigError::Message("test error".to_string()));
        let config_error_string = format!("{}", config_error);
        assert!(config_error_string.contains("Config error: test error"));
    }
}
