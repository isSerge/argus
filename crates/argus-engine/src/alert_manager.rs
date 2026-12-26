//! Alert management module

use std::{collections::HashMap, sync::Arc, time::Duration};

use argus_core::{
    models::{
        action::{ActionConfig, ActionPolicy},
        alert_manager_state::{AggregationState, ThrottleState},
        monitor_match::MonitorMatch,
    },
    persistence::{
        error::PersistenceError,
        traits::{KeyValueStore, OutboxRepository},
    },
};
use argus_dispatch::{ActionPayload, error::ActionDispatcherError};
use dashmap::DashMap;
use thiserror::Error;
use tokio::sync::Mutex;
use tokio_util::sync::CancellationToken;

/// The AlertManager is responsible for processing monitor matches, applying
/// notification policies (throttling, aggregation, etc.) and enqueuing
/// notifications to the Outbox for delivery by the OutboxProcessor
#[derive(Debug)]
pub struct AlertManager<K: KeyValueStore, O: OutboxRepository = K> {
    /// Backing store for throttle/aggregation state: restored at construction, persisted in `sync_states_to_db`
    kv_store: Arc<K>,

    /// Receives notification writes; alerts are never delivered directly through it
    outbox_repo: Arc<O>,

    /// A map of action names to their loaded and validated configurations.
    actions: Arc<HashMap<String, ActionConfig>>,

    /// A map of action names to their locks to prevent race conditions.
    action_locks: DashMap<String, Arc<Mutex<()>>>,

    /// Track generated alerts for dry-run reporting
    generated_alerts: DashMap<String, usize>,

    /// In-memory caches for throttle and aggregation states
    throttle_states: DashMap<String, ThrottleState>,

    /// In-memory cache for aggregation states
    aggregation_states: DashMap<String, AggregationState>,
}

/// Errors that can occur within the AlertManager
#[derive(Debug, Error)]
pub enum AlertManagerError {
    /// Error occurred in the notification service
    #[error("Notification error: {0}")]
    ActionDispatcherError(#[from] ActionDispatcherError),

    /// Error occurred in the state repository
    // TODO: funnels failures from both `kv_store` and `outbox_repo`; split into per-store variants (e.g. `KvStoreError` / `OutboxEnqueueError`) to align with the separated trait boundary.
    #[error("State repository error: {0}")]
    StateRepositoryError(#[from] PersistenceError),
}

impl<T: KeyValueStore + OutboxRepository> AlertManager<T, T> {
    /// Creates an AlertManager backed by one store serving as both its KV store and its outbox
    pub async fn new(
        repo: Arc<T>,
        actions: Arc<HashMap<String, ActionConfig>>,
    ) -> Result<Self, AlertManagerError> {
        Self::with_stores(repo.clone(), repo, actions).await
    }
}

/// Restores drained windows on drop unless disarmed, so cancellation at the enqueue await
/// cannot lose them.
struct DrainedWindows<'a> {
    states: &'a DashMap<String, AggregationState>,
    windows: Vec<DrainedWindow>,
    armed: bool,
}

struct DrainedWindow {
    action_name: String,
    matches: Vec<MonitorMatch>,
    window_start_time: chrono::DateTime<chrono::Utc>,
}

impl<'a> DrainedWindows<'a> {
    fn new(states: &'a DashMap<String, AggregationState>) -> Self {
        Self { states, windows: Vec::new(), armed: true }
    }
}

impl Drop for DrainedWindows<'_> {
    fn drop(&mut self) {
        if !self.armed {
            return;
        }
        for window in self.windows.drain(..) {
            // Restored matches go first; in-flight arrivals join the overdue window.
            let mut state = self.states.entry(window.action_name).or_default();
            // A re-delivered copy of a drained match slips past `handle_aggregation`'s dedup while
            // the window is empty.
            state.matches.retain(|m| !window.matches.iter().any(|d| d.id == m.id));
            state.matches.splice(..0, window.matches);
            state.window_start_time = window.window_start_time;
        }
    }
}

impl<K: KeyValueStore, O: OutboxRepository> AlertManager<K, O> {
    async fn with_stores(
        kv_store: Arc<K>,
        outbox_repo: Arc<O>,
        actions: Arc<HashMap<String, ActionConfig>>,
    ) -> Result<Self, AlertManagerError> {
        let throttle_states = DashMap::new();
        let aggregation_states = DashMap::new();

        // States must be restored before any event can be evaluated.
        let saved_throttles =
            kv_store.get_all_json_states_by_prefix::<ThrottleState>("throttle_state:").await?;

        for (key, state) in saved_throttles {
            if let Some(action_name) = key.strip_prefix("throttle_state:") {
                throttle_states.insert(action_name.to_string(), state);
            } else {
                tracing::warn!("Found malformed throttle state key in database: {}", key);
            }
        }

        let saved_aggs = kv_store
            .get_all_json_states_by_prefix::<AggregationState>("aggregation_state:")
            .await?;

        for (key, state) in saved_aggs {
            if let Some(action_name) = key.strip_prefix("aggregation_state:") {
                aggregation_states.insert(action_name.to_string(), state);
            } else {
                tracing::warn!("Found malformed aggregation state key in database: {}", key);
            }
        }

        Ok(Self {
            kv_store,
            outbox_repo,
            actions,
            action_locks: DashMap::new(),
            generated_alerts: DashMap::new(),
            throttle_states,
            aggregation_states,
        })
    }

    /// Processes a batch of monitor matches
    pub async fn process_matches_batch(
        &self,
        matches: &[MonitorMatch],
    ) -> Result<(), AlertManagerError> {
        if matches.is_empty() {
            return Ok(());
        }

        // Collect immediate payloads for actions without policies
        let mut immediate_payloads = Vec::new();

        for monitor_match in matches {
            let action_name = &monitor_match.action_name;
            let action_config = match self.actions.get(action_name) {
                Some(config) => config,
                None => {
                    tracing::warn!(
                        action = %monitor_match.action_name,
                        "Action configuration not found for monitor match."
                    );
                    continue;
                }
            };

            match &action_config.policy {
                // TODO: think how to optimize this for throttle/aggregation as well in batch
                // context. For now we just process them one by one as before, but we could
                // potentially collect matches by action and then call optimized batch versions of
                // handle_throttle/handle_aggregation if needed.
                Some(policy) => match policy {
                    ActionPolicy::Throttle(throttle_policy) => {
                        self.handle_throttle(monitor_match, throttle_policy).await?;
                    }
                    ActionPolicy::Aggregation(_) => {
                        self.handle_aggregation(monitor_match).await?;
                    }
                },
                None => {
                    immediate_payloads.push(ActionPayload::Single(monitor_match.clone()));
                }
            }
        }

        if !immediate_payloads.is_empty() {
            self.dispatch_payloads_batch(immediate_payloads).await?;
        }

        Ok(())
    }

    /// Internal helper to enqueue payload to the Outbox
    async fn dispatch_payload(&self, payload: ActionPayload) -> Result<(), AlertManagerError> {
        self.dispatch_payloads_batch(vec![payload]).await
    }

    /// Internal helper to enqueue multiple payloads to the Outbox in a single
    /// transaction
    async fn dispatch_payloads_batch(
        &self,
        payloads: Vec<ActionPayload>,
    ) -> Result<(), AlertManagerError> {
        if payloads.is_empty() {
            return Ok(());
        }

        let mut items = Vec::with_capacity(payloads.len());
        let mut action_names = Vec::with_capacity(payloads.len());

        for payload in payloads {
            let name = payload.action_name();
            action_names.push(name.clone());
            items.push((name, payload));
        }

        // Batch enqueue
        self.outbox_repo.enqueue_outbox_batch(items).await?;

        // Only after successful persistence do we update stats for dry-run visibility
        for name in action_names {
            *self.generated_alerts.entry(name).or_insert(0) += 1;
        }

        Ok(())
    }

    /// Gets or creates a lock for a specific action to prevent race
    /// conditions.
    fn get_action_lock(&self, action_name: &str) -> Arc<Mutex<()>> {
        self.action_locks
            .entry(action_name.to_string())
            .or_insert_with(|| Arc::new(Mutex::new(())))
            .clone()
    }

    /// Handles throttling policy for a monitor match
    async fn handle_throttle(
        &self,
        monitor_match: &MonitorMatch,
        policy: &argus_core::models::action::ThrottlePolicy,
    ) -> Result<(), AlertManagerError> {
        let action_name = &monitor_match.action_name;
        let lock = self.get_action_lock(action_name);
        let _guard = lock.lock().await;
        let current_time = chrono::Utc::now();

        // Check if we have existing throttle state for this action
        let should_dispatch = {
            let mut throttle_state = self
                .throttle_states
                .entry(action_name.clone())
                .or_insert_with(|| ThrottleState { count: 0, window_start_time: current_time });

            if current_time > throttle_state.window_start_time + policy.time_window_secs {
                throttle_state.count = 0;
                throttle_state.window_start_time = current_time;
            }

            if throttle_state.count < policy.max_count {
                throttle_state.count += 1;
                true
            } else {
                false
            }
        };

        // If we are within limits, dispatch the notification. Otherwise, we simply skip
        // it.
        if should_dispatch {
            if let Err(e) =
                self.dispatch_payload(ActionPayload::Single(monitor_match.clone())).await
            {
                tracing::error!(
                    "Failed to enqueue notification for throttled action '{}': {}",
                    action_name,
                    e
                );
            }
        } else {
            tracing::debug!("Throttling notification for {}. Limit reached.", action_name);
        }

        Ok(())
    }

    /// Handles aggregation policy for a monitor match
    async fn handle_aggregation(
        &self,
        monitor_match: &MonitorMatch,
    ) -> Result<(), AlertManagerError> {
        let action_name = &monitor_match.action_name;
        let lock = self.get_action_lock(action_name);
        let _guard = lock.lock().await;

        let mut aggregation_state = self.aggregation_states.entry(action_name.clone()).or_default();

        // If this match is already in the aggregation state, we skip it to avoid
        // duplicates.
        if aggregation_state.matches.iter().any(|m| m.id == monitor_match.id) {
            return Ok(());
        }

        // If this is the first match for a new window, set the start time.
        if aggregation_state.matches.is_empty() {
            aggregation_state.window_start_time = chrono::Utc::now();
        }

        aggregation_state.matches.push(monitor_match.clone());

        Ok(())
    }

    /// Scans the state repository for expired aggregation windows and
    /// enqueues them to the Outbox.
    async fn check_and_dispatch_expired_windows(
        &self,
        force: bool,
    ) -> Result<(), AlertManagerError> {
        let current_time = chrono::Utc::now();
        let mut payloads_to_dispatch = Vec::new();
        let mut drained = DrainedWindows::new(&self.aggregation_states);

        {
            // Scope the DashMap iterator
            for mut ref_mut in self.aggregation_states.iter_mut() {
                let action_name = ref_mut.key().clone();
                let state = ref_mut.value_mut();

                if state.matches.is_empty() {
                    continue;
                }

                let action_config = match self.actions.get(&action_name) {
                    Some(config) => config,
                    None => {
                        tracing::warn!(
                            action = %action_name,
                            "Action configuration not found for aggregation dispatch."
                        );
                        state.matches.clear();
                        continue;
                    }
                };

                match &action_config.policy {
                    Some(ActionPolicy::Aggregation(policy)) => {
                        if force || current_time > state.window_start_time + policy.window_secs {
                            let matches = std::mem::take(&mut state.matches);
                            drained.windows.push(DrainedWindow {
                                action_name: action_name.clone(),
                                matches: matches.clone(),
                                window_start_time: state.window_start_time,
                            });
                            payloads_to_dispatch.push(ActionPayload::Aggregated {
                                action_name,
                                matches,
                                template: policy.template.clone(),
                            });
                        }
                    }
                    _ => {
                        tracing::warn!(
                            "Aggregation policy no longer exists for action '{}' (policy changed \
                             or removed). Clearing orphaned state.",
                            action_name
                        );
                        state.matches.clear();
                    }
                }
            }
        } // End of DashMap scope

        // Dispatch all expired windows in a batch
        match self.dispatch_payloads_batch(payloads_to_dispatch).await {
            Ok(()) => drained.armed = false,
            Err(e) => tracing::error!(
                windows = drained.windows.len(),
                matches = drained.windows.iter().map(|w| w.matches.len()).sum::<usize>(),
                error = %e,
                "Aggregated enqueue failed; windows restored for retry"
            ),
        }
        // Restore before `sync_states_to_db`, which would otherwise persist the window empty.
        drop(drained);

        // Periodically sync all memory states to SQLite
        self.sync_states_to_db().await?;

        Ok(())
    }

    /// Explicitly sync memory to DB
    pub async fn sync_states_to_db(&self) -> Result<(), AlertManagerError> {
        // Snapshot the current states to avoid holding locks during async DB calls
        let throttles: Vec<_> =
            self.throttle_states.iter().map(|e| (e.key().clone(), e.value().clone())).collect();
        let aggs: Vec<_> =
            self.aggregation_states.iter().map(|e| (e.key().clone(), e.value().clone())).collect();

        for (action_name, state) in throttles {
            let key = format!("throttle_state:{}", action_name);
            self.kv_store.set_json_state(&key, &state).await?;
        }

        for (action_name, state) in aggs {
            let key = format!("aggregation_state:{}", action_name);
            self.kv_store.set_json_state(&key, &state).await?;
        }

        Ok(())
    }

    /// Runs a background task that enqueues expired aggregation windows to the Outbox; the
    /// Supervisor spawns it. Stops at the next loop iteration once `cancellation_token` is
    /// cancelled — a cycle already running completes first.
    pub async fn run_aggregation_dispatcher(
        &self,
        check_interval: Duration,
        cancellation_token: CancellationToken,
    ) {
        let mut interval = tokio::time::interval(check_interval);

        loop {
            tokio::select! {
                biased;

                _ = cancellation_token.cancelled() => {
                    tracing::info!("Aggregation dispatcher cancellation signal received, shutting down...");
                    break;
                }

                _ = interval.tick() => {}
            }
            tracing::debug!("Running aggregation dispatcher check...");

            // Log errors from the check, but we never stop the loop.
            if let Err(e) = self.check_and_dispatch_expired_windows(false).await {
                tracing::error!("Error in aggregation dispatcher cycle: {}", e);
            }
        }
        tracing::info!("Aggregation dispatcher has shut down.");
    }

    /// Gets the count of generated alerts by action name.
    pub fn get_generated_alerts(&self) -> &DashMap<String, usize> {
        &self.generated_alerts
    }

    /// Flushes any pending aggregated notifications to the Outbox.
    pub async fn flush(&self) -> Result<(), AlertManagerError> {
        self.check_and_dispatch_expired_windows(true).await
    }

    /// Gracefully shuts down the AlertManager, ensuring all pending
    /// notifications are flushed.
    pub async fn shutdown(&self) {
        tracing::info!("Shutting down alert manager...");
        if let Err(e) = self.flush().await {
            tracing::error!("Failed to flush pending notifications: {}", e);
        }
    }
}

#[cfg(test)]
mod tests {
    use alloy::primitives::{Address, TxHash};
    use argus_core::{
        models::{
            NotificationMessage,
            action::{AggregationPolicy, ThrottlePolicy},
            monitor_match::LogDetails,
        },
        persistence::traits::{
            MockKeyValueStore, MockOutboxRepository, OutboxItem, OutboxRepository,
        },
        test_utils::ActionBuilder,
    };
    use async_trait::async_trait;
    use chrono::Utc;
    use mockall::predicate::eq;
    use serde_json::json;
    use std::collections::HashSet;
    use std::sync::atomic::{AtomicUsize, Ordering};
    use tokio::sync::{Mutex, Notify};

    use super::*;

    fn create_monitor_match(action_name: String) -> MonitorMatch {
        create_monitor_match_with_tx(action_name, 0)
    }

    /// The match id embeds the transaction hash, so a distinct `last_byte` gives a distinct id.
    fn create_monitor_match_with_tx(action_name: String, last_byte: u8) -> MonitorMatch {
        MonitorMatch::builder(
            1,
            "Test Monitor".to_string(),
            action_name,
            123,
            TxHash::with_last_byte(last_byte),
        )
        .log_match(
            LogDetails {
                address: Address::default(),
                log_index: 0,
                name: "Test Log".to_string(),
                params: json!({
                    "param1": "value1",
                    "param2": 42,
                }),
            },
            json!({}),
        )
        .decoded_call(None)
        .build()
    }

    /// Match ids embed the transaction hash and fixture matches differ only by it, so this stands
    /// in for the id sequence.
    fn tx_hashes(matches: &[MonitorMatch]) -> Vec<TxHash> {
        matches.iter().map(|m| m.transaction_hash).collect()
    }

    // Provenance: `SqliteStateRepository::{enqueue_outbox_batch, set_json_state}` map sqlx errors via
    // `OperationFailed(e.to_string())`; a locked database renders as "(code: 5) database is locked".
    fn db_locked() -> PersistenceError {
        PersistenceError::OperationFailed(
            "error returned from database: (code: 5) database is locked".to_string(),
        )
    }

    /// Helper to mock standard DB responses for AlertManager::new (empty
    /// states)
    fn setup_default_kv_mock(kv_mock: &mut MockKeyValueStore) {
        kv_mock
            .expect_get_all_json_states_by_prefix::<ThrottleState>()
            .with(eq("throttle_state:"))
            .returning(|_| Ok(vec![]));

        kv_mock
            .expect_get_all_json_states_by_prefix::<AggregationState>()
            .with(eq("aggregation_state:"))
            .returning(|_| Ok(vec![]));
    }

    async fn create_alert_manager(
        actions: HashMap<String, ActionConfig>,
        kv_mock: MockKeyValueStore,
        repo_mock: MockOutboxRepository,
    ) -> AlertManager<MockKeyValueStore, MockOutboxRepository> {
        let actions_arc = Arc::new(actions);
        AlertManager::with_stores(Arc::new(kv_mock), Arc::new(repo_mock), actions_arc)
            .await
            .unwrap()
    }

    const AGGREGATION_ACTION: &str = "Aggregation Action";

    /// KV mock whose only aggregation state is `matches` for `AGGREGATION_ACTION`, started at
    /// `window_start`; `set_json_state` expectations are left to the test.
    fn kv_with_window(
        window_start: chrono::DateTime<Utc>,
        matches: Vec<MonitorMatch>,
    ) -> MockKeyValueStore {
        let mut kv_mock = MockKeyValueStore::new();
        kv_mock
            .expect_get_all_json_states_by_prefix::<ThrottleState>()
            .with(eq("throttle_state:"))
            .returning(|_| Ok(vec![]));
        let key = format!("aggregation_state:{AGGREGATION_ACTION}");
        kv_mock
            .expect_get_all_json_states_by_prefix::<AggregationState>()
            .with(eq("aggregation_state:"))
            .times(1)
            .returning(move |_| {
                Ok(vec![(
                    key.clone(),
                    AggregationState { matches: matches.clone(), window_start_time: window_start },
                )])
            });
        kv_mock
    }

    /// Manager whose only action aggregates `AGGREGATION_ACTION` over a `window_secs` window.
    async fn aggregation_manager(
        window_secs: u64,
        kv_mock: MockKeyValueStore,
        outbox: Arc<ParkedOutbox>,
    ) -> Arc<AlertManager<MockKeyValueStore, ParkedOutbox>> {
        let policy = AggregationPolicy {
            window_secs: Duration::from_secs(window_secs),
            template: NotificationMessage {
                title: "Aggregated Alert: {{ monitor_name }}".to_string(),
                body: "{{ matches | length }} events detected.".to_string(),
            },
        };
        let action_config = ActionBuilder::new(AGGREGATION_ACTION)
            .discord_config("http://example.com")
            .policy(ActionPolicy::Aggregation(policy))
            .build();
        let mut actions = HashMap::new();
        actions.insert(action_config.name.clone(), action_config);
        Arc::new(
            AlertManager::with_stores(Arc::new(kv_mock), outbox, Arc::new(actions)).await.unwrap(),
        )
    }

    /// Outbox whose first enqueue parks until `release` is notified — then fails, or delivers
    /// when `deliver_parked` is set — so a task can be aborted or interleaved at that await;
    /// later calls succeed and are recorded.
    #[derive(Default)]
    struct ParkedOutbox {
        entered: Notify,
        release: Notify,
        /// Lets the parked enqueue succeed, for scenarios where the cycle must run to completion.
        deliver_parked: bool,
        calls: AtomicUsize,
        delivered: Mutex<Vec<(String, ActionPayload)>>,
    }

    #[async_trait]
    impl OutboxRepository for ParkedOutbox {
        async fn enqueue_outbox_batch(
            &self,
            items: Vec<(String, ActionPayload)>,
        ) -> Result<(), PersistenceError> {
            if self.calls.fetch_add(1, Ordering::SeqCst) == 0 {
                self.entered.notify_one();
                self.release.notified().await;
                if !self.deliver_parked {
                    return Err(db_locked());
                }
            }
            self.delivered.lock().await.extend(items);
            Ok(())
        }

        async fn get_pending_outbox(
            &self,
            _limit: i64,
        ) -> Result<Vec<OutboxItem>, PersistenceError> {
            Err(PersistenceError::OperationFailed("unused".to_string()))
        }

        async fn delete_outbox_items_batch(&self, _ids: &[i64]) -> Result<(), PersistenceError> {
            Err(PersistenceError::OperationFailed("unused".to_string()))
        }

        async fn increment_outbox_retries(&self, _id: i64) -> Result<(), PersistenceError> {
            Err(PersistenceError::OperationFailed("unused".to_string()))
        }
    }

    #[tokio::test]
    async fn test_process_match_action_config_missing() {
        // Arrange
        let actions = HashMap::new(); // Empty actions map
        let mut kv_mock = MockKeyValueStore::new();
        setup_default_kv_mock(&mut kv_mock);
        let repo_mock = MockOutboxRepository::new();
        let alert_manager = create_alert_manager(actions, kv_mock, repo_mock).await;
        let monitor_match = create_monitor_match("NonExistentAction".to_string());

        // Act
        let result = alert_manager.process_matches_batch(&[monitor_match]).await;

        // Assert
        assert!(result.is_ok()); // Batch version just skips and warns for missing config
    }

    #[tokio::test]
    async fn test_process_match_action_no_policy_send_immediately() {
        let action_name = "Test Action".to_string();
        let action_config =
            ActionBuilder::new(&action_name).discord_config("http://example.com").build();
        let mut actions = HashMap::new();
        actions.insert(action_name.to_string(), action_config);
        let mut kv_mock = MockKeyValueStore::new();
        setup_default_kv_mock(&mut kv_mock);
        let mut repo_mock = MockOutboxRepository::new();

        // Expect enqueue_outbox_batch to be called
        // TODO: add `.withf(...)` assertions on enqueued `(action_name, ActionPayload)` items (especially the aggregated payload) to pin the producer contract to `OutboxProcessor` (also at ~564, ~611, ~843).
        repo_mock.expect_enqueue_outbox_batch().times(1).returning(|_| Ok(()));

        let alert_manager = create_alert_manager(actions, kv_mock, repo_mock).await;
        let monitor_match = create_monitor_match(action_name);

        // Act
        let result = alert_manager.process_matches_batch(&[monitor_match]).await;

        // Assert
        assert!(result.is_ok());
    }

    #[tokio::test]
    async fn test_dispatch_payloads_batch_failure_does_not_update_stats() {
        let action_name = "Test Action".to_string();
        let action_config =
            ActionBuilder::new(&action_name).discord_config("http://example.com").build();
        let mut actions = HashMap::new();
        actions.insert(action_name.clone(), action_config);

        let mut kv_mock = MockKeyValueStore::new();
        setup_default_kv_mock(&mut kv_mock);
        let mut repo_mock = MockOutboxRepository::new();

        // Expect enqueue_outbox_batch to FAIL
        repo_mock.expect_enqueue_outbox_batch().times(1).returning(|_| {
            Err(PersistenceError::OperationFailed("Database insertion failed".to_string()))
        });

        let alert_manager = create_alert_manager(actions, kv_mock, repo_mock).await;
        let monitor_match = create_monitor_match(action_name.clone());

        // Act
        let result = alert_manager.process_matches_batch(&[monitor_match]).await;

        // Assert
        assert!(result.is_err());
        // Verify stats were NOT updated because the DB write failed
        assert_eq!(
            alert_manager.get_generated_alerts().get(&action_name).map(|v| *v.value()),
            None
        );
    }

    #[tokio::test]
    async fn test_process_match_action_throttle_new_state() {
        let action_name = "Throttle Action".to_string();
        let throttle_policy =
            ThrottlePolicy { max_count: 5, time_window_secs: Duration::from_secs(60) };

        let action_config = ActionBuilder::new(&action_name)
            .discord_config("http://example.com")
            .policy(ActionPolicy::Throttle(throttle_policy))
            .build();

        let mut actions = HashMap::new();
        actions.insert(action_name.to_string(), action_config);

        let mut kv_mock = MockKeyValueStore::new();
        setup_default_kv_mock(&mut kv_mock);
        let mut repo_mock = MockOutboxRepository::new();

        // Expect enqueue_outbox_batch to be called
        repo_mock.expect_enqueue_outbox_batch().times(1).returning(|_| Ok(()));

        let alert_manager = create_alert_manager(actions, kv_mock, repo_mock).await;
        let monitor_match = create_monitor_match(action_name);

        let result = alert_manager.process_matches_batch(&[monitor_match]).await;

        assert!(result.is_ok());
        // Assert memory state was updated
        assert_eq!(alert_manager.throttle_states.get("Throttle Action").unwrap().count, 1);
    }

    #[tokio::test]
    async fn test_process_match_action_throttle_existing_state() {
        let action_name = "Throttle Action".to_string();
        let throttle_policy =
            ThrottlePolicy { max_count: 5, time_window_secs: Duration::from_secs(60) };

        let action_config = ActionBuilder::new(&action_name)
            .discord_config("http://example.com")
            .policy(ActionPolicy::Throttle(throttle_policy))
            .build();

        let mut actions = HashMap::new();
        actions.insert(action_name.to_string(), action_config);

        let mut kv_mock = MockKeyValueStore::new();
        let action_name_clone = action_name.clone();

        // 1. Return an existing ThrottleState during initialization
        kv_mock
            .expect_get_all_json_states_by_prefix::<ThrottleState>()
            .with(eq("throttle_state:"))
            .times(1)
            .returning(move |_| {
                Ok(vec![(
                    format!("throttle_state:{}", action_name_clone),
                    ThrottleState { count: 1, window_start_time: chrono::Utc::now() },
                )])
            });

        kv_mock
            .expect_get_all_json_states_by_prefix::<AggregationState>()
            .with(eq("aggregation_state:"))
            .returning(|_| Ok(vec![]));

        let mut repo_mock = MockOutboxRepository::new();
        repo_mock.expect_enqueue_outbox_batch().times(1).returning(|_| Ok(()));

        let alert_manager = create_alert_manager(actions, kv_mock, repo_mock).await;
        let monitor_match = create_monitor_match(action_name);

        let result = alert_manager.process_matches_batch(&[monitor_match]).await;

        assert!(result.is_ok());
        // Assert count was correctly incremented from the loaded 1 to 2
        assert_eq!(alert_manager.throttle_states.get("Throttle Action").unwrap().count, 2);
    }

    #[tokio::test]
    async fn test_alert_manager_new_failed_to_retrieve_state() {
        // If the database fails during initialization, AlertManager should propagate
        // the error
        let mut kv_mock = MockKeyValueStore::new();
        let repo_mock = MockOutboxRepository::new();

        kv_mock
            .expect_get_all_json_states_by_prefix::<ThrottleState>()
            .with(eq("throttle_state:"))
            .times(1)
            .returning(|_| Err(PersistenceError::OperationFailed("DB Offline".to_string())));

        let actions = Arc::new(HashMap::new());

        let result =
            AlertManager::with_stores(Arc::new(kv_mock), Arc::new(repo_mock), actions).await;

        assert!(result.is_err());
        assert!(matches!(result.unwrap_err(), AlertManagerError::StateRepositoryError(_)));
    }

    #[tokio::test]
    async fn test_handle_aggregation_new_window() {
        let action_name = "Aggregation Action".to_string();
        let aggregation_policy = AggregationPolicy {
            window_secs: Duration::from_secs(1),
            template: NotificationMessage {
                title: "Test".to_string(),
                body: "This is a test".to_string(),
            },
        };

        let action_config = ActionBuilder::new(&action_name)
            .discord_config("http://example.com")
            .policy(ActionPolicy::Aggregation(aggregation_policy))
            .build();

        let mut actions = HashMap::new();
        actions.insert(action_name.to_string(), action_config);

        let mut kv_mock = MockKeyValueStore::new();
        setup_default_kv_mock(&mut kv_mock);
        let repo_mock = MockOutboxRepository::new();
        let alert_manager = create_alert_manager(actions, kv_mock, repo_mock).await;
        let monitor_match = create_monitor_match(action_name.clone());

        let result = alert_manager.process_matches_batch(&[monitor_match]).await;
        assert!(result.is_ok());

        // Ensure memory state was populated
        let state = alert_manager.aggregation_states.get(&action_name).unwrap();
        assert_eq!(state.matches.len(), 1);
    }

    #[tokio::test]
    async fn test_handle_aggregation_existing_window() {
        let action_name = "Aggregation Action".to_string();
        let aggregation_policy = AggregationPolicy {
            window_secs: Duration::from_secs(60),
            template: NotificationMessage {
                title: "Test".to_string(),
                body: "This is a test".to_string(),
            },
        };

        let action_config = ActionBuilder::new(&action_name)
            .discord_config("http://example.com")
            .policy(ActionPolicy::Aggregation(aggregation_policy))
            .build();

        let mut actions = HashMap::new();
        actions.insert(action_name.to_string(), action_config);

        let mut kv_mock = MockKeyValueStore::new();
        let action_name_clone = action_name.clone();

        kv_mock
            .expect_get_all_json_states_by_prefix::<ThrottleState>()
            .with(eq("throttle_state:"))
            .returning(|_| Ok(vec![]));

        // Load existing aggregation state
        let existing_match = create_monitor_match(action_name.clone());
        kv_mock
            .expect_get_all_json_states_by_prefix::<AggregationState>()
            .with(eq("aggregation_state:"))
            .times(1)
            .returning(move |_| {
                Ok(vec![(
                    format!("aggregation_state:{}", action_name_clone),
                    AggregationState {
                        matches: vec![existing_match.clone()],
                        window_start_time: Utc::now(),
                    },
                )])
            });

        let repo_mock = MockOutboxRepository::new();
        let alert_manager = create_alert_manager(actions, kv_mock, repo_mock).await;

        // Add a second, distinct match (different tx hash -> distinct id).
        let second_match = MonitorMatch::builder(
            1,
            "Test Monitor".to_string(),
            action_name.clone(),
            123,
            TxHash::with_last_byte(7),
        )
        .log_match(
            LogDetails {
                address: Address::default(),
                log_index: 0,
                name: "Test Log".to_string(),
                params: json!({ "param1": "value1", "param2": 42 }),
            },
            json!({}),
        )
        .decoded_call(None)
        .build();
        let result = alert_manager.process_matches_batch(&[second_match]).await;
        assert!(result.is_ok());

        // Validate memory state has 2 matches
        let state = alert_manager.aggregation_states.get(&action_name).unwrap();
        assert_eq!(state.matches.len(), 2);
    }

    #[tokio::test]
    async fn test_handle_aggregation_dedups_duplicate_match_within_window() {
        let action_name = "Aggregation Action".to_string();
        let aggregation_policy = AggregationPolicy {
            window_secs: Duration::from_secs(60),
            template: NotificationMessage {
                title: "Test".to_string(),
                body: "This is a test".to_string(),
            },
        };

        let action_config = ActionBuilder::new(&action_name)
            .discord_config("http://example.com")
            .policy(ActionPolicy::Aggregation(aggregation_policy))
            .build();

        let mut actions = HashMap::new();
        actions.insert(action_name.to_string(), action_config);

        let mut kv_mock = MockKeyValueStore::new();
        setup_default_kv_mock(&mut kv_mock);
        let repo_mock = MockOutboxRepository::new();
        let alert_manager = create_alert_manager(actions, kv_mock, repo_mock).await;

        // `create_monitor_match` builds an identical deterministic id each call,
        // simulating a re-processed block landing in the same unexpired aggregation
        // window.
        let monitor_match = create_monitor_match(action_name.clone());
        alert_manager.process_matches_batch(std::slice::from_ref(&monitor_match)).await.unwrap();
        alert_manager.process_matches_batch(&[monitor_match]).await.unwrap();

        let state = alert_manager.aggregation_states.get(&action_name).unwrap();
        assert_eq!(state.matches.len(), 1, "duplicate match id should not be aggregated twice");
    }

    #[tokio::test]
    async fn test_check_and_dispatch_expired_windows() {
        let action_name = "Aggregation Action".to_string();
        let aggregation_policy = AggregationPolicy {
            window_secs: Duration::from_secs(1),
            template: NotificationMessage {
                title: "Aggregated Alert: {{ monitor_name }}".to_string(),
                body: "{{ matches | length }} events detected.".to_string(),
            },
        };

        let action_config = ActionBuilder::new(&action_name)
            .discord_config("http://example.com")
            .policy(ActionPolicy::Aggregation(aggregation_policy))
            .build();

        let mut actions = HashMap::new();
        actions.insert(action_name.to_string(), action_config.clone());

        let mut kv_mock = MockKeyValueStore::new();
        let action_name_clone = action_name.clone();

        kv_mock
            .expect_get_all_json_states_by_prefix::<ThrottleState>()
            .with(eq("throttle_state:"))
            .returning(|_| Ok(vec![]));

        // Simulate an existing aggregation state with an EXPIRED window
        let monitor_match1 = create_monitor_match(action_name.clone());
        let monitor_match2 = create_monitor_match_with_tx(action_name.clone(), 7);
        let expired_state = AggregationState {
            matches: vec![monitor_match1.clone(), monitor_match2.clone()],
            window_start_time: Utc::now() - chrono::Duration::seconds(5),
        };

        kv_mock
            .expect_get_all_json_states_by_prefix::<AggregationState>()
            .with(eq("aggregation_state:"))
            .times(1)
            .returning(move |_| {
                Ok(vec![(
                    format!("aggregation_state:{}", action_name_clone),
                    expired_state.clone(),
                )])
            });

        // Expect the state to be saved (synced to DB) AFTER dispatch, which should now
        // be empty.
        let state_key = format!("aggregation_state:{}", action_name);
        kv_mock
            .expect_set_json_state::<AggregationState>()
            .withf(move |key, state| key == state_key.as_str() && state.matches.is_empty())
            .times(1)
            .returning(|_, _| Ok(()));

        // Expect enqueue_outbox_batch to be called once for the aggregated payload
        let mut repo_mock = MockOutboxRepository::new();
        repo_mock
            .expect_enqueue_outbox_batch()
            .withf(|items: &Vec<(String, ActionPayload)>| {
                items.len() == 1
                    && items[0].0 == "Aggregation Action"
                    && matches!(&items[0].1, ActionPayload::Aggregated { matches, .. }
                        if tx_hashes(matches) == [TxHash::default(), TxHash::with_last_byte(7)])
            })
            .times(1)
            .returning(|_| Ok(()));

        let alert_manager = create_alert_manager(actions, kv_mock, repo_mock).await;

        // Act
        let result = alert_manager.check_and_dispatch_expired_windows(false).await;

        // Assert
        assert!(result.is_ok());
    }

    #[tokio::test]
    async fn test_expired_windows_enqueue_failure_restores_and_retries() {
        // Arrange
        let action_name = "Aggregation Action".to_string();
        let aggregation_policy = AggregationPolicy {
            window_secs: Duration::from_secs(1),
            template: NotificationMessage {
                title: "Aggregated Alert: {{ monitor_name }}".to_string(),
                body: "{{ matches | length }} events detected.".to_string(),
            },
        };

        let action_config = ActionBuilder::new(&action_name)
            .discord_config("http://example.com")
            .policy(ActionPolicy::Aggregation(aggregation_policy))
            .build();

        let mut actions = HashMap::new();
        actions.insert(action_name.to_string(), action_config.clone());

        let mut kv_mock = MockKeyValueStore::new();

        kv_mock
            .expect_get_all_json_states_by_prefix::<ThrottleState>()
            .with(eq("throttle_state:"))
            .returning(|_| Ok(vec![]));

        let monitor_match1 = create_monitor_match(action_name.clone());
        let monitor_match2 = create_monitor_match_with_tx(action_name.clone(), 7);
        let expired_state = AggregationState {
            matches: vec![monitor_match1.clone(), monitor_match2.clone()],
            window_start_time: Utc::now() - chrono::Duration::seconds(5),
        };

        let action_name_clone = action_name.clone();
        kv_mock
            .expect_get_all_json_states_by_prefix::<AggregationState>()
            .with(eq("aggregation_state:"))
            .times(1)
            .returning(move |_| {
                Ok(vec![(
                    format!("aggregation_state:{}", action_name_clone),
                    expired_state.clone(),
                )])
            });

        // Synced state keeps both matches after the failed enqueue, and is empty after the retry.
        let state_key = format!("aggregation_state:{}", action_name);
        kv_mock
            .expect_set_json_state::<AggregationState>()
            .withf(move |key, state| {
                key == state_key.as_str()
                    && tx_hashes(&state.matches) == [TxHash::default(), TxHash::with_last_byte(7)]
            })
            .times(1)
            .returning(|_, _| Ok(()));
        let state_key = format!("aggregation_state:{}", action_name);
        kv_mock
            .expect_set_json_state::<AggregationState>()
            .withf(move |key, state| key == state_key.as_str() && state.matches.is_empty())
            .times(1)
            .returning(|_, _| Ok(()));

        // The retry must carry the same two matches, not duplicates restored on
        // top of the original window.
        let enqueue_calls = std::sync::atomic::AtomicUsize::new(0);
        let mut repo_mock = MockOutboxRepository::new();
        repo_mock
            .expect_enqueue_outbox_batch()
            .times(2)
            .withf(|items: &Vec<(String, ActionPayload)>| {
                items.len() == 1
                    && items[0].0 == "Aggregation Action"
                    && matches!(&items[0].1, ActionPayload::Aggregated { matches, .. }
                        if tx_hashes(matches) == [TxHash::default(), TxHash::with_last_byte(7)])
            })
            .returning(move |_| {
                use std::sync::atomic::Ordering;
                if enqueue_calls.fetch_add(1, Ordering::SeqCst) == 0 {
                    Err(db_locked())
                } else {
                    Ok(())
                }
            });

        let alert_manager = create_alert_manager(actions, kv_mock, repo_mock).await;

        // Act
        let first_result = alert_manager.check_and_dispatch_expired_windows(false).await;
        let second_result = alert_manager.check_and_dispatch_expired_windows(false).await;

        // Assert
        // Log-and-continue: a failed enqueue must not surface as an error.
        assert!(first_result.is_ok());
        assert!(second_result.is_ok());
        assert!(alert_manager.aggregation_states.get(&action_name).unwrap().matches.is_empty());
    }

    #[tokio::test]
    async fn test_dispatcher_aborted_at_enqueue_keeps_window_for_flush() {
        let mut kv_mock = kv_with_window(
            Utc::now() - chrono::Duration::seconds(5),
            vec![
                create_monitor_match(AGGREGATION_ACTION.to_string()),
                create_monitor_match_with_tx(AGGREGATION_ACTION.to_string(), 7),
            ],
        );
        // The aborted cycle never syncs; the flush that delivers the restored window syncs it empty.
        let state_key = format!("aggregation_state:{AGGREGATION_ACTION}");
        kv_mock
            .expect_set_json_state::<AggregationState>()
            .withf(move |key, state| key == state_key.as_str() && state.matches.is_empty())
            .times(1)
            .returning(|_, _| Ok(()));

        let outbox = Arc::new(ParkedOutbox::default());
        let alert_manager = aggregation_manager(1, kv_mock, outbox.clone()).await;

        // Pins robustness to an abort landing mid-enqueue (e.g. runtime shutdown).
        let dispatcher = {
            let manager = Arc::clone(&alert_manager);
            tokio::spawn(async move {
                manager
                    .run_aggregation_dispatcher(Duration::from_secs(3600), CancellationToken::new())
                    .await
            })
        };
        outbox.entered.notified().await;
        dispatcher.abort();
        assert!(dispatcher.await.unwrap_err().is_cancelled());
        alert_manager.shutdown().await;

        // Unfixed, `AlertManager::flush` finds the window empty and never enqueues.
        let delivered = outbox.delivered.lock().await;
        assert!(matches!(
            delivered.as_slice(),
            [(name, ActionPayload::Aggregated { matches, .. })]
                if name == AGGREGATION_ACTION
                    && tx_hashes(matches) == [TxHash::default(), TxHash::with_last_byte(7)]
        ));
    }

    #[tokio::test]
    async fn test_cancel_during_parked_enqueue_lets_the_cycle_complete() {
        let mut kv_mock = kv_with_window(
            Utc::now() - chrono::Duration::seconds(5),
            vec![create_monitor_match(AGGREGATION_ACTION.to_string())],
        );
        kv_mock.expect_set_json_state::<AggregationState>().returning(|_, _| Ok(()));
        let outbox = Arc::new(ParkedOutbox { deliver_parked: true, ..Default::default() });
        let alert_manager = aggregation_manager(1, kv_mock, outbox.clone()).await;
        let cancellation_token = CancellationToken::new();
        let dispatcher = {
            let manager = Arc::clone(&alert_manager);
            let token = cancellation_token.clone();
            tokio::spawn(async move {
                manager.run_aggregation_dispatcher(Duration::from_secs(3600), token).await
            })
        };

        // The first cycle is parked inside its enqueue; cancelling must not cut it.
        outbox.entered.notified().await;
        cancellation_token.cancel();
        outbox.release.notify_one();

        tokio::time::timeout(Duration::from_secs(1), dispatcher)
            .await
            .expect("dispatcher must exit after the cycle")
            .expect("dispatcher task panicked");
        let delivered = outbox.delivered.lock().await;
        assert!(matches!(
            delivered.as_slice(),
            [(name, ActionPayload::Aggregated { .. })] if name == AGGREGATION_ACTION
        ));
    }

    #[tokio::test]
    async fn test_aggregation_dispatcher_stops_on_cancellation() {
        let mut kv_mock = MockKeyValueStore::new();
        setup_default_kv_mock(&mut kv_mock);
        let outbox = Arc::new(ParkedOutbox::default());
        let alert_manager = aggregation_manager(3600, kv_mock, outbox).await;
        let cancellation_token = CancellationToken::new();
        let dispatcher = {
            let manager = Arc::clone(&alert_manager);
            let token = cancellation_token.clone();
            tokio::spawn(async move {
                manager.run_aggregation_dispatcher(Duration::from_secs(3600), token).await
            })
        };

        cancellation_token.cancel();

        tokio::time::timeout(Duration::from_secs(1), dispatcher)
            .await
            .expect("dispatcher must stop on cancellation")
            .expect("dispatcher task panicked");
    }

    #[tokio::test]
    async fn test_arrival_during_failed_enqueue_keeps_overdue_window() {
        let overdue_start = Utc::now() - chrono::Duration::hours(2);
        let mut kv_mock = kv_with_window(
            overdue_start,
            vec![
                create_monitor_match(AGGREGATION_ACTION.to_string()),
                create_monitor_match_with_tx(AGGREGATION_ACTION.to_string(), 7),
            ],
        );

        let sync_key = format!("aggregation_state:{AGGREGATION_ACTION}");
        // Unfixed, `handle_aggregation` resets the start to the arrival time and the retry waits an hour.
        kv_mock
            .expect_set_json_state::<AggregationState>()
            .withf(move |key, state| {
                key == sync_key.as_str()
                    && tx_hashes(&state.matches)
                        == [TxHash::default(), TxHash::with_last_byte(7), TxHash::with_last_byte(9)]
                    && state.window_start_time == overdue_start
            })
            .times(1)
            .returning(|_, _| Ok(()));
        let sync_key = format!("aggregation_state:{AGGREGATION_ACTION}");
        kv_mock
            .expect_set_json_state::<AggregationState>()
            .withf(move |key, state| key == sync_key.as_str() && state.matches.is_empty())
            .times(1)
            .returning(|_, _| Ok(()));

        let outbox = Arc::new(ParkedOutbox::default());
        let alert_manager = aggregation_manager(3600, kv_mock, outbox.clone()).await;

        let first_cycle = {
            let manager = Arc::clone(&alert_manager);
            tokio::spawn(async move { manager.check_and_dispatch_expired_windows(false).await })
        };
        outbox.entered.notified().await;
        let arrival = create_monitor_match_with_tx(AGGREGATION_ACTION.to_string(), 9);
        alert_manager.process_matches_batch(&[arrival]).await.unwrap();
        outbox.release.notify_one();
        first_cycle.await.unwrap().unwrap();

        alert_manager.check_and_dispatch_expired_windows(false).await.unwrap();
        let delivered = outbox.delivered.lock().await;
        let Some(ActionPayload::Aggregated { matches, .. }) = delivered.first().map(|(_, p)| p)
        else {
            panic!("expected one aggregated payload, got {delivered:?}");
        };
        assert_eq!(delivered.len(), 1);
        assert_eq!(
            tx_hashes(matches),
            [TxHash::default(), TxHash::with_last_byte(7), TxHash::with_last_byte(9)]
        );
    }

    #[tokio::test]
    async fn test_duplicate_arrival_during_failed_enqueue_is_dropped() {
        let overdue_start = Utc::now() - chrono::Duration::hours(2);
        let mut kv_mock = kv_with_window(
            overdue_start,
            vec![
                create_monitor_match(AGGREGATION_ACTION.to_string()),
                create_monitor_match_with_tx(AGGREGATION_ACTION.to_string(), 7),
            ],
        );
        let sync_key = format!("aggregation_state:{AGGREGATION_ACTION}");
        kv_mock
            .expect_set_json_state::<AggregationState>()
            .withf(move |key, state| {
                key == sync_key.as_str()
                    && tx_hashes(&state.matches)
                        == [TxHash::default(), TxHash::with_last_byte(7), TxHash::with_last_byte(9)]
            })
            .times(1)
            .returning(|_, _| Ok(()));
        let sync_key = format!("aggregation_state:{AGGREGATION_ACTION}");
        kv_mock
            .expect_set_json_state::<AggregationState>()
            .withf(move |key, state| key == sync_key.as_str() && state.matches.is_empty())
            .times(1)
            .returning(|_, _| Ok(()));
        let outbox = Arc::new(ParkedOutbox::default());
        let alert_manager = aggregation_manager(3600, kv_mock, outbox.clone()).await;

        let first_cycle = {
            let manager = Arc::clone(&alert_manager);
            tokio::spawn(async move { manager.check_and_dispatch_expired_windows(false).await })
        };
        outbox.entered.notified().await;
        // Same args as the first drained match, so the same id; the fresh one has its own.
        let duplicate = create_monitor_match(AGGREGATION_ACTION.to_string());
        let fresh = create_monitor_match_with_tx(AGGREGATION_ACTION.to_string(), 9);
        alert_manager.process_matches_batch(&[duplicate, fresh]).await.unwrap();
        outbox.release.notify_one();
        first_cycle.await.unwrap().unwrap();

        alert_manager.check_and_dispatch_expired_windows(false).await.unwrap();
        let delivered = outbox.delivered.lock().await;
        let [(_, ActionPayload::Aggregated { matches, .. })] = delivered.as_slice() else {
            panic!("expected one aggregated payload, got {delivered:?}");
        };
        let distinct_ids: HashSet<&str> = matches.iter().map(|m| m.id.as_str()).collect();
        assert_eq!(
            tx_hashes(matches),
            [TxHash::default(), TxHash::with_last_byte(7), TxHash::with_last_byte(9)]
        );
        assert_eq!(distinct_ids.len(), 3);
    }

    #[tokio::test]
    async fn test_sync_failure_after_restore_keeps_window_in_memory() {
        let overdue_start = Utc::now() - chrono::Duration::hours(2);
        let mut kv_mock = kv_with_window(
            overdue_start,
            vec![
                create_monitor_match(AGGREGATION_ACTION.to_string()),
                create_monitor_match_with_tx(AGGREGATION_ACTION.to_string(), 7),
            ],
        );
        let sync_key = format!("aggregation_state:{AGGREGATION_ACTION}");
        kv_mock
            .expect_set_json_state::<AggregationState>()
            .withf(move |key, state| {
                key == sync_key.as_str()
                    && tx_hashes(&state.matches) == [TxHash::default(), TxHash::with_last_byte(7)]
            })
            .times(1)
            .returning(|_, _| Err(db_locked()));
        let sync_key = format!("aggregation_state:{AGGREGATION_ACTION}");
        kv_mock
            .expect_set_json_state::<AggregationState>()
            .withf(move |key, state| key == sync_key.as_str() && state.matches.is_empty())
            .times(1)
            .returning(|_, _| Ok(()));
        let outbox = Arc::new(ParkedOutbox::default());
        let alert_manager = aggregation_manager(3600, kv_mock, outbox.clone()).await;
        outbox.release.notify_one();

        // Both the enqueue and the sync fail; neither may cost the window.
        assert!(alert_manager.check_and_dispatch_expired_windows(false).await.is_err());
        assert_eq!(
            alert_manager.aggregation_states.get(AGGREGATION_ACTION).unwrap().matches.len(),
            2
        );
        alert_manager.check_and_dispatch_expired_windows(false).await.unwrap();
        let delivered = outbox.delivered.lock().await;
        let [(_, ActionPayload::Aggregated { matches, .. })] = delivered.as_slice() else {
            panic!("expected one aggregated payload, got {delivered:?}");
        };
        assert_eq!(tx_hashes(matches), [TxHash::default(), TxHash::with_last_byte(7)]);
    }

    #[tokio::test]
    async fn test_flush_with_failing_enqueue_restores_and_syncs() {
        let overdue_start = Utc::now() - chrono::Duration::hours(2);
        let mut kv_mock = kv_with_window(
            overdue_start,
            vec![
                create_monitor_match(AGGREGATION_ACTION.to_string()),
                create_monitor_match_with_tx(AGGREGATION_ACTION.to_string(), 7),
            ],
        );
        let sync_key = format!("aggregation_state:{AGGREGATION_ACTION}");
        kv_mock
            .expect_set_json_state::<AggregationState>()
            .withf(move |key, state| {
                key == sync_key.as_str()
                    && tx_hashes(&state.matches) == [TxHash::default(), TxHash::with_last_byte(7)]
            })
            .times(1)
            .returning(|_, _| Ok(()));
        let outbox = Arc::new(ParkedOutbox::default());
        let alert_manager = aggregation_manager(3600, kv_mock, outbox.clone()).await;
        outbox.release.notify_one();

        alert_manager.flush().await.unwrap();
        assert!(outbox.delivered.lock().await.is_empty());
        assert_eq!(
            alert_manager.aggregation_states.get(AGGREGATION_ACTION).unwrap().matches.len(),
            2
        );
    }

    #[tokio::test]
    async fn test_get_action_lock_is_shared_and_distinct() {
        // Arrange
        let mut kv_mock = MockKeyValueStore::new();
        setup_default_kv_mock(&mut kv_mock);
        let repo_mock = MockOutboxRepository::new();
        let alert_manager = create_alert_manager(HashMap::new(), kv_mock, repo_mock).await;
        let action1_name = "action1";
        let action2_name = "action2";

        // Act
        let lock1_instance1 = alert_manager.get_action_lock(action1_name);
        let lock1_instance2 = alert_manager.get_action_lock(action1_name);
        let lock2_instance1 = alert_manager.get_action_lock(action2_name);

        // Assert
        // The same action name should return the same lock instance.
        assert!(Arc::ptr_eq(&lock1_instance1, &lock1_instance2));

        // Different action names should return different lock instances.
        assert!(!Arc::ptr_eq(&lock1_instance1, &lock2_instance1));
    }

    #[tokio::test]
    async fn test_shutdown_actions() {
        let publisher_action = ActionBuilder::new("Test Action")
            .nats_config("nats://localhost:4222", "test_subject")
            .build();
        let mut kv_mock = MockKeyValueStore::new();
        setup_default_kv_mock(&mut kv_mock);
        let repo_mock = MockOutboxRepository::new();

        let mut actions = HashMap::new();

        actions.insert(publisher_action.name.clone(), publisher_action);

        let alert_manager = create_alert_manager(actions, kv_mock, repo_mock).await;

        alert_manager.shutdown().await;
    }
}
