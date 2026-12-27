use std::sync::Arc;

use argus_core::{
    models::monitor::MonitorConfig,
    persistence::{error::PersistenceError, traits::AppRepository},
};
use thiserror::Error;

use crate::validator::{MonitorValidationError, MonitorValidator};

#[derive(Debug, Error)]
pub enum MonitorPersistenceValidationError {
    #[error(transparent)]
    Validation(#[from] MonitorValidationError),

    #[error(transparent)]
    Persistence(#[from] PersistenceError),

    #[error("Monitor with name '{0}' already exists.")]
    NameConflict(String),
}

/// Validates a monitor for persistence: network, then name uniqueness against
/// the store, then every [`MonitorValidator`] rule — so a wrong-network monitor
/// costs no query.
pub struct MonitorPersistenceValidator {
    repo: Arc<dyn AppRepository>,
    monitor_validator: Arc<MonitorValidator>,
}

impl MonitorPersistenceValidator {
    pub fn new(repo: Arc<dyn AppRepository>, monitor_validator: Arc<MonitorValidator>) -> Self {
        Self { repo, monitor_validator }
    }

    pub async fn validate_for_create(
        &self,
        monitor: &MonitorConfig,
    ) -> Result<(), MonitorPersistenceValidationError> {
        self.monitor_validator.validate_network(monitor)?;
        self.ensure_unique_name(&monitor.name, None).await?;
        self.monitor_validator.validate(monitor)?;

        Ok(())
    }

    /// Existence is not checked here; `AppRepository::update_monitor` surfaces
    /// `NotFound`.
    pub async fn validate_for_update(
        &self,
        monitor_id: &str,
        monitor: &MonitorConfig,
    ) -> Result<(), MonitorPersistenceValidationError> {
        self.monitor_validator.validate_network(monitor)?;
        self.ensure_unique_name(&monitor.name, monitor_id.parse().ok()).await?;
        self.monitor_validator.validate(monitor)?;

        Ok(())
    }

    /// Rejects `name` when any monitor other than `excluding_id` holds it.
    async fn ensure_unique_name(
        &self,
        name: &str,
        excluding_id: Option<i64>,
    ) -> Result<(), MonitorPersistenceValidationError> {
        // TODO: `idx_monitors_network_name_unique` is the real gate — two concurrent
        // creates, or a create racing a rename, both pass this check and the loser's
        // write surfaces as `OperationFailed` → 500, not `NameConflict` → 409. Map
        // sqlx's unique violation to a conflict variant at the store boundary.
        let taken_by_other = self
            .repo
            .get_monitors(self.monitor_validator.network_id())
            .await?
            .iter()
            .any(|m| m.name == name && Some(m.id) != excluding_id);
        if taken_by_other {
            return Err(MonitorPersistenceValidationError::NameConflict(name.to_string()));
        }
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use alloy::primitives::Address;
    use argus_core::{
        models::{NetworkId, monitor::MonitorStatus},
        persistence::traits::MockAppRepository,
        test_utils::MonitorBuilder,
    };

    use super::*;
    use crate::test_utils::create_monitor_validator;

    #[tokio::test]
    async fn monitor_persistence_validator_validates_for_create() {
        let mut repo = MockAppRepository::new();

        repo.expect_get_monitors()
            .withf(move |network| network == &NetworkId::default())
            .returning(|_| Ok(vec![]));

        let monitor_validator = create_monitor_validator(&[], None).await;

        let validator =
            MonitorPersistenceValidator::new(Arc::new(repo), Arc::new(monitor_validator));

        let monitor = MonitorConfig {
            name: "Test Monitor".into(),
            network: NetworkId::default(),
            address: Some(Address::default().to_checksum(None)),
            abi_name: Some("erc20".to_string()),
            filter_script: "true".to_string(),
            actions: vec![],
            status: MonitorStatus::default(),
        };

        let result = validator.validate_for_create(&monitor).await;

        assert!(
            result.is_ok(),
            "Expected validation to pass, got error: {:?}",
            result.unwrap_err()
        );
    }

    #[tokio::test]
    async fn monitor_persistence_validator_rejects_network_mismatch() {
        // No repo expectations: an unexpected `get_monitors` call panics,
        // pinning rejection before any query.
        let validator = MonitorPersistenceValidator::new(
            Arc::new(MockAppRepository::new()),
            Arc::new(create_monitor_validator(&[], None).await),
        );
        let monitor = MonitorConfig {
            name: "Test Monitor".into(),
            network: NetworkId::from("not-testnet"),
            address: Some(Address::default().to_checksum(None)),
            abi_name: Some("erc20".to_string()),
            filter_script: "true".to_string(),
            actions: vec![],
            status: MonitorStatus::default(),
        };

        fn is_invalid_network(result: Result<(), MonitorPersistenceValidationError>) -> bool {
            matches!(
                result,
                Err(MonitorPersistenceValidationError::Validation(
                    MonitorValidationError::InvalidNetwork { expected_network, actual_network, .. }
                )) if expected_network == NetworkId::default()
                    && actual_network == NetworkId::from("not-testnet")
            )
        }

        assert!(is_invalid_network(validator.validate_for_create(&monitor).await));
        assert!(is_invalid_network(validator.validate_for_update("1", &monitor).await));
    }

    #[tokio::test]
    async fn monitor_persistence_validator_validates_for_create_name_conflict() {
        const MONITOR_NAME: &str = "Test Monitor";
        let mut repo = MockAppRepository::new();

        // Create an existing monitor with the same name and network
        let existing_monitor =
            MonitorBuilder::new().name(MONITOR_NAME).network(&NetworkId::default()).build();

        repo.expect_get_monitors()
            .withf(move |network| network == &NetworkId::default())
            .returning(move |_| Ok(vec![existing_monitor.clone()]));

        let monitor_validator = create_monitor_validator(&[], None).await;

        let validator =
            MonitorPersistenceValidator::new(Arc::new(repo), Arc::new(monitor_validator));

        let monitor = MonitorConfig {
            name: MONITOR_NAME.into(),
            network: NetworkId::default(),
            address: Some(Address::default().to_checksum(None)),
            abi_name: Some("erc20".to_string()),
            filter_script: "true".to_string(),
            actions: vec![],
            status: MonitorStatus::default(),
        };

        let result = validator.validate_for_create(&monitor).await;

        assert!(matches!(
            result,
            Err(MonitorPersistenceValidationError::NameConflict(name)) if name == MONITOR_NAME
        ));
    }

    #[tokio::test]
    async fn monitor_persistence_validator_validate_for_update_success_same_name() {
        let mut repo = MockAppRepository::new();

        // existing monitor with id 1 and same name
        let existing =
            MonitorBuilder::new().id(1).name("existing").network(&NetworkId::default()).build();
        repo.expect_get_monitors()
            .withf(move |network| network == &NetworkId::default())
            .returning(move |_| Ok(vec![existing.clone()]));

        let monitor_validator = create_monitor_validator(&[], None).await;
        let validator =
            MonitorPersistenceValidator::new(Arc::new(repo), Arc::new(monitor_validator));

        let monitor_id = "1".to_string();
        let monitor = MonitorConfig {
            name: "existing".into(),
            network: NetworkId::default(),
            address: None,
            abi_name: None,
            filter_script: "true".to_string(),
            actions: vec![],
            status: MonitorStatus::default(),
        };

        let result = validator.validate_for_update(&monitor_id, &monitor).await;
        assert!(result.is_ok());
    }

    #[tokio::test]
    async fn monitor_persistence_validator_validate_for_update_success_new_name() {
        let mut repo = MockAppRepository::new();

        // existing monitor with a different name
        let existing =
            MonitorBuilder::new().id(1).name("old-name").network(&NetworkId::default()).build();
        repo.expect_get_monitors()
            .withf(move |network| network == &NetworkId::default())
            .returning(move |_| Ok(vec![existing.clone()]));

        let monitor_validator = create_monitor_validator(&[], None).await;
        let validator =
            MonitorPersistenceValidator::new(Arc::new(repo), Arc::new(monitor_validator));

        let monitor_id = "1".to_string();
        let monitor = MonitorConfig {
            name: "new-name".into(),
            network: NetworkId::default(),
            address: None,
            abi_name: None,
            filter_script: "true".to_string(),
            actions: vec![],
            status: MonitorStatus::default(),
        };

        let result = validator.validate_for_update(&monitor_id, &monitor).await;
        assert!(result.is_ok());
    }

    #[tokio::test]
    async fn monitor_persistence_validator_validate_for_update_name_conflict() {
        let mut repo = MockAppRepository::new();

        // two monitors: id 1 and id 2
        let m1 =
            MonitorBuilder::new().id(1).name("monitor-1").network(&NetworkId::default()).build();
        let m2 =
            MonitorBuilder::new().id(2).name("monitor-2").network(&NetworkId::default()).build();
        repo.expect_get_monitors()
            .withf(move |network| network == &NetworkId::default())
            .returning(move |_| Ok(vec![m1.clone(), m2.clone()]));

        let monitor_validator = create_monitor_validator(&[], None).await;
        let validator =
            MonitorPersistenceValidator::new(Arc::new(repo), Arc::new(monitor_validator));

        let monitor1_id = "1".to_string();
        let updated = MonitorConfig {
            name: "monitor-2".into(),
            network: NetworkId::default(),
            address: None,
            abi_name: None,
            filter_script: "true".to_string(),
            actions: vec![],
            status: MonitorStatus::default(),
        };

        let result = validator.validate_for_update(&monitor1_id, &updated).await;
        assert!(matches!(result, Err(MonitorPersistenceValidationError::NameConflict(_))));
    }

    #[tokio::test]
    async fn monitor_persistence_validator_validate_for_update_nonexistent_monitor() {
        let mut repo = MockAppRepository::new();

        // no monitors returned
        repo.expect_get_monitors()
            .withf(move |network| network == &NetworkId::default())
            .returning(move |_| Ok(vec![]));

        let monitor_validator = create_monitor_validator(&[], None).await;
        let validator =
            MonitorPersistenceValidator::new(Arc::new(repo), Arc::new(monitor_validator));

        let monitor = MonitorConfig {
            name: "monitor".into(),
            network: NetworkId::default(),
            address: None,
            abi_name: None,
            filter_script: "true".to_string(),
            actions: vec![],
            status: MonitorStatus::default(),
        };

        // Validator should not check for existence
        let result = validator.validate_for_update("999", &monitor).await;
        assert!(result.is_ok());
    }
}
