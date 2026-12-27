use std::sync::Arc;

use argus_core::{
    models::{NetworkId, monitor::MonitorConfig},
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

/// Network is checked before the name-uniqueness query; the remaining
/// [`MonitorValidator`] rules run after.
pub struct MonitorPersistenceValidator {
    repo: Arc<dyn AppRepository>,
    network_id: NetworkId,
    monitor_validator: Arc<MonitorValidator>,
}

impl MonitorPersistenceValidator {
    pub fn new(
        repo: Arc<dyn AppRepository>,
        network_id: &NetworkId,
        monitor_validator: Arc<MonitorValidator>,
    ) -> Self {
        Self { repo, network_id: network_id.clone(), monitor_validator }
    }

    pub async fn validate_for_create(
        &self,
        monitor: &MonitorConfig,
    ) -> Result<(), MonitorPersistenceValidationError> {
        self.monitor_validator.validate_network(monitor)?;

        let existing_monitors = self.repo.get_monitors(&self.network_id).await?;
        if existing_monitors.iter().any(|m| m.name == monitor.name) {
            return Err(MonitorPersistenceValidationError::NameConflict(monitor.name.clone()));
        }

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

        let existing_monitors = self.repo.get_monitors(&self.network_id).await?;
        if let Some(existing) = existing_monitors.iter().find(|m| m.name == monitor.name)
            && existing.id.to_string() != monitor_id
        {
            return Err(MonitorPersistenceValidationError::NameConflict(monitor.name.clone()));
        }

        self.monitor_validator.validate(monitor)?;

        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use alloy::primitives::Address;
    use argus_core::{
        models::monitor::MonitorStatus, persistence::traits::MockAppRepository,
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

        let validator = MonitorPersistenceValidator::new(
            Arc::new(repo),
            &NetworkId::default(),
            Arc::new(monitor_validator),
        );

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
            &NetworkId::default(),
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
                    MonitorValidationError::InvalidNetwork { .. }
                ))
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

        let validator = MonitorPersistenceValidator::new(
            Arc::new(repo),
            &NetworkId::default(),
            Arc::new(monitor_validator),
        );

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
        let validator = MonitorPersistenceValidator::new(
            Arc::new(repo),
            &NetworkId::default(),
            Arc::new(monitor_validator),
        );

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
        let validator = MonitorPersistenceValidator::new(
            Arc::new(repo),
            &NetworkId::default(),
            Arc::new(monitor_validator),
        );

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
        let validator = MonitorPersistenceValidator::new(
            Arc::new(repo),
            &NetworkId::default(),
            Arc::new(monitor_validator),
        );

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
        let validator = MonitorPersistenceValidator::new(
            Arc::new(repo),
            &NetworkId::default(),
            Arc::new(monitor_validator),
        );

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
