use std::time::Duration;

use url::Url;

use crate::config::{AppConfig, InitialStartBlock};
use crate::models::NetworkId;

impl AppConfig {
    /// Test-only construction bypassing `AppConfig::new` config-dir loading;
    /// unset fields keep `AppConfig::default()` values, not production ones.
    pub fn builder() -> AppConfigBuilder {
        AppConfigBuilder::default()
    }
}

/// Test-only builder over `AppConfig::default()`; production values come from
/// `AppConfig::new`, so unset fields here are zero/empty, not yaml-derived.
#[derive(Default)]
pub struct AppConfigBuilder {
    config: AppConfig,
}

impl AppConfigBuilder {
    pub fn rpc_urls(mut self, rpc_urls: Vec<Url>) -> Self {
        self.config.rpc_urls = rpc_urls;
        self
    }

    pub fn network_id(mut self, network_id: &NetworkId) -> Self {
        self.config.network_id = network_id.clone();
        self
    }

    pub fn monitor_config_path(mut self, path: &str) -> Self {
        self.config.monitor_config_path = path.into();
        self
    }

    pub fn action_config_path(mut self, path: &str) -> Self {
        self.config.action_config_path = path.into();
        self
    }

    pub fn database_url(mut self, url: &str) -> Self {
        self.config.database_url = url.to_string();
        self
    }

    pub fn confirmation_blocks(mut self, blocks: u64) -> Self {
        self.config.confirmation_blocks = blocks;
        self
    }

    pub fn build(self) -> AppConfig {
        self.config
    }

    pub fn abi_config_path(mut self, path: &str) -> Self {
        self.config.abi_config_path = path.into();
        self
    }

    pub fn polling_interval(mut self, interval_ms: u64) -> Self {
        self.config.polling_interval_ms = Duration::from_millis(interval_ms);
        self
    }

    pub fn expected_block_time(mut self, block_time_ms: u64) -> Self {
        self.config.expected_block_time_ms = Some(Duration::from_millis(block_time_ms));
        self
    }

    pub fn block_chunk_size(mut self, block_chunk_size: u64) -> Self {
        self.config.block_chunk_size = block_chunk_size;
        self
    }

    pub fn initial_start_block(mut self, block: InitialStartBlock) -> Self {
        self.config.initial_start_block = block;
        self
    }

    pub fn concurrency(mut self, concurrency: u64) -> Self {
        self.config.concurrency = concurrency;
        self
    }

    pub fn log_chunk_size(mut self, log_chunk_size: u64) -> Self {
        self.config.log_chunk_size = log_chunk_size;
        self
    }
}
