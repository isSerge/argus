//! A build-once pool for reusing HTTP clients keyed by retry configuration.
//!
//! Client creation is synchronous, and the pool is populated only during
//! `ActionDispatcher::new` under exclusive `&mut self` access, so no interior
//! mutability or locking is needed.

use std::collections::HashMap;
use std::sync::Arc;

use argus_core::config::{BaseHttpClientConfig, HttpRetryConfig};
use reqwest::Client as ReqwestClient;
use reqwest_middleware::ClientWithMiddleware;
use thiserror::Error;

use super::client::create_retryable_http_client;

/// Errors that can occur within the `HttpClientPool`.
#[derive(Debug, Error)]
pub enum HttpClientError {
    /// An error occurred while building the underlying `reqwest::Client`.
    #[error("Failed to create HTTP client: {0}")]
    HttpClientBuildError(#[from] reqwest::Error),
}

/// A pool for managing and reusing HTTP clients, keyed by `HttpRetryConfig`
/// so that different retry strategies result in different, isolated clients.
pub(crate) struct HttpClientPool {
    clients: HashMap<HttpRetryConfig, Arc<ClientWithMiddleware>>,
    base_client_config: BaseHttpClientConfig,
}

impl HttpClientPool {
    /// Creates a new, empty `HttpClientPool`.
    pub fn new(base_client_config: BaseHttpClientConfig) -> Self {
        Self { clients: HashMap::new(), base_client_config }
    }

    /// Gets an existing HTTP client from the pool or creates a new one if none
    /// exists for the given retry configuration.
    ///
    /// # Errors
    /// Returns an error if the underlying `reqwest::Client` cannot be built.
    pub fn get_or_create(
        &mut self,
        retry_config: &HttpRetryConfig,
    ) -> Result<Arc<ClientWithMiddleware>, HttpClientError> {
        if let Some(client) = self.clients.get(retry_config) {
            return Ok(Arc::clone(client));
        }

        let base_client = ReqwestClient::builder()
            .pool_max_idle_per_host(self.base_client_config.max_idle_per_host)
            .pool_idle_timeout(Some(self.base_client_config.idle_timeout))
            .connect_timeout(self.base_client_config.connect_timeout)
            .build()?;

        let new_client = Arc::new(create_retryable_http_client(retry_config, base_client));
        self.clients.insert(retry_config.clone(), Arc::clone(&new_client));

        Ok(new_client)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn create_pool() -> HttpClientPool {
        HttpClientPool::new(BaseHttpClientConfig::default())
    }

    #[test]
    fn test_pool_creates_client_for_config() {
        let mut pool = create_pool();

        let client = pool.get_or_create(&HttpRetryConfig::default());

        assert!(client.is_ok(), "Should successfully create HTTP client");
        assert_eq!(pool.clients.len(), 1, "Pool should have one active HTTP client");
    }

    #[test]
    fn test_pool_deduplicates_identical_configs() {
        let mut pool = create_pool();
        let retry_config = HttpRetryConfig::default();

        let c1 = pool.get_or_create(&retry_config).unwrap();
        let c2 = pool.get_or_create(&retry_config).unwrap();

        assert!(Arc::ptr_eq(&c1, &c2), "Identical configs should return the same client");
        assert_eq!(pool.clients.len(), 1, "Identical configs should share one client");
    }

    #[test]
    fn test_pool_creates_distinct_clients_for_different_configs() {
        let mut pool = create_pool();
        let config_1 = HttpRetryConfig::default();
        let config_2 = HttpRetryConfig { max_retry: 5, ..Default::default() };

        let c1 = pool.get_or_create(&config_1).unwrap();
        let c2 = pool.get_or_create(&config_2).unwrap();
        // Re-fetching the first config must not create a third client.
        let c1_refetched = pool.get_or_create(&config_1).unwrap();

        assert!(!Arc::ptr_eq(&c1, &c2), "Different configs should get distinct clients");
        assert!(Arc::ptr_eq(&c1, &c1_refetched), "Re-fetching a config should reuse its client");
        assert_eq!(pool.clients.len(), 2, "Different configs should get distinct clients");
    }
}
