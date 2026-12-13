//! This module provides a retryable HTTP client and a pool for managing
//! multiple clients.

mod client;
mod pool;

pub use pool::HttpClientError;
pub(crate) use pool::HttpClientPool;
