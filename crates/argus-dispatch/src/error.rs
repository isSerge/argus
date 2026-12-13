//! Error types for the notification service.

use omnihook::OmnihookError;
use thiserror::Error;

use crate::{
    http_client::HttpClientError, publisher::PublisherError, template::TemplateServiceError,
};

/// Defines the possible errors that can occur within the notification service.
#[derive(Debug, Error)]
pub enum ActionDispatcherError {
    /// An error related to invalid or missing configuration.
    #[error("Configuration error: {0}")]
    ConfigError(String),

    /// An error that occurs when failing to deserialize the trigger
    /// configuration from a string.
    #[error("Failed to deserialize trigger configuration: {0}")]
    DeserializationError(#[from] serde_json::Error),

    /// An error during the execution of a notification.
    #[error("Execution error: {0}")]
    ExecutionError(String),

    /// An error indicating that the notification failed to be sent.
    #[error("Notification failed: {0}")]
    NotifyFailed(String),

    /// An internal error that should not occur under normal circumstances.
    #[error("Internal error: {0}")]
    InternalError(String),

    /// An error originating from the HTTP client pool.
    #[error("HTTP client error: {0}")]
    HttpClientError(#[from] HttpClientError),

    /// An error from the underlying `reqwest` or `reqwest_middleware`
    /// libraries.
    #[error("Request error: {0}")]
    RequestError(#[from] reqwest_middleware::Error),

    /// An error related to the template rendering process.
    #[error("Template rendering error: {0}")]
    TemplateError(#[from] TemplateServiceError),

    /// An error originating from the event publisher.
    #[error("Publisher error: {0}")]
    Publisher(#[from] PublisherError),

    /// An error from the `omnihook` webhook client.
    #[error("Webhook error: {0}")]
    Webhook(#[from] OmnihookError),
}

#[cfg(test)]
mod tests {
    use super::*;

    /// The inner `reqwest` build error must survive the `#[from]` chain both
    /// as rendered text and as a downcastable innermost `source()`.
    #[test]
    fn http_client_error_preserves_inner_reqwest_cause() {
        let err = reqwest::Client::builder().user_agent("\n").build().unwrap_err();
        let inner_display = err.to_string();

        let wrapped = ActionDispatcherError::HttpClientError(err.into());

        let rendered = format!("{wrapped:#}");
        assert!(
            rendered.contains(&inner_display),
            "rendered chain should contain the inner reqwest error, got: {rendered}"
        );

        let source = std::error::Error::source(&wrapped)
            .expect("HttpClientError should be the source of ActionDispatcherError");
        let inner = source
            .source()
            .expect("HttpClientBuildError should be the source of HttpClientError");
        assert!(
            inner.downcast_ref::<reqwest::Error>().is_some(),
            "innermost source should downcast to reqwest::Error"
        );
    }
}
