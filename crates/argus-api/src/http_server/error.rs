//! Defines the custom `ApiError` type for the HTTP server.

use argus_core::persistence::error::PersistenceError;
use argus_monitor::MonitorPersistenceValidationError;
use axum::{
    http::StatusCode,
    response::{IntoResponse, Json},
};
use serde_json::json;

use crate::action::validator::ActionValidationError;

/// A custom error type for the API that can be converted into an HTTP response.
pub enum ApiError {
    /// Represents an unauthorized request.
    Unauthorized,

    /// Represents a resource that could not be found.
    NotFound(String),

    /// Represents a validation error for an unprocessable entity.
    UnprocessableEntity(String),

    /// Represents a conflict, e.g., a resource that already exists.
    Conflict(String),

    /// Represents a conflict where an action is in use by monitors.
    ActionInUse(Vec<String>),

    /// Represents a conflict where an ABI is in use by monitors.
    AbiInUse(Vec<String>),

    /// The unrecognized ABI name sent by the client; echoed in error responses.
    UnknownAbi(String),

    /// Represents a generic internal server error.
    InternalServerError(String),
}

/// Converts a `PersistenceError` into an `ApiError`.
///
/// This allows for the convenient use of the `?` operator in handlers
/// on functions that return `Result<_, PersistenceError>`.
impl From<PersistenceError> for ApiError {
    fn from(err: PersistenceError) -> Self {
        match err {
            PersistenceError::NotFound => ApiError::NotFound("Resource not found".to_string()),
            PersistenceError::AbiInUse(monitors) => ApiError::AbiInUse(monitors),
            PersistenceError::UnknownAbi(name) => ApiError::UnknownAbi(name),
            _ => ApiError::InternalServerError(err.to_string()),
        }
    }
}

impl From<ActionValidationError> for ApiError {
    fn from(err: ActionValidationError) -> Self {
        match err {
            ActionValidationError::Configuration(e) => ApiError::UnprocessableEntity(e.to_string()),
            ActionValidationError::NameConflict(name) => {
                ApiError::Conflict(format!("Action with name '{}' already exists.", name))
            }
            ActionValidationError::Persistence(PersistenceError::NotFound) => {
                ApiError::NotFound("Action not found".to_string())
            }
            ActionValidationError::Persistence(e) => ApiError::InternalServerError(e.to_string()),
        }
    }
}

impl From<MonitorPersistenceValidationError> for ApiError {
    fn from(err: MonitorPersistenceValidationError) -> Self {
        match err {
            MonitorPersistenceValidationError::Validation(e) => {
                ApiError::UnprocessableEntity(e.to_string())
            }
            MonitorPersistenceValidationError::Persistence(p) => ApiError::from(p),
            MonitorPersistenceValidationError::NameConflict(name) => {
                ApiError::Conflict(format!("Monitor with name '{}' already exists.", name))
            }
        }
    }
}

/// Implements the conversion from `ApiError` into an `axum` response.
///
/// This is the central point for mapping internal application errors to
/// user-facing HTTP responses.
impl IntoResponse for ApiError {
    fn into_response(self) -> axum::response::Response {
        let (status, body) = match self {
            ApiError::Unauthorized => {
                (StatusCode::UNAUTHORIZED, json!({ "error": "Unauthorized" }))
            }
            ApiError::InternalServerError(err) => {
                tracing::error!("Internal server error: {}", err);
                (
                    StatusCode::INTERNAL_SERVER_ERROR,
                    json!({ "error": "An internal server error occurred" }),
                )
            }
            ApiError::NotFound(message) => (StatusCode::NOT_FOUND, json!({ "error": message })),
            ApiError::UnprocessableEntity(message) => {
                (StatusCode::UNPROCESSABLE_ENTITY, json!({ "error": message }))
            }
            ApiError::Conflict(message) => (StatusCode::CONFLICT, json!({ "error": message })),
            ApiError::ActionInUse(monitors) => (
                StatusCode::CONFLICT,
                json!({
                    "error": "Action is in use and cannot be deleted.",
                    "monitors": monitors,
                }),
            ),
            ApiError::AbiInUse(monitors) => (
                StatusCode::CONFLICT,
                json!({
                    "error": "ABI is in use and cannot be deleted.",
                    "monitors": monitors,
                }),
            ),
            ApiError::UnknownAbi(name) => (
                StatusCode::UNPROCESSABLE_ENTITY,
                json!({
                    "error": "Monitor references an unknown ABI.",
                    "abi": name,
                }),
            ),
        };

        (status, Json(body)).into_response()
    }
}

#[cfg(test)]
mod tests {
    use argus_core::persistence::error::ConstraintKind;
    use argus_monitor::MonitorValidationError;

    use super::*;

    async fn respond(err: impl Into<ApiError>) -> (StatusCode, serde_json::Value) {
        let response = err.into().into_response();
        let status = response.status();
        let body = axum::body::to_bytes(response.into_body(), usize::MAX).await.unwrap();
        (status, serde_json::from_slice(&body).unwrap())
    }

    #[tokio::test]
    async fn monitor_persistence_errors_map_to_status_and_message() {
        let validation = MonitorValidationError::InvalidAddress {
            monitor_name: "m".into(),
            address: "0xzz".into(),
        };
        let validation_message = validation.to_string();
        let cases = [
            (
                MonitorPersistenceValidationError::Validation(validation),
                StatusCode::UNPROCESSABLE_ENTITY,
                validation_message,
            ),
            (
                MonitorPersistenceValidationError::NameConflict("m".into()),
                StatusCode::CONFLICT,
                "Monitor with name 'm' already exists.".to_string(),
            ),
            // Delegation pin only: the validator path reaches the store solely via
            // `get_monitors` (OperationFailed | SerializationError); a PUT's 404 comes
            // from `update_monitor()?` through `From<PersistenceError>` (next test).
            (
                MonitorPersistenceValidationError::Persistence(PersistenceError::NotFound),
                StatusCode::NOT_FOUND,
                "Resource not found".to_string(),
            ),
            (
                MonitorPersistenceValidationError::Persistence(PersistenceError::OperationFailed(
                    "disk on fire".into(),
                )),
                StatusCode::INTERNAL_SERVER_ERROR,
                "An internal server error occurred".to_string(),
            ),
        ];

        for (err, status, message) in cases {
            let (actual, body) = respond(err).await;
            assert_eq!(actual, status);
            assert_eq!(body, json!({ "error": message }));
        }
    }

    #[tokio::test]
    async fn persistence_errors_map_to_status_and_body() {
        let cases = [
            (
                PersistenceError::NotFound,
                StatusCode::NOT_FOUND,
                json!({ "error": "Resource not found" }),
            ),
            (
                PersistenceError::AbiInUse(vec!["m".into()]),
                StatusCode::CONFLICT,
                json!({ "error": "ABI is in use and cannot be deleted.", "monitors": ["m"] }),
            ),
            (
                PersistenceError::UnknownAbi("erc20".into()),
                StatusCode::UNPROCESSABLE_ENTITY,
                json!({ "error": "Monitor references an unknown ABI.", "abi": "erc20" }),
            ),
            (
                PersistenceError::OperationFailed("disk on fire".into()),
                StatusCode::INTERNAL_SERVER_ERROR,
                json!({ "error": "An internal server error occurred" }),
            ),
            (
                PersistenceError::ConstraintViolation {
                    kind: ConstraintKind::Unique,
                    source: "disk on fire".into(),
                },
                StatusCode::INTERNAL_SERVER_ERROR,
                json!({ "error": "An internal server error occurred" }),
            ),
        ];

        for (err, status, expected) in cases {
            let (actual, body) = respond(err).await;
            assert_eq!(actual, status);
            assert_eq!(body, expected);
        }
    }
}
