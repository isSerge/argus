//! ActionDispatcher integration tests; the webhook/stdout cases run on any
//! feature set, while broker-delivery cases need their cargo feature and the
//! docker-backed ones stay `#[ignore]`d so plain `cargo test` never needs
//! external services.

use std::sync::Arc;

use argus_core::config::{BaseHttpClientConfig, HttpRetryConfig};
use argus_core::models::NotificationMessage;
use argus_core::models::action::{ActionConfig, ActionTypeConfig, DiscordConfig};
use argus_core::models::monitor_match::MonitorMatch;
use argus_core::test_utils::{ActionBuilder, create_test_monitor_match};
use argus_dispatch::{ActionDispatcher, ActionPayload};
use serde_json::json;
use url::Url;

#[cfg(feature = "nats")]
use argus_dispatch::error::ActionDispatcherError;
#[cfg(feature = "nats")]
use tokio_stream::StreamExt;

#[cfg(feature = "nats")]
mod common;

#[cfg(feature = "nats")]
use common::{DockerComposeGuard, NATS_DOCKER_COMPOSE};

#[cfg(feature = "nats")]
#[tokio::test]
#[ignore]
async fn test_nats_action_success() {
    let _docker_guard = DockerComposeGuard::new(NATS_DOCKER_COMPOSE);
    let nats_uri = "nats://localhost:4222";
    // Process ID keeps the subject name unique across parallel test runs.
    let subject = &format!("test-subject-{}", std::process::id());

    let client = async_nats::connect(nats_uri).await.expect("Failed to connect to NATS");
    let mut subscriber = client.subscribe(subject.to_string()).await.expect("Failed to subscribe");

    let nats_action = ActionBuilder::new("test_nats").nats_config(nats_uri, subject).build();

    let base_http_config = BaseHttpClientConfig::default();
    let actions = Arc::new(vec![nats_action].into_iter().map(|n| (n.name.clone(), n)).collect());
    let action_dispatcher = ActionDispatcher::new(actions, base_http_config).await.unwrap();

    let monitor_match = MonitorMatch::builder(
        1,
        "Test Monitor".to_string(),
        "test_nats".to_string(),
        123,
        Default::default(),
    )
    .transaction_match(json!({"value": "100"}))
    .decoded_call(None)
    .build();
    let payload = ActionPayload::Single(monitor_match.clone());
    let result = action_dispatcher.execute(payload.clone()).await;
    assert!(result.is_ok(), "NATS action should succeed, got error: {:?}", result.err());

    let message = tokio::time::timeout(std::time::Duration::from_secs(5), subscriber.next())
        .await
        .expect("Timeout waiting for message")
        .expect("Failed to receive message");

    let expected_payload = serde_json::to_vec(&payload.context().unwrap()).unwrap();
    assert_eq!(message.payload.to_vec(), expected_payload);
    assert_eq!(message.subject.as_str(), subject);
}

#[cfg(feature = "nats")]
#[tokio::test]
async fn test_nats_action_failure() {
    // Nothing listens on port 1, so the connection fails with a config error
    // instead of a delivery failure.
    let nats_action = ActionBuilder::new("test_nats_failure")
        .nats_config("nats://127.0.0.1:1", "test-subject")
        .build();

    let base_http_config = BaseHttpClientConfig::default();
    let actions = Arc::new(vec![nats_action].into_iter().map(|n| (n.name.clone(), n)).collect());
    let action_dispatcher = ActionDispatcher::new(actions, base_http_config).await.unwrap();

    let monitor_match = MonitorMatch::builder(
        1,
        "Test Monitor".to_string(),
        "test_nats_failure".to_string(),
        123,
        Default::default(),
    )
    .transaction_match(json!({"value": "100"}))
    .decoded_call(None)
    .build();

    let payload = ActionPayload::Single(monitor_match.clone());
    let result = action_dispatcher.execute(payload).await;

    assert!(result.is_err());
    assert!(matches!(result.err().unwrap(), ActionDispatcherError::ConfigError(_)));
}

#[tokio::test]
async fn test_webhook_action_success() {
    let mut server = mockito::Server::new_async().await;

    let mock_discord_action = ActionConfig {
        id: None,
        name: "test_discord".to_string(),
        config: ActionTypeConfig::Discord(DiscordConfig {
            discord_url: Url::parse(&server.url()).unwrap(),
            message: NotificationMessage {
                title: "Test Title".to_string(),
                body: "Monitor {{ monitor_id }} matched on block {{ block_number }} with tx value \
                       {{ tx.value }}"
                    .to_string(),
            },
            retry_policy: Default::default(),
        }),
        policy: None,
    };

    let mock = server
        .mock("POST", "/")
        .with_status(200)
        .with_header("content-type", "application/json")
        .with_body(
            r#"{"content":"*Test Title*\n\nMonitor 1 matched on block 123 with tx value 100"}"#,
        )
        .create_async()
        .await;

    let base_http_config = BaseHttpClientConfig::default();
    let actions =
        Arc::new(vec![mock_discord_action].into_iter().map(|n| (n.name.clone(), n)).collect());
    let action_dispatcher = ActionDispatcher::new(actions, base_http_config).await.unwrap();

    let monitor_match = create_test_monitor_match("Test Monitor", "test_discord");

    let payload = ActionPayload::Single(monitor_match.clone());
    let result = action_dispatcher.execute(payload).await;

    assert!(result.is_ok());
    mock.assert();
}

#[tokio::test]
async fn test_stdout_action_success() {
    let stdout_action = ActionBuilder::new("test_stdout").stdout_config(None).build();

    let base_http_config = BaseHttpClientConfig::default();
    let actions = Arc::new(vec![stdout_action].into_iter().map(|n| (n.name.clone(), n)).collect());
    let action_dispatcher = ActionDispatcher::new(actions, base_http_config).await.unwrap();

    let monitor_match = create_test_monitor_match("Test Monitor", "test_stdout");

    let payload = ActionPayload::Single(monitor_match.clone());
    let result = action_dispatcher.execute(payload).await;

    assert!(result.is_ok(), "Stdout action should succeed, got error: {:?}", result.err());
}

#[tokio::test]
async fn test_failure_with_retryable_error() {
    let mut server = mockito::Server::new_async().await;

    let retry_policy = HttpRetryConfig { max_retry: 2, ..Default::default() };

    let mock_discord_action = ActionBuilder::new("test_discord_retry")
        .discord_config(&server.url())
        .retry_policy(retry_policy.clone())
        .build();

    // 503 exhausts max_retry: 2, so the call fails despite each attempt being
    // retry-class.
    let mock = server
        .mock("POST", "/")
        .with_status(503)
        .with_body("Service Unavailable")
        .expect(3)
        .create_async()
        .await;

    let base_http_config = BaseHttpClientConfig::default();
    let actions =
        Arc::new(vec![mock_discord_action].into_iter().map(|n| (n.name.clone(), n)).collect());
    let action_dispatcher = ActionDispatcher::new(actions, base_http_config).await.unwrap();

    let monitor_match = MonitorMatch::builder(
        2,
        "Test Monitor".to_string(),
        "test_discord_retry".to_string(),
        456,
        Default::default(),
    )
    .transaction_match(json!({}))
    .decoded_call(None)
    .build();

    let payload = ActionPayload::Single(monitor_match.clone());
    let result = action_dispatcher.execute(payload).await;

    // `max_retry` counts retries after the initial attempt: 2 retries + 1 initial
    // = the 3 calls `.expect(3)` demands.
    assert!(result.is_err());
    mock.assert();
}

#[tokio::test]
async fn test_failure_with_non_retryable_error() {
    let mut server = mockito::Server::new_async().await;

    let retry_policy = HttpRetryConfig { max_retry: 3, ..Default::default() };

    let mock_discord_action = ActionBuilder::new("test_discord_no_retry")
        .discord_config(&server.url())
        .retry_policy(retry_policy.clone())
        .build();

    let mock = server
        .mock("POST", "/")
        .with_status(400)
        .with_body("Bad Request")
        .expect(1) // Non-retryable errors bypass retry logic entirely
        .create_async()
        .await;

    let base_http_config = BaseHttpClientConfig::default();
    let actions =
        Arc::new(vec![mock_discord_action].into_iter().map(|n| (n.name.clone(), n)).collect());
    let action_dispatcher = ActionDispatcher::new(actions, base_http_config).await.unwrap();

    let monitor_match = MonitorMatch::builder(
        3,
        "Test Monitor".to_string(),
        "test_discord_no_retry".to_string(),
        789,
        Default::default(),
    )
    .transaction_match(json!({}))
    .decoded_call(None)
    .build();

    let payload = ActionPayload::Single(monitor_match.clone());
    let result = action_dispatcher.execute(payload).await;

    assert!(result.is_err());
    mock.assert();
}

#[tokio::test]
async fn test_webhook_actions_use_isolated_retry_configs() {
    let mut no_retry_server = mockito::Server::new_async().await;
    let mut retried_server = mockito::Server::new_async().await;

    let no_retry_action = ActionBuilder::new("test_webhook_no_retry")
        .webhook_config(&no_retry_server.url())
        .retry_policy(HttpRetryConfig {
            max_retry: 0,
            initial_backoff_ms: std::time::Duration::from_millis(1),
            ..Default::default()
        })
        .build();
    let retried_action = ActionBuilder::new("test_webhook_retried")
        .webhook_config(&retried_server.url())
        .retry_policy(HttpRetryConfig {
            max_retry: 2,
            initial_backoff_ms: std::time::Duration::from_millis(1),
            ..Default::default()
        })
        .build();

    // Each action's own policy governs its retries: 503 exhausts `max_retry: 0`
    // after one attempt and `max_retry: 2` after three.
    let no_retry_mock = no_retry_server
        .mock("POST", "/")
        .with_status(503)
        .with_body("Service Unavailable")
        .expect(1)
        .create_async()
        .await;
    let retried_mock = retried_server
        .mock("POST", "/")
        .with_status(503)
        .with_body("Service Unavailable")
        .expect(3)
        .create_async()
        .await;

    let base_http_config = BaseHttpClientConfig::default();
    let actions = Arc::new(
        vec![no_retry_action, retried_action].into_iter().map(|n| (n.name.clone(), n)).collect(),
    );
    let action_dispatcher = ActionDispatcher::new(actions, base_http_config).await.unwrap();

    for (action_name, monitor_id, block_number) in
        [("test_webhook_no_retry", 5, 404), ("test_webhook_retried", 6, 505)]
    {
        let monitor_match = MonitorMatch::builder(
            monitor_id,
            "Test Monitor".to_string(),
            action_name.to_string(),
            block_number,
            Default::default(),
        )
        .transaction_match(json!({}))
        .decoded_call(None)
        .build();

        let result = action_dispatcher.execute(ActionPayload::Single(monitor_match)).await;
        assert!(result.is_err(), "{action_name} should fail on 503");
    }

    no_retry_mock.assert();
    retried_mock.assert();
}

#[tokio::test]
async fn test_failure_with_invalid_url() {
    // Port 1 is reserved, guaranteeing connection refusal without a mock server.
    let mock_discord_action = ActionBuilder::new("test_invalid_url")
        .discord_config("http://127.0.0.1:1")
        .retry_policy(HttpRetryConfig {
            max_retry: 0,
            initial_backoff_ms: std::time::Duration::from_millis(1),
            ..Default::default()
        })
        .build();

    let base_http_config = BaseHttpClientConfig::default();
    let actions =
        Arc::new(vec![mock_discord_action].into_iter().map(|t| (t.name.clone(), t)).collect());
    let action_dispatcher = ActionDispatcher::new(actions, base_http_config).await.unwrap();

    let monitor_match = MonitorMatch::builder(
        4,
        "Test Monitor".to_string(),
        "test_invalid_url".to_string(),
        101,
        Default::default(),
    )
    .transaction_match(json!({}))
    .decoded_call(None)
    .build();

    let payload = ActionPayload::Single(monitor_match.clone());
    let result = action_dispatcher.execute(payload).await;

    assert!(result.is_err());
}
