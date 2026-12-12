//! Integration tests for the ActionDispatcher service

use std::sync::Arc;

use argus_core::{
    config::HttpRetryConfig,
    models::{
        NotificationMessage,
        action::{ActionConfig, ActionTypeConfig, DiscordConfig},
        monitor_match::MonitorMatch,
    },
    test_utils::{ActionBuilder, create_test_monitor_match},
};
use argus_dispatch::{ActionDispatcher, ActionPayload, http_client::HttpClientPool};
use serde_json::json;
use url::Url;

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

    let http_client_pool = Arc::new(HttpClientPool::default());
    let actions =
        Arc::new(vec![mock_discord_action].into_iter().map(|n| (n.name.clone(), n)).collect());
    let action_dispatcher = ActionDispatcher::new(actions, http_client_pool).await.unwrap();

    let monitor_match = create_test_monitor_match("Test Monitor", "test_discord");

    let payload = ActionPayload::Single(monitor_match.clone());
    let result = action_dispatcher.execute(payload).await;

    assert!(result.is_ok());
    mock.assert();
}

#[tokio::test]
async fn test_stdout_action_success() {
    let stdout_action = ActionBuilder::new("test_stdout").stdout_config(None).build();

    let http_client_pool = Arc::new(HttpClientPool::default());
    let actions = Arc::new(vec![stdout_action].into_iter().map(|n| (n.name.clone(), n)).collect());
    let action_dispatcher = ActionDispatcher::new(actions, http_client_pool).await.unwrap();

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

    // Mock a server that fails twice with a retryable error, then succeeds.
    let mock = server
        .mock("POST", "/")
        .with_status(503)
        .with_body("Service Unavailable")
        .expect(3)
        .create_async()
        .await;

    let http_client_pool = Arc::new(HttpClientPool::default());
    let actions =
        Arc::new(vec![mock_discord_action].into_iter().map(|n| (n.name.clone(), n)).collect());
    let action_dispatcher = ActionDispatcher::new(actions, http_client_pool).await.unwrap();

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

    // The final result should be an error because the mock never returns a success
    // status.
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

    // Mock a server that returns a 400 Bad Request, which is a non-retryable error.
    let mock = server
        .mock("POST", "/")
        .with_status(400)
        .with_body("Bad Request")
        .expect(1) // Should only be called once
        .create_async()
        .await;

    let http_client_pool = Arc::new(HttpClientPool::default());
    let actions =
        Arc::new(vec![mock_discord_action].into_iter().map(|n| (n.name.clone(), n)).collect());
    let action_dispatcher = ActionDispatcher::new(actions, http_client_pool).await.unwrap();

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
async fn test_failure_with_invalid_url() {
    let mock_discord_action = ActionBuilder::new("test_invalid_url")
        .discord_config("http://127.0.0.1:1") // Invalid URL that will fail to connect
        .retry_policy(HttpRetryConfig {
            max_retry: 0,
            initial_backoff_ms: std::time::Duration::from_millis(1),
            ..Default::default()
        })
        .build();

    let http_client_pool = Arc::new(HttpClientPool::default());
    let actions =
        Arc::new(vec![mock_discord_action].into_iter().map(|t| (t.name.clone(), t)).collect());
    let action_dispatcher = ActionDispatcher::new(actions, http_client_pool).await.unwrap();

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
