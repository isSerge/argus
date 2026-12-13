//! Integration tests for the NATS event publisher; `#[ignore]`d because they
//! require a Docker-hosted NATS broker.

#![cfg(feature = "nats")]

mod common;

use std::time::Duration;

use alloy::primitives::TxHash;
use argus_core::models::action::NatsConfig;
use argus_core::models::monitor_match::MonitorMatch;
use argus_dispatch::publisher::NatsEventPublisher;
use argus_dispatch::{ActionPayload, publisher::EventPublisher};
use tokio::time::timeout;
use tokio_stream::StreamExt;

use common::{DockerComposeGuard, NATS_DOCKER_COMPOSE};

fn create_test_payload() -> ActionPayload {
    let monitor_match = MonitorMatch::builder(
        1,
        "test-monitor".to_string(),
        "test-action".to_string(),
        123,
        TxHash::default(),
    )
    .transaction_match(serde_json::json!({ "foo": "bar" }))
    .decoded_call(None)
    .build();
    ActionPayload::Single(monitor_match)
}

#[tokio::test]
#[ignore]
async fn test_nats_publisher_integration() {
    let _docker_guard = DockerComposeGuard::new(NATS_DOCKER_COMPOSE);

    let nats_config = NatsConfig {
        urls: "nats://127.0.0.1:4222".to_string(),
        subject: "argus-integration-test".to_string(),
        credentials: None,
    };

    let publisher = NatsEventPublisher::from_config(&nats_config).await.unwrap();

    let client = async_nats::connect(&nats_config.urls).await.unwrap();
    let mut subscriber = client.subscribe(nats_config.subject.clone()).await.unwrap();

    let payload = create_test_payload();
    let serialized_payload = payload.context().unwrap().to_string();
    let key = payload.action_name();

    publisher.publish(&nats_config.subject, &key, serialized_payload.as_bytes()).await.unwrap();
    publisher.flush().await.unwrap();

    let message_result = timeout(Duration::from_secs(10), subscriber.next()).await;
    assert!(message_result.is_ok(), "Timed out waiting for message from NATS");

    let message = message_result.unwrap().unwrap();
    assert_eq!(message.payload.to_vec(), serialized_payload.as_bytes());
}
