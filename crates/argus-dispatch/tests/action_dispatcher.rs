//! Broker-delivery tests for ActionDispatcher; docker-backed cases stay
//! `#[ignore]`d so plain `cargo test` never needs external services.

#![cfg(any(feature = "kafka", feature = "rabbitmq", feature = "nats"))]

#[cfg(any(feature = "rabbitmq", feature = "nats"))]
mod common;

use std::sync::Arc;

use argus_core::models::monitor_match::MonitorMatch;
use argus_core::test_utils::ActionBuilder;
use argus_dispatch::{ActionDispatcher, ActionPayload, http_client::HttpClientPool};
use serde_json::json;

#[cfg(any(feature = "rabbitmq", feature = "nats"))]
use common::DockerComposeGuard;

#[cfg(any(feature = "rabbitmq", feature = "nats"))]
use argus_dispatch::error::ActionDispatcherError;
#[cfg(feature = "rabbitmq")]
use lapin::{
    Connection, ConnectionProperties, ExchangeKind,
    options::{BasicConsumeOptions, ExchangeDeclareOptions, QueueBindOptions, QueueDeclareOptions},
    types::FieldTable,
};
#[cfg(feature = "kafka")]
use rdkafka::consumer::Consumer;
#[cfg(any(feature = "rabbitmq", feature = "nats"))]
use tokio_stream::StreamExt;

#[cfg(feature = "rabbitmq")]
const RABBITMQ_DOCKER_COMPOSE: &str =
    "../../examples/11_action_with_rabbitmq_publisher/docker-compose.yml";
#[cfg(feature = "nats")]
const NATS_DOCKER_COMPOSE: &str = "../../examples/12_action_with_nats_publisher/docker-compose.yml";

#[cfg(feature = "kafka")]
#[tokio::test]
async fn test_kafka_action_success() {
    let mock_cluster =
        rdkafka::mocking::MockCluster::new(1).expect("Failed to create mock cluster");
    let topic = "test-topic";
    mock_cluster.create_topic(topic, 1, 1).expect("Failed to create topic");

    let consumer: rdkafka::consumer::StreamConsumer = rdkafka::ClientConfig::new()
        .set("bootstrap.servers", mock_cluster.bootstrap_servers())
        .set("group.id", "test-group")
        .set("auto.offset.reset", "earliest")
        .create()
        .expect("Failed to create consumer");
    consumer.subscribe(&[topic]).expect("Failed to subscribe to topic");

    let kafka_action = ActionBuilder::new("test_kafka")
        .kafka_config(&mock_cluster.bootstrap_servers(), topic)
        .build();

    let http_client_pool = Arc::new(HttpClientPool::default());
    let actions = Arc::new(vec![kafka_action].into_iter().map(|n| (n.name.clone(), n)).collect());
    let action_dispatcher = ActionDispatcher::new(actions, http_client_pool).await.unwrap();

    let monitor_match = MonitorMatch::builder(
        1,
        "Test Monitor".to_string(),
        "test_kafka".to_string(),
        123,
        Default::default(),
    )
    .transaction_match(json!({"value": "100"}))
    .decoded_call(None)
    .build();
    let payload = ActionPayload::Single(monitor_match.clone());
    let result = action_dispatcher.execute(payload.clone()).await;
    assert!(result.is_ok(), "Kafka action should succeed, got error: {:?}", result.err());

    let message = tokio::time::timeout(std::time::Duration::from_secs(5), consumer.recv())
        .await
        .expect("Timeout waiting for message")
        .expect("Failed to receive message");

    let expected_payload = serde_json::to_vec(&payload.context().unwrap()).unwrap();
    use rdkafka::Message;
    assert_eq!(message.payload(), Some(expected_payload.as_slice()));
    assert_eq!(message.key(), Some(monitor_match.id.as_bytes()));
    assert_eq!(message.topic(), topic);
}

#[cfg(feature = "kafka")]
#[tokio::test]
async fn test_kafka_action_failure() {
    // Nothing listens on port 1, so the publisher's connection fails immediately.
    let kafka_action =
        ActionBuilder::new("test_kafka_failure").kafka_config("127.0.0.1:1", "test-topic").build();

    let http_client_pool = Arc::new(HttpClientPool::default());
    let actions = Arc::new(vec![kafka_action].into_iter().map(|n| (n.name.clone(), n)).collect());
    let action_dispatcher = ActionDispatcher::new(actions, http_client_pool).await.unwrap();

    let monitor_match = MonitorMatch::builder(
        1,
        "Test Monitor".to_string(),
        "test_kafka_failure".to_string(),
        123,
        Default::default(),
    )
    .transaction_match(json!({"value": "100"}))
    .decoded_call(None)
    .build();

    let payload = ActionPayload::Single(monitor_match.clone());
    let result = action_dispatcher.execute(payload).await;

    assert!(result.is_err());
}

// Needs a real RabbitMQ instance, hence the `#[ignore]`.
#[cfg(feature = "rabbitmq")]
#[tokio::test]
#[ignore]
async fn test_rabbitmq_action_success() {
    let _docker_guard = DockerComposeGuard::new(RABBITMQ_DOCKER_COMPOSE);
    let rabbitmq_uri = "amqp://guest:guest@localhost:5672/%2f";
    // Process ID keeps the exchange name unique across parallel test runs.
    let exchange = &format!("test-exchange-{}", std::process::id());
    let routing_key = "test-key";

    let conn = Connection::connect(rabbitmq_uri, ConnectionProperties::default())
        .await
        .expect("Failed to connect to RabbitMQ");
    let channel = conn.create_channel().await.expect("Failed to create channel");

    // RabbitMqEventPublisher::from_config declares the exchange on its own
    // connection; declaring it here first prevents the queue bind from racing
    // against that declaration.
    channel
        .exchange_declare(
            exchange,
            ExchangeKind::Topic,
            ExchangeDeclareOptions { durable: true, ..Default::default() },
            FieldTable::default(),
        )
        .await
        .expect("Failed to declare exchange");

    let queue = channel
        .queue_declare("", QueueDeclareOptions::default(), FieldTable::default())
        .await
        .expect("Failed to declare queue");
    channel
        .queue_bind(
            queue.name().as_str(),
            exchange,
            routing_key,
            QueueBindOptions::default(),
            FieldTable::default(),
        )
        .await
        .expect("Failed to bind queue");
    let mut consumer = channel
        .basic_consume(
            queue.name().as_str(),
            "test-consumer",
            BasicConsumeOptions::default(),
            FieldTable::default(),
        )
        .await
        .expect("Failed to create consumer");

    let rabbitmq_action = ActionBuilder::new("test_rabbitmq")
        .rabbitmq_config(rabbitmq_uri, exchange, routing_key)
        .build();

    let http_client_pool = Arc::new(HttpClientPool::default());
    let actions =
        Arc::new(vec![rabbitmq_action].into_iter().map(|n| (n.name.clone(), n)).collect());
    let action_dispatcher = ActionDispatcher::new(actions, http_client_pool).await.unwrap();

    let monitor_match = MonitorMatch::builder(
        1,
        "Test Monitor".to_string(),
        "test_rabbitmq".to_string(),
        123,
        Default::default(),
    )
    .transaction_match(json!({"value": "100"}))
    .decoded_call(None)
    .build();
    let payload = ActionPayload::Single(monitor_match.clone());
    let result = action_dispatcher.execute(payload.clone()).await;
    assert!(result.is_ok(), "RabbitMQ action should succeed, got error: {:?}", result.err());

    let delivery = tokio::time::timeout(std::time::Duration::from_secs(5), consumer.next())
        .await
        .expect("Timeout waiting for message")
        .expect("Failed to receive message")
        .expect("Error in received message");

    let expected_payload = serde_json::to_vec(&payload.context().unwrap()).unwrap();
    assert_eq!(delivery.data, expected_payload);
    assert_eq!(delivery.exchange.as_str(), exchange);
    assert_eq!(delivery.routing_key.as_str(), routing_key);
}

#[cfg(feature = "rabbitmq")]
#[tokio::test]
async fn test_rabbitmq_action_failure() {
    // Nothing listens on port 1, so the connection fails with a config error
    // instead of a delivery failure.
    let rabbitmq_action = ActionBuilder::new("test_rabbitmq_failure")
        .rabbitmq_config("amqp://guest:guest@127.0.0.1:1/%2f", "test-exchange", "test-key")
        .build();

    let http_client_pool = Arc::new(HttpClientPool::default());
    let actions =
        Arc::new(vec![rabbitmq_action].into_iter().map(|n| (n.name.clone(), n)).collect());
    let action_dispatcher = ActionDispatcher::new(actions, http_client_pool).await.unwrap();

    let monitor_match = MonitorMatch::builder(
        1,
        "Test Monitor".to_string(),
        "test_rabbitmq_failure".to_string(),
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

    let http_client_pool = Arc::new(HttpClientPool::default());
    let actions = Arc::new(vec![nats_action].into_iter().map(|n| (n.name.clone(), n)).collect());
    let action_dispatcher = ActionDispatcher::new(actions, http_client_pool).await.unwrap();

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

    let http_client_pool = Arc::new(HttpClientPool::default());
    let actions = Arc::new(vec![nats_action].into_iter().map(|n| (n.name.clone(), n)).collect());
    let action_dispatcher = ActionDispatcher::new(actions, http_client_pool).await.unwrap();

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
