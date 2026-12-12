use std::{sync::Arc, time::Duration};

use crate::helpers::*;
use argus_core::persistence::{PersistenceError, traits::MockAppRepository};

#[tokio::test]
async fn health_endpoint_returns_ok_on_fresh_server() {
    let repo = create_test_repo().await;
    let server = TestServer::new(repo).await;

    let resp = server.get("/health").await;

    assert_eq!(resp.status(), 200);
    let body: serde_json::Value = resp.json().await.expect("Failed to parse JSON");
    assert_eq!(body["status"], "ok");
    assert_eq!(body["checks"]["database"], "ok");
    assert_eq!(body["checks"]["ingestor"], "ok");

    server.cleanup();
}

#[tokio::test]
async fn health_endpoint_ok_during_in_flight_backfill() {
    let repo = create_test_repo().await;
    let server = TestServer::new(repo).await;
    let threshold = Duration::from_secs(server.config.server.health_staleness_threshold_secs);
    {
        let mut metrics = server.app_metrics.metrics.write().await;
        metrics.start_time = tokio::time::Instant::now() - threshold - Duration::from_secs(10);
        metrics.last_poll_ok_at = None;
        metrics.last_progress_at = Some(tokio::time::Instant::now());
    }

    let resp = server.get("/health").await;

    assert_eq!(resp.status(), 200);
    let body: serde_json::Value = resp.json().await.expect("Failed to parse JSON");
    assert_eq!(body["status"], "ok");
    assert_eq!(body["checks"]["database"], "ok");
    assert_eq!(body["checks"]["ingestor"], "ok");

    server.cleanup();
}

#[tokio::test]
async fn health_endpoint_unhealthy_when_ingestor_stale() {
    let repo = create_test_repo().await;
    let server = TestServer::new(repo).await;
    let threshold = Duration::from_secs(server.config.server.health_staleness_threshold_secs);
    server.app_metrics.metrics.write().await.last_poll_ok_at =
        Some(tokio::time::Instant::now() - threshold - Duration::from_secs(10));

    let resp = server.get("/health").await;

    assert_eq!(resp.status(), 503);
    let body: serde_json::Value = resp.json().await.expect("Failed to parse JSON");
    assert_eq!(body["status"], "unhealthy");
    assert_eq!(body["checks"]["database"], "ok");
    assert_eq!(body["checks"]["ingestor"], "stale");

    server.cleanup();
}

#[tokio::test]
async fn health_endpoint_unhealthy_when_startup_grace_expires() {
    let repo = create_test_repo().await;
    let server = TestServer::new(repo).await;
    let threshold = Duration::from_secs(server.config.server.health_staleness_threshold_secs);
    server.app_metrics.metrics.write().await.start_time =
        tokio::time::Instant::now() - threshold - Duration::from_secs(10);

    let resp = server.get("/health").await;

    assert_eq!(resp.status(), 503);
    let body: serde_json::Value = resp.json().await.expect("Failed to parse JSON");
    assert_eq!(body["status"], "unhealthy");
    assert_eq!(body["checks"]["database"], "ok");
    assert_eq!(body["checks"]["ingestor"], "stale");

    server.cleanup();
}

#[tokio::test]
async fn health_endpoint_recovers_from_stale_to_ok() {
    let repo = create_test_repo().await;
    let server = TestServer::new(repo).await;
    let threshold = Duration::from_secs(server.config.server.health_staleness_threshold_secs);
    server.app_metrics.metrics.write().await.last_poll_ok_at =
        Some(tokio::time::Instant::now() - threshold - Duration::from_secs(10));

    let stale = server.get("/health").await;
    assert_eq!(stale.status(), 503);
    let stale_body: serde_json::Value = stale.json().await.expect("Failed to parse JSON");
    assert_eq!(stale_body["status"], "unhealthy");
    assert_eq!(stale_body["checks"]["ingestor"], "stale");

    server.app_metrics.metrics.write().await.last_poll_ok_at = Some(tokio::time::Instant::now());

    let ok = server.get("/health").await;
    assert_eq!(ok.status(), 200);
    let ok_body: serde_json::Value = ok.json().await.expect("Failed to parse JSON");
    assert_eq!(ok_body["status"], "ok");
    assert_eq!(ok_body["checks"]["ingestor"], "ok");

    server.cleanup();
}

#[tokio::test]
async fn health_ok_while_ready_stale_when_poll_loop_fresh() {
    let repo = create_test_repo().await;
    let server = TestServer::new(repo).await;
    let threshold = Duration::from_secs(server.config.server.health_staleness_threshold_secs);
    {
        let mut metrics = server.app_metrics.metrics.write().await;
        metrics.latest_processed_block = 100;
        metrics.last_progress_at =
            Some(tokio::time::Instant::now() - threshold - Duration::from_secs(10));
        metrics.last_poll_ok_at = Some(tokio::time::Instant::now());
    }

    let health = server.get("/health").await;
    assert_eq!(health.status(), 200);
    let health_body: serde_json::Value = health.json().await.expect("Failed to parse JSON");
    assert_eq!(health_body["checks"]["ingestor"], "ok");

    let ready = server.get("/ready").await;
    assert_eq!(ready.status(), 503);
    let ready_body: serde_json::Value = ready.json().await.expect("Failed to parse JSON");
    assert_eq!(ready_body["status"], "not_ready");
    assert_eq!(ready_body["checks"]["ingestor"], "stale");

    server.cleanup();
}

#[tokio::test]
async fn health_endpoint_honors_custom_staleness_threshold() {
    let repo = create_test_repo().await;
    let mut config = create_test_server_config("127.0.0.1:0").as_ref().clone();
    config.server.api_key = Some("test-key".to_string());
    config.server.health_staleness_threshold_secs = 10;
    let server = TestServer::new_with_config(repo, config).await;
    assert_eq!(server.config.server.health_staleness_threshold_secs, 10);

    // Aged 20s: stale under the custom 10s threshold, fresh under the 300s
    // default — only the configured threshold can explain the verdict below.
    server.app_metrics.metrics.write().await.last_poll_ok_at =
        Some(tokio::time::Instant::now() - Duration::from_secs(20));

    let resp = server.get("/health").await;

    assert_eq!(resp.status(), 503);
    let body: serde_json::Value = resp.json().await.expect("Failed to parse JSON");
    assert_eq!(body["status"], "unhealthy");
    assert_eq!(body["checks"]["database"], "ok");
    assert_eq!(body["checks"]["ingestor"], "stale");

    server.cleanup();
}

#[tokio::test]
async fn health_endpoint_unhealthy_when_db_check_fails() {
    let mut repo = MockAppRepository::new();
    repo.expect_get_actions().returning(|_| Ok(Vec::new()));
    repo.expect_health_check()
        .returning(|| Err(PersistenceError::OperationFailed("db down".to_string())));
    let server = TestServer::new(Arc::new(repo)).await;

    let resp = server.get("/health").await;

    assert_eq!(resp.status(), 503);
    let body: serde_json::Value = resp.json().await.expect("Failed to parse JSON");
    assert_eq!(body["status"], "unhealthy");
    assert_eq!(body["checks"]["database"], "error");
    assert_eq!(body["checks"]["ingestor"], "ok");

    server.cleanup();
}

#[tokio::test]
async fn health_endpoint_reports_combined_db_error_and_stale_ingestor() {
    // Combined failure: both checks fail simultaneously and must render
    // together in one 503 body, not short-circuit on the database verdict.
    let mut repo = MockAppRepository::new();
    repo.expect_get_actions().returning(|_| Ok(Vec::new()));
    repo.expect_health_check()
        .returning(|| Err(PersistenceError::OperationFailed("db down".to_string())));
    let server = TestServer::new(Arc::new(repo)).await;
    let threshold = Duration::from_secs(server.config.server.health_staleness_threshold_secs);
    server.app_metrics.metrics.write().await.last_poll_ok_at =
        Some(tokio::time::Instant::now() - threshold - Duration::from_secs(10));

    let resp = server.get("/health").await;

    assert_eq!(resp.status(), 503);
    let body: serde_json::Value = resp.json().await.expect("Failed to parse JSON");
    assert_eq!(body["status"], "unhealthy");
    assert_eq!(body["checks"]["database"], "error");
    assert_eq!(body["checks"]["ingestor"], "stale");

    server.cleanup();
}

#[tokio::test]
async fn ready_endpoint_not_ready_while_starting() {
    let repo = create_test_repo().await;
    let server = TestServer::new(repo).await;

    let resp = server.get("/ready").await;

    assert_eq!(resp.status(), 503);
    let body: serde_json::Value = resp.json().await.expect("Failed to parse JSON");
    assert_eq!(body["status"], "not_ready");
    assert_eq!(body["checks"]["database"], "ok");
    assert_eq!(body["checks"]["ingestor"], "starting");

    server.cleanup();
}

#[tokio::test]
async fn ready_endpoint_ready_at_block_zero_when_progress_is_fresh() {
    // Regression pin: block 0 (genesis) is a valid processed state, not the
    // pre-start sentinel — freshness is judged by last_progress_at alone.
    let repo = create_test_repo().await;
    let server = TestServer::new(repo).await;
    server.app_metrics.metrics.write().await.last_progress_at = Some(tokio::time::Instant::now());

    let resp = server.get("/ready").await;

    assert_eq!(resp.status(), 200);
    let body: serde_json::Value = resp.json().await.expect("Failed to parse JSON");
    assert_eq!(body["status"], "ready");
    assert_eq!(body["checks"]["database"], "ok");
    assert_eq!(body["checks"]["ingestor"], "ok");

    server.cleanup();
}

#[tokio::test]
async fn ready_endpoint_ready_after_block_processed() {
    let repo = create_test_repo().await;
    let server = TestServer::new(repo).await;
    {
        let mut metrics = server.app_metrics.metrics.write().await;
        metrics.latest_processed_block = 100;
        metrics.last_progress_at = Some(tokio::time::Instant::now());
    }

    let resp = server.get("/ready").await;

    assert_eq!(resp.status(), 200);
    let body: serde_json::Value = resp.json().await.expect("Failed to parse JSON");
    assert_eq!(body["status"], "ready");
    assert_eq!(body["checks"]["database"], "ok");
    assert_eq!(body["checks"]["ingestor"], "ok");

    server.cleanup();
}

#[tokio::test]
async fn ready_endpoint_not_ready_when_ingestor_stale() {
    let repo = create_test_repo().await;
    let server = TestServer::new(repo).await;
    let threshold = Duration::from_secs(server.config.server.health_staleness_threshold_secs);
    {
        let mut metrics = server.app_metrics.metrics.write().await;
        metrics.latest_processed_block = 100;
        metrics.last_progress_at =
            Some(tokio::time::Instant::now() - threshold - Duration::from_secs(10));
    }

    let resp = server.get("/ready").await;

    assert_eq!(resp.status(), 503);
    let body: serde_json::Value = resp.json().await.expect("Failed to parse JSON");
    assert_eq!(body["status"], "not_ready");
    assert_eq!(body["checks"]["database"], "ok");
    assert_eq!(body["checks"]["ingestor"], "stale");

    server.cleanup();
}

#[tokio::test]
async fn ready_endpoint_not_ready_when_db_check_fails() {
    let mut repo = MockAppRepository::new();
    repo.expect_get_actions().returning(|_| Ok(Vec::new()));
    repo.expect_health_check()
        .returning(|| Err(PersistenceError::OperationFailed("db down".to_string())));
    let server = TestServer::new(Arc::new(repo)).await;
    {
        let mut metrics = server.app_metrics.metrics.write().await;
        metrics.latest_processed_block = 100;
        metrics.last_progress_at = Some(tokio::time::Instant::now());
    }

    let resp = server.get("/ready").await;

    assert_eq!(resp.status(), 503);
    let body: serde_json::Value = resp.json().await.expect("Failed to parse JSON");
    assert_eq!(body["status"], "not_ready");
    assert_eq!(body["checks"]["database"], "error");
    assert_eq!(body["checks"]["ingestor"], "ok");

    server.cleanup();
}
