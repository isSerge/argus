use std::{sync::Arc, time::Duration};

use argus_core::persistence::traits::MockAppRepository;
use tokio::{
    io::{AsyncReadExt, AsyncWriteExt},
    net::TcpStream,
    sync::Notify,
};

use crate::helpers::*;

const EXIT_TIMEOUT: Duration = Duration::from_secs(5);

#[tokio::test]
async fn in_flight_request_completes_after_shutdown_signal() {
    let mut repo = MockAppRepository::new();
    repo.expect_get_actions().returning(|_| Ok(Vec::new()));
    let entered = Arc::new(Notify::new());
    {
        let entered = entered.clone();
        repo.expect_health_check().returning(move || {
            entered.notify_one();
            Ok(())
        });
    }
    let TestServer { address, server_handle, shutdown, client, app_metrics, .. } =
        TestServer::new(Arc::new(repo)).await;

    // Held across shutdown so `/health` parks on `metrics.read()` after its DB probe.
    let metrics = app_metrics.metrics.write().await;
    let in_flight =
        tokio::spawn(async move { client.get(format!("http://{address}/health")).send().await });
    entered.notified().await;

    shutdown.cancel();

    // Wait until the listener is closed before releasing the metrics lock.
    wait_until_refusing(address).await;
    assert!(!server_handle.is_finished(), "server must not exit while a request is in flight");
    drop(metrics);

    let resp = tokio::time::timeout(EXIT_TIMEOUT, in_flight)
        .await
        .expect("in-flight request must complete")
        .expect("request task panicked")
        .expect("in-flight request failed");
    assert_eq!(resp.status(), 200);

    tokio::time::timeout(EXIT_TIMEOUT, server_handle)
        .await
        .expect("server must exit after draining")
        .expect("server task panicked");
    assert!(TcpStream::connect(address).await.is_err(), "listener must be closed");
}

#[tokio::test]
async fn idle_keep_alive_connection_does_not_block_shutdown() {
    let server = TestServer::new(create_test_repo().await).await;
    let mut socket = connect(server.address).await;
    socket.write_all(b"GET /health HTTP/1.1\r\nHost: localhost\r\n\r\n").await.expect("send");

    let response = read_response(&mut socket).await;
    assert!(response.starts_with("HTTP/1.1 200"), "{response}");

    server.shutdown.cancel();

    let mut leftover = Vec::new();
    tokio::time::timeout(EXIT_TIMEOUT, socket.read_to_end(&mut leftover))
        .await
        .expect("server must close the idle connection")
        .expect("read to end");
    assert!(leftover.is_empty(), "no further bytes expected: {leftover:?}");

    tokio::time::timeout(EXIT_TIMEOUT, server.server_handle)
        .await
        .expect("server must exit with an idle keep-alive connection")
        .expect("server task panicked");
}
