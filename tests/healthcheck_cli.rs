//! Drives the real binary: the process exit code and stderr line are what Docker's
//! `HEALTHCHECK` consumes, so they are pinned at the process boundary, not via the
//! library seam (`src/cmd/healthcheck.rs` tests).

use std::process::Output;
use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};
use tokio::{
    net::{TcpListener, TcpStream},
    process::Command,
};

fn argus() -> Command {
    // stderr is the probe's line alone, whatever the developer's shell exports.
    let mut command = Command::new(env!("CARGO_BIN_EXE_argus"));
    command.env("RUST_LOG", "off").kill_on_drop(true);
    command
}

/// A loopback port with nothing listening: bound, read, released.
async fn dead_port() -> u16 {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    listener.local_addr().unwrap().port()
}

async fn probe(url: &str) -> Output {
    argus().arg("healthcheck").arg(url).output().await.unwrap()
}

#[tokio::test]
async fn two_xx_exits_0_with_no_stderr() {
    let mut server = mockito::Server::new_async().await;
    server.mock("GET", "/health").with_status(200).create_async().await;

    let out = probe(&format!("{}/health", server.url())).await;

    assert_eq!(out.status.code(), Some(0));
    assert!(out.stderr.is_empty(), "{}", String::from_utf8_lossy(&out.stderr));
}

#[tokio::test]
async fn non_2xx_exits_1_with_the_status_line() {
    let mut server = mockito::Server::new_async().await;
    server.mock("GET", "/health").with_status(503).create_async().await;
    let url = format!("{}/health", server.url());

    let out = probe(&url).await;

    assert_eq!(out.status.code(), Some(1));
    assert_eq!(String::from_utf8_lossy(&out.stderr), format!("{url}: 503 Service Unavailable\n"));
}

#[tokio::test]
async fn no_answer_exits_2_with_the_transport_line() {
    let url = format!("http://127.0.0.1:{}/health", dead_port().await);

    let out = probe(&url).await;

    assert_eq!(out.status.code(), Some(2));
    let stderr = String::from_utf8_lossy(&out.stderr);
    assert!(stderr.starts_with(&format!("{url}: ")), "{stderr}");
}

#[tokio::test]
async fn port_knob_steers_the_default_url() {
    let mut server = mockito::Server::new_async().await;
    let mock = server.mock("GET", "/health").with_status(200).expect(1).create_async().await;
    let port = reqwest::Url::parse(&server.url()).unwrap().port().unwrap();

    let out = argus()
        .arg("healthcheck")
        .env("ARGUS_HEALTHCHECK_PORT", port.to_string())
        .output()
        .await
        .unwrap();

    assert_eq!(out.status.code(), Some(0));
    mock.assert();
}

#[tokio::test]
async fn positional_url_wins_over_the_port_knob() {
    let mut server = mockito::Server::new_async().await;
    let mock = server.mock("GET", "/health").with_status(200).expect(1).create_async().await;
    let url = format!("{}/health", server.url());

    // Garbage knob: consulted, it would exit 3 (`a_knob_that_is_not_a_port_exits_3_without_sending`).
    let out = argus()
        .arg("healthcheck")
        .arg(&url)
        .env("ARGUS_HEALTHCHECK_PORT", "abc")
        .output()
        .await
        .unwrap();

    assert_eq!(out.status.code(), Some(0));
    mock.assert();
}

#[tokio::test]
async fn a_knob_that_is_not_a_port_exits_3_without_sending() {
    let out = argus()
        .arg("healthcheck")
        .env("ARGUS_HEALTHCHECK_PORT", "8080@some.host")
        .output()
        .await
        .unwrap();

    assert_eq!(out.status.code(), Some(3));
    assert_eq!(
        String::from_utf8_lossy(&out.stderr),
        "ARGUS_HEALTHCHECK_PORT=\"8080@some.host\" is not a port (1-65535)\n"
    );
}

/// Accepts and holds every connection: a misrouted probe stalls here instead of erroring.
async fn recording_proxy() -> (String, Arc<AtomicUsize>) {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let url = format!("http://{}", listener.local_addr().unwrap());
    let hits = Arc::new(AtomicUsize::new(0));
    let counter = Arc::clone(&hits);
    tokio::spawn(async move {
        let mut held = Vec::<TcpStream>::new();
        while let Ok((stream, _)) = listener.accept().await {
            counter.fetch_add(1, Ordering::SeqCst);
            held.push(stream);
        }
    });
    (url, hits)
}

#[tokio::test]
async fn proxy_env_does_not_reroute_the_probe() {
    let mut server = mockito::Server::new_async().await;
    let mock = server.mock("GET", "/health").with_status(200).expect(1).create_async().await;
    let (proxy, hits) = recording_proxy().await;

    // hyper_util get_first_env returns the first *set* variable: set-to-empty shadows an
    // ambient lowercase one, and an empty NO_PROXY exempts no host.
    let out = argus()
        .arg("healthcheck")
        .arg(format!("{}/health", server.url()))
        .env("HTTP_PROXY", &proxy)
        .env("ALL_PROXY", "")
        .env("NO_PROXY", "")
        .output()
        .await
        .unwrap();

    assert_eq!(out.status.code(), Some(0), "{}", String::from_utf8_lossy(&out.stderr));
    assert_eq!(hits.load(Ordering::SeqCst), 0, "probe reached the proxy");
    mock.assert();
}
