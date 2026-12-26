use std::{net::SocketAddr, sync::Arc, time::Duration};

use argus::context::AppMetrics;
use argus_api::http_server;
use argus_core::{
    config::{AppConfig, ServerConfig},
    models::{
        NetworkId,
        action::{ActionConfig, ActionTypeConfig, StdoutConfig},
        monitor::{MonitorConfig, MonitorStatus},
    },
    persistence::traits::AppRepository,
};
use argus_monitor::test_utils::create_monitor_validator;
use argus_store::SqliteStateRepository;
use reqwest::Client;
use tokio::{io::AsyncReadExt, net::TcpStream, sync::watch, task};
use tokio_util::sync::CancellationToken;

pub async fn create_test_repo() -> Arc<SqliteStateRepository> {
    let repo = SqliteStateRepository::new("sqlite::memory:")
        .await
        .expect("Failed to create in-memory repo");
    repo.run_migrations().await.expect("Failed to run migrations");
    Arc::new(repo)
}

pub async fn create_test_repo_without_migrations() -> Arc<SqliteStateRepository> {
    let repo = SqliteStateRepository::new("sqlite::memory:")
        .await
        .expect("Failed to create in-memory repo");
    Arc::new(repo)
}

pub fn create_test_server_config(address: &str) -> Arc<AppConfig> {
    Arc::new(AppConfig {
        network_id: NetworkId::default(),
        server: ServerConfig { listen_address: address.into(), ..Default::default() },
        ..Default::default()
    })
}

pub struct TestServer {
    pub address: SocketAddr,
    pub server_handle: task::JoinHandle<()>,
    pub shutdown: CancellationToken,
    pub client: Client,
    /// Clone of the metrics the server holds, for simulating ingestor states.
    pub app_metrics: AppMetrics,
    /// The config the server runs with, for reading thresholds in tests.
    pub config: Arc<AppConfig>,
    _config_rx: Option<watch::Receiver<()>>,
}

impl TestServer {
    pub async fn new(repo: Arc<dyn AppRepository>) -> Self {
        let mut config = create_test_server_config("127.0.0.1:0").as_ref().clone();
        config.server.api_key = Some("test-key".to_string());
        Self::new_with_config(repo, config).await
    }

    /// Starts a [`TestServer`] with a caller-provided [`AppConfig`], for tests
    /// that need non-default settings (e.g. a custom staleness threshold).
    /// Binds an ephemeral port and overwrites `listen_address` with it.
    pub async fn new_with_config(repo: Arc<dyn AppRepository>, mut config: AppConfig) -> Self {
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.expect("Failed to bind");
        let addr = listener.local_addr().expect("Failed to get address");
        drop(listener); // Release port for the app to use
        config.server.listen_address = addr.to_string();

        let config = Arc::new(config);

        let metrics = AppMetrics::default();
        let (config_tx, config_rx) = watch::channel(());
        let shutdown = CancellationToken::new();

        // Create a basic MonitorValidator for tests
        let actions = repo.get_actions(&config.network_id).await.unwrap_or_default();
        let monitor_validator = Arc::new(create_monitor_validator(&actions, None).await);

        // Clones are kept on TestServer so tests can drive ingestor state.
        let server_config = config.clone();
        let server_metrics = metrics.clone();
        let server_shutdown = shutdown.clone();
        let server_handle = task::spawn(async move {
            http_server::run_server_from_config(
                server_config,
                repo,
                server_metrics,
                config_tx,
                monitor_validator,
                server_shutdown.cancelled_owned(),
            )
            .await;
        });

        // Wait for server to start
        tokio::time::sleep(std::time::Duration::from_millis(500)).await;

        Self {
            address: addr,
            server_handle,
            shutdown,
            client: Client::new(),
            app_metrics: metrics,
            config,
            _config_rx: Some(config_rx),
        }
    }

    pub async fn new_with_test_monitors() -> (Self, Arc<SqliteStateRepository>) {
        let repo = create_test_repo().await;
        let network_id = NetworkId::default();

        // Add test monitors
        let add_result = repo
            .add_monitors(
                &network_id,
                vec![MonitorConfig {
                    name: "Test Monitor".to_string(),
                    network: network_id.clone(),
                    address: None,
                    abi_name: None,
                    filter_script: "true".to_string(),
                    actions: vec![],
                    status: MonitorStatus::default(),
                }],
            )
            .await;
        assert!(add_result.is_ok(), "Failed to add test monitor");

        let server = Self::new(repo.clone()).await;
        (server, repo)
    }

    pub async fn new_with_multiple_monitors() -> (Self, Arc<SqliteStateRepository>) {
        let repo = create_test_repo().await;
        let network_id = NetworkId::default();

        // Add test monitors
        let add_result = repo
            .add_monitors(
                &network_id,
                vec![
                    MonitorConfig {
                        name: "Test Monitor".to_string(),
                        network: network_id.clone(),
                        address: None,
                        abi_name: None,
                        filter_script: "true".to_string(),
                        actions: vec![],
                        status: MonitorStatus::default(),
                    },
                    MonitorConfig {
                        name: "Another Monitor".to_string(),
                        network: network_id.clone(),
                        address: None,
                        abi_name: None,
                        filter_script: "false".to_string(),
                        actions: vec![],
                        status: MonitorStatus::default(),
                    },
                ],
            )
            .await;
        assert!(add_result.is_ok(), "Failed to add test monitors");

        let server = Self::new(repo.clone()).await;
        (server, repo)
    }

    pub async fn new_with_test_actions() -> (Self, Arc<SqliteStateRepository>) {
        let repo = create_test_repo().await;
        let network_id = NetworkId::default();

        // Add test actions
        let add_result = repo
            .create_action(
                &network_id,
                ActionConfig {
                    id: None,
                    name: "Test Action".to_string(),
                    config: ActionTypeConfig::Stdout(StdoutConfig { message: None }),
                    policy: None,
                },
            )
            .await;
        assert!(add_result.is_ok(), "Failed to add test action");

        let server = Self::new(repo.clone()).await;
        (server, repo)
    }

    pub async fn new_with_multiple_actions() -> (Self, Arc<SqliteStateRepository>) {
        let repo = create_test_repo().await;
        let network_id = NetworkId::default();

        // Add test actions
        let add_result_1 = repo
            .create_action(
                &network_id,
                ActionConfig {
                    id: None,
                    name: "Test Action".to_string(),
                    config: ActionTypeConfig::Stdout(StdoutConfig { message: None }),
                    policy: None,
                },
            )
            .await;

        let add_result_2 = repo
            .create_action(
                &network_id,
                ActionConfig {
                    id: None,
                    name: "Another Action".to_string(),
                    config: ActionTypeConfig::Stdout(StdoutConfig { message: None }),
                    policy: None,
                },
            )
            .await;

        assert!(add_result_1.is_ok(), "Failed to add test actions");
        assert!(add_result_2.is_ok(), "Failed to add test actions");

        let server = Self::new(repo.clone()).await;
        (server, repo)
    }

    pub async fn new_with_test_abis() -> (Self, Arc<SqliteStateRepository>) {
        let repo = create_test_repo().await;

        // Add test ABI
        let abi_content = r#"[{"type":"function","name":"transfer","inputs":[{"name":"to","type":"address"},{"name":"amount","type":"uint256"}]}]"#;
        let add_result = repo.create_abi("Test ABI", abi_content).await;
        assert!(add_result.is_ok(), "Failed to add test ABI");

        let server = Self::new(repo.clone()).await;
        (server, repo)
    }

    pub async fn new_with_multiple_abis() -> (Self, Arc<SqliteStateRepository>) {
        let repo = create_test_repo().await;

        // Add test ABIs
        let abi1_content = r#"[{"type":"function","name":"transfer"}]"#;
        let abi2_content = r#"[{"type":"function","name":"approve"}]"#;
        let add_result_1 = repo.create_abi("Test ABI", abi1_content).await;
        let add_result_2 = repo.create_abi("Another ABI", abi2_content).await;

        assert!(add_result_1.is_ok(), "Failed to add test ABIs");
        assert!(add_result_2.is_ok(), "Failed to add test ABIs");

        let server = Self::new(repo.clone()).await;
        (server, repo)
    }

    pub async fn get(&self, path: &str) -> reqwest::Response {
        let url = format!("http://{}{}", self.address, path);
        self.client.get(&url).send().await.expect("Request failed")
    }

    pub async fn post(&self, path: &str) -> reqwest::RequestBuilder {
        let url = format!("http://{}{}", self.address, path);
        self.client.post(&url)
    }

    pub async fn patch(&self, path: &str) -> reqwest::RequestBuilder {
        let url = format!("http://{}{}", self.address, path);
        self.client.patch(&url)
    }

    /// Simulates supervisor shutdown so config-change writes are observable as a missing listener.
    pub fn drop_supervisor_receiver(&mut self) {
        self._config_rx = None;
    }

    /// Reports whether a config-change signal arrived since the last call, resetting the flag;
    /// `false` once the receiver is dropped or the sender is gone.
    pub fn config_has_pending_signal(&mut self) -> bool {
        self._config_rx
            .as_mut()
            .map(|rx| {
                let pending = rx.has_changed().unwrap_or(false);
                rx.borrow_and_update();
                pending
            })
            .unwrap_or(false)
    }

    pub fn cleanup(self) {
        self.server_handle.abort();
    }
}

const CONNECT_TIMEOUT: Duration = Duration::from_secs(5);

/// Connects to `address` within a deadline, retrying while the server is still starting.
pub async fn connect(address: SocketAddr) -> TcpStream {
    tokio::time::timeout(CONNECT_TIMEOUT, async {
        loop {
            if let Ok(stream) = TcpStream::connect(address).await {
                break stream;
            }
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    })
    .await
    .expect("HTTP server must come up")
}

/// Waits until `address` refuses connections, i.e. the listener has closed.
pub async fn wait_until_refusing(address: SocketAddr) {
    tokio::time::timeout(CONNECT_TIMEOUT, async {
        while TcpStream::connect(address).await.is_ok() {
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    })
    .await
    .expect("listener must close");
}

/// Reads one HTTP/1.1 head (up to the blank line) from a raw socket.
pub async fn read_head(socket: &mut TcpStream) -> String {
    let mut head = Vec::new();
    let mut byte = [0u8; 1];
    while !head.ends_with(b"\r\n\r\n") {
        socket.read_exact(&mut byte).await.expect("read head");
        head.push(byte[0]);
    }
    String::from_utf8(head).expect("utf-8")
}

/// Reads one HTTP/1.1 response — head plus the `content-length` body — from a raw socket.
pub async fn read_response(socket: &mut TcpStream) -> String {
    let head = read_head(socket).await;
    let content_length: usize = head
        .to_ascii_lowercase()
        .lines()
        .find_map(|line| line.strip_prefix("content-length:"))
        .expect("content-length")
        .trim()
        .parse()
        .expect("length");
    let mut body = vec![0u8; content_length];
    socket.read_exact(&mut body).await.expect("read body");
    format!("{head}{}", String::from_utf8_lossy(&body))
}
