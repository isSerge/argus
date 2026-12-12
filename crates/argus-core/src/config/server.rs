use serde::Deserialize;

/// Configuration for the REST API server.
#[derive(Debug, Deserialize, Clone)]
pub struct ServerConfig {
    /// Address and port for the HTTP server to listen on.
    #[serde(default = "default_api_server_listen_address")]
    pub listen_address: String,

    /// Optional API key for securing write-endpoints.
    /// If not set in config, falls back to `ARGUS_API_KEY` env var.
    #[serde(rename = "api_key", default = "default_api_key_from_env")]
    pub api_key: Option<String>,

    /// Maximum age (in seconds) before staleness is reported: `GET /health`
    /// requires a completed poll cycle (or active backfill progress), while
    /// `GET /ready` requires block-indexing progress.
    #[serde(default = "default_health_staleness_threshold_secs")]
    pub health_staleness_threshold_secs: u64,
}

impl Default for ServerConfig {
    fn default() -> Self {
        Self {
            listen_address: default_api_server_listen_address(),
            api_key: None,
            health_staleness_threshold_secs: default_health_staleness_threshold_secs(),
        }
    }
}

/// Provides the default value for api_server_listen_address.
fn default_api_server_listen_address() -> String {
    "0.0.0.0:8080".to_string()
}

/// Loads the API key from the `ARGUS_API_KEY` environment variable.
fn default_api_key_from_env() -> Option<String> {
    std::env::var("ARGUS_API_KEY").ok()
}

/// Provides the default staleness threshold for health checks.
fn default_health_staleness_threshold_secs() -> u64 {
    300
}

#[cfg(test)]
mod tests {
    use config::Config;

    use super::*;

    #[test]
    fn test_default_server_config() {
        let yaml = r#""#; // Empty YAML should use defaults
        let config = Config::builder()
            .add_source(config::File::from_str(yaml, config::FileFormat::Yaml))
            .build()
            .unwrap()
            .try_deserialize::<ServerConfig>()
            .unwrap();
        assert_eq!(config.listen_address, default_api_server_listen_address());
        assert_eq!(config.health_staleness_threshold_secs, 300);
        assert_eq!(ServerConfig::default().health_staleness_threshold_secs, 300);
    }

    #[test]
    fn test_custom_server_config() {
        let yaml = r#"
          listen_address: "0.0.0.0:3333"
          health_staleness_threshold_secs: 60
        "#;
        let config = Config::builder()
            .add_source(config::File::from_str(yaml, config::FileFormat::Yaml))
            .build()
            .unwrap()
            .try_deserialize::<ServerConfig>()
            .unwrap();
        assert_eq!(config.listen_address, "0.0.0.0:3333");
        assert_eq!(config.health_staleness_threshold_secs, 60);
    }
}
