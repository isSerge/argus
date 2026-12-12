//! A guard that manages the lifecycle of a Docker Compose setup.
//! It runs `docker compose up` on creation and `docker compose down` on drop.
//!
//! Each guard instance is given a unique project name (`-p <name>`) so that
//! concurrent test binaries using the same compose file do not share containers
//! and cannot accidentally tear each other's services down on drop.

use std::process::Command;

#[cfg(feature = "kafka")]
#[allow(dead_code)]
pub const KAFKA_DOCKER_COMPOSE: &str =
    "../../examples/10_action_with_kafka_publisher/docker-compose.yml";
#[cfg(feature = "rabbitmq")]
#[allow(dead_code)]
pub const RABBITMQ_DOCKER_COMPOSE: &str =
    "../../examples/11_action_with_rabbitmq_publisher/docker-compose.yml";
#[cfg(feature = "nats")]
#[allow(dead_code)]
pub const NATS_DOCKER_COMPOSE: &str =
    "../../examples/12_action_with_nats_publisher/docker-compose.yml";

/// Docker compose rejects `-p` names outside `[a-z0-9_-]+`; derive the slug
/// from the *relative* path, since the absolute one may contain uppercase
/// segments or spaces (e.g. `/Users/…/Documents`). The pid keeps concurrent
/// test binaries from sharing a compose project.
fn project_name(file: &str) -> String {
    let slug = file
        .to_ascii_lowercase()
        .chars()
        .map(|c| {
            if c.is_ascii_lowercase() || c.is_ascii_digit() || c == '_' || c == '-' {
                c
            } else {
                '-'
            }
        })
        .collect::<String>();
    format!("argus-test-{}-{}", std::process::id(), slug)
}

pub struct DockerComposeGuard {
    file: String,
    project: String,
}

impl DockerComposeGuard {
    pub fn new(file: &str) -> Self {
        let project = project_name(file);
        // Compose files live under the workspace root's `examples/`; resolve
        // them against this crate's manifest dir (`crates/argus-dispatch`) so
        // the paths work regardless of where the test binary is invoked from.
        let file = std::path::Path::new(env!("CARGO_MANIFEST_DIR"))
            .join(file)
            .to_string_lossy()
            .into_owned();
        let guard = Self { file, project };
        guard.up();
        guard
    }

    fn up(&self) {
        let status = Command::new("docker")
            .args(["compose", "-p", &self.project, "-f", &self.file, "up", "-d", "--wait"])
            .status()
            .expect("Failed to execute docker compose up");
        assert!(status.success(), "Docker compose up failed: services did not become healthy");
    }

    fn down(&self) {
        let status = Command::new("docker")
            .args(["compose", "-p", &self.project, "-f", &self.file, "down"])
            .status()
            .expect("Failed to execute docker compose down");
        assert!(status.success(), "Docker compose down failed");
    }
}

impl Drop for DockerComposeGuard {
    fn drop(&mut self) {
        self.down();
    }
}

#[cfg(test)]
mod tests {
    use super::project_name;

    #[test]
    fn project_name_is_compose_safe() {
        let name = project_name("../../Examples/My Dir.v2\\12_action/broker-compose.yml");
        assert!(name.starts_with("argus-test-"));
        assert!(
            name.chars()
                .all(|c| c.is_ascii_lowercase() || c.is_ascii_digit() || c == '_' || c == '-'),
            "project name must match [a-z0-9_-]+, got: {name}"
        );
    }
}
