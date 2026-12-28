# Deployment

This guide covers deploying Argus using Docker, which is the recommended method for production and development environments.

## Docker Deployment

The provided `Dockerfile` and `docker compose.yml` are designed to make deployment straightforward and portable.

### Building the Docker Image

The repository includes a multi-stage `Dockerfile` that uses `cargo-chef` to optimize build times by caching dependencies.

To build the image manually, run the following command from the project root:
```bash
docker build -t argus-rs .
```
The GitHub repository is also configured with a [GitHub Action](../.github/workflows/docker-publish.yml) to automatically build and publish a multi-platform (`linux/amd64`, `linux/arm64`) image to the GitHub Container Registry (GHCR) on every push to the `main` branch.

### Running with Docker Compose (Recommended)

The `docker compose.yml` file is the easiest way to run the application.

#### Setup

1.  **Create a `.env` file**: Copy the `.env.example` to `.env` and fill in your action secrets (API tokens, webhook URLs, etc.).
    ```bash
    cp .env.example .env
    ```
2.  **Configure `monitors.yaml`, `actions.yaml`, and `app.yaml`**: Edit the files in the `configs/` or other specified directory to define your monitors and actions.

#### Storage

The image (uid `65532`) stores its SQLite database at `/app/data`; Compose persists it in the named volume `argus_data`, which needs no host-side preparation. The commented `./data` bind-mount alternative in `docker-compose.yml` requires the directory to be writable by uid `65532`:

```bash
mkdir -p data && sudo chown 65532 data
```

#### Commands

-   **Start the service:**
    ```bash
    docker compose up -d
    ```
-   **View logs:**
    ```bash
    docker compose logs -f
    ```
-   **Stop the service:**
    ```bash
    docker compose down
    ```

### Running with `docker run` (Manual)

If you prefer not to use Docker Compose, you can run the application using a `docker run` command. This is more verbose but offers the same functionality.

```bash
docker run --rm -d \
  --name argus_app \
  --env-file .env \
  -v "$(pwd)/configs:/app/configs:ro" \
  -v "$(pwd)/abis:/app/abis:ro" \
  -v "$(pwd)/data:/app/data" \
  ghcr.io/isserge/argus-rs:latest run --config-dir /app/configs
```

**Explanation of flags:**
- `--rm`: Automatically remove the container when it exits.
- `-d`: Run in detached mode (in the background).
- `--name argus_app`: Assign a name to the container.
- `--env-file .env`: Load environment variables from the `.env` file.
- `-v "$(pwd)/...:/app/..."`: Mount local directories for configuration and data persistence. The `:ro` flag makes the `configs` and `abis` directories read-only inside the container. For the `data/` bind mount, see [Storage](#storage) for the required host-side preparation.
- `ghcr.io/isserge/argus-rs:latest`: The Docker image to use.
- `run --config-dir /app/configs`: The command to execute inside the container.

The image is distroless — no shell or package manager — and runs as uid `65532` with `/app/data` as its only writable path.

### Health Checks

The image defines a Docker `HEALTHCHECK` (`--interval=30s --timeout=5s --start-period=5m --retries=3`) that runs `argus healthcheck`: one `GET`, by default against `http://127.0.0.1:8080/health` (see the [Health Check endpoint](rest_api.md#health-check)). It exits `1` with the status on stderr when `/health` answers non-2xx, and `2` with the transport error when it does not answer at all; after 3 consecutive failures the container is reported `unhealthy`. The HTTP API server must be enabled for the probe to succeed: set `api_key` in `app.yaml` (or the `ARGUS_API_KEY` environment variable).

If `listen_address` uses a non-default port, set `ARGUS_HEALTHCHECK_PORT` and the image's probe follows: the exec-form `HEALTHCHECK` cannot expand variables itself, but the container environment reaches `argus healthcheck`, whose default URL (`http://127.0.0.1:<port>/health`) is built from it. To probe a different target — `/ready` for a readiness gate, another host — pass the URL as the argument (`argus healthcheck http://127.0.0.1:8080/ready`); in Compose that means `healthcheck.test: ["CMD", "/usr/local/bin/argus", "healthcheck", "<url>"]`. The image has no shell, so the same command is also how you check a container by hand: `docker exec argus_app /usr/local/bin/argus healthcheck`.

The image probes `/health`, not `/ready`, because Docker's `HEALTHCHECK` is what restart-on-unhealthy supervision (Swarm, autoheal) acts on, so it has to be a liveness signal: `/health` follows the poll loop and tolerates startup for `health_staleness_threshold_secs`, while `/ready` answers `503` until the first block is processed and again whenever the chain is idle — states a restart cannot heal, which would turn a slow or quiet chain into a restart loop. Use `/ready` for orchestrator readiness gates instead: `argus healthcheck http://127.0.0.1:8080/ready` (or an `httpGet` probe on that path).

For orchestrators that run their own probes, `GET /ready` is the recommended readiness endpoint: it returns `503` until Argus has processed its first block, and reverts to `503` if the ingestor stops making progress. Note that progress is measured send-side — when the ingestor forwards a block to the processing pipeline — slightly ahead of durable DB commit. Progress stalls caused by upstream (a frozen RPC head or quiet chain) surface on `/ready` rather than `/health`, since restarting cannot heal them. Only these stalls stay on `/ready` alone: persistent RPC errors prevent poll cycles from completing at all, so `/health` also trips after `server.health_staleness_threshold_secs`.
