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
2.  **Create a `data` directory**: This directory will be mounted into the container to persist the SQLite database.
    ```bash
    mkdir -p data
    ```
3.  **Configure `monitors.yaml`, `actions.yaml`, and `app.yaml`**: Edit the files in the `configs/` or other specified directory to define your monitors and actions.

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
- `-v "$(pwd)/...:/app/..."`: Mount local directories for configuration and data persistence. The `:ro` flag makes the `configs` and `abis` directories read-only inside the container.
- `ghcr.io/isserge/argus-rs:latest`: The Docker image to use.
- `run --config-dir /app/configs`: The command to execute inside the container.

### Health Checks

The image defines a Docker `HEALTHCHECK` that runs every 30 seconds and requests `GET /health` (see the [Health Check endpoint](rest_api.md#health-check)). The probe targets port `8080` by default; if `listen_address` uses a non-default port, override it with the `ARGUS_HEALTHCHECK_PORT` environment variable. A container is reported `unhealthy` if the endpoint fails to answer or returns `503`. Note that the built-in HTTP API server must be enabled for this probe to succeed — set `api_key` in `app.yaml` (or the `ARGUS_API_KEY` environment variable) and leave `listen_address` on its default port `8080`. Note also that a cached pre-PR `:latest` image does not include `curl`, so pull or rebuild the image when using the compose `healthcheck`. Because `/health` also probes SQLite, a DB outage marks the container unhealthy — and under restart-on-unhealthy supervision Argus would re-run migrations on restart — so when operating under an orchestrator, prefer `/ready`-gated, liveness-tolerant supervision over restarting on failed `/health` probes. Rollout note: external pollers of the pre-existing `GET /health` (uptime checkers, load-balancer checks) now receive `503` when the database is down or the ingestor is stale, where they previously always received `200`.

For orchestrators that run their own probes, `GET /ready` is the recommended readiness endpoint: it returns `503` until Argus has processed its first block, and reverts to `503` if the ingestor stops making progress. Note that progress is measured send-side — when the ingestor forwards a block to the processing pipeline — slightly ahead of durable DB commit. Progress stalls caused by upstream (a frozen RPC head or quiet chain) surface on `/ready` rather than `/health`, since restarting cannot heal them. Only these stalls stay on `/ready` alone: persistent RPC errors prevent poll cycles from completing at all, so `/health` also trips after `server.health_staleness_threshold_secs`.
