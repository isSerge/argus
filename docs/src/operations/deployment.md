# Deployment

This guide covers deploying Argus using Docker, which is the recommended method for production and development environments.

## Docker Deployment

The provided `Dockerfile` and `docker-compose.yml` are designed to make deployment straightforward and portable.

### Building the Docker Image

The repository includes a multi-stage `Dockerfile` that uses `cargo-chef` to optimize build times by caching dependencies.

To build the image manually, run the following command from the project root:
```bash
docker build -t argus-rs .
```
The GitHub repository is also configured with a [GitHub Action](../.github/workflows/docker-publish.yml) to automatically build and publish a multi-platform (`linux/amd64`, `linux/arm64`) image to the GitHub Container Registry (GHCR) on every push to the `main` branch.

The runtime image is distroless (no shell or package manager), runs as the `nonroot` user (uid 65532), and stores SQLite state under `/app/data`.

### Running with Docker Compose (Recommended)

The `docker-compose.yml` file is the easiest way to run the application.

#### Setup

1.  **Create a `.env` file**: Copy the `.env.example` to `.env` and fill in your action secrets (API tokens, webhook URLs, etc.).
    ```bash
    cp .env.example .env
    ```
2.  **Configure `monitors.yaml`, `actions.yaml`, and `app.yaml`**: Edit the files in the `configs/` or other specified directory to define your monitors and actions.

#### Data persistence

Compose stores the SQLite database (`database_url: "sqlite:data/monitor.db"` in `configs/app.yaml`) in the explicitly named `argus_data` volume mounted at `/app/data`. Docker creates the volume automatically — no host-side setup. The explicit `name: argus_data` in `docker-compose.yml` keeps storage stable across Compose project or checkout-directory renames.

`docker compose down` preserves the volume; `docker compose down -v` deletes it, including the SQLite database with processed blocks, outbox, and API-managed state.

Custom `database_url` values must resolve below `/app/data` (e.g. `sqlite:data/monitor.db`): `/app` itself is not writable by the container user.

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
  -v argus_data:/app/data \
  ghcr.io/isserge/argus-rs:latest run --config-dir /app/configs
```

**Explanation of flags:**
- `--rm`: Automatically remove the container when it exits.
- `-d`: Run in detached mode (in the background).
- `--name argus_app`: Assign a name to the container.
- `--env-file .env`: Load environment variables from the `.env` file.
- `-v "$(pwd)/...:/app/..."`: Mount local directories for configuration. The `:ro` flag makes the `configs` and `abis` directories read-only inside the container.
- `-v argus_data:/app/data`: Persist the SQLite database in the named `argus_data` volume; Docker creates it automatically (see [Data persistence](#data-persistence)).
- `ghcr.io/isserge/argus-rs:latest`: The Docker image to use.
- `run --config-dir /app/configs`: The command to execute inside the container.

### Health Checks

The image defines a Docker `HEALTHCHECK` in exec form — `argus healthcheck` — which Compose and `docker run` inherit without any override. Docker runs it every 30 seconds with a 5-second timeout and 5-minute start period; 3 consecutive failures mark the container `unhealthy`. See [`argus healthcheck`](cli.md#healthcheck) for the target, overrides, client timeout, and exit codes. If `listen_address` uses a non-default port, set `ARGUS_HEALTHCHECK_PORT` to match it.

The probe requires the built-in HTTP API server to be running — it starts only when an API key is configured (`api_key` in `app.yaml` or the `ARGUS_API_KEY` environment variable).

`/health` is a liveness signal: because it also probes SQLite, a DB outage marks the container unhealthy — under restart-on-unhealthy supervision Argus would re-run migrations on restart — so when operating under an orchestrator, prefer `/ready`-gated, liveness-tolerant supervision over restarting on failed `/health` probes. Rollout note: external pollers of the `GET /health` endpoint (uptime checkers, load-balancer checks) receive `503` when the database is down or the ingestor is stale, where they previously always received `200`.

For orchestrators that run their own probes, `GET /ready` is the recommended readiness endpoint: it returns `503` until Argus has processed its first block, and reverts to `503` if the ingestor stops making progress. Progress is measured send-side — when the ingestor forwards a block to the processing pipeline — slightly ahead of durable DB commit. Stalls caused by upstream (a frozen RPC head or quiet chain) surface on `/ready` rather than `/health`, since restarting cannot heal them. Persistent RPC errors prevent poll cycles from completing at all, so `/health` also trips after `server.health_staleness_threshold_secs`.
