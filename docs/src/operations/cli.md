# Command-Line Interface (CLI)

Argus is primarily a long-running service, but it also provides a command-line interface for common operations, such as running the main service, testing monitors, and managing the database.

## Main Commands

You can see the available commands by running `cargo run -- --help`.

```
Usage: argus <COMMAND>

Commands:
  run          Runs the main monitoring supervisor
  dry-run      Performs a dry run of a single monitor over a specified block range
  healthcheck  Probes a running instance and exits non-zero unless it answers 2xx
  help         Print this message or the help of the given subcommand(s)
```

### `run`

This is the main command to start the Argus monitoring service.

```bash
cargo run --release -- run
```

This command will:
1.  Load the configuration from the `configs/` directory.
2.  Connect to the database and apply any pending migrations.
3.  Connect to the configured RPC endpoints.
4.  Start polling for new blocks and processing them against your monitors.

**Options:**

-   `--config-dir <PATH>`: Specifies a custom directory to load configuration files from.

    ```bash
    cargo run --release -- run --config-dir /path/to/my/configs
    ```

### `dry-run`

The `dry-run` command is an essential tool for testing and validating your monitor configurations and Rhai filter scripts against historical blockchain data. It allows you to simulate the monitoring process over a specified range of blocks without affecting the live service or making persistent database changes.

**How it Works:**

1.  **One-Shot Execution**: The command initializes all necessary application services (data source, block processor, filtering engine, etc.) in a temporary, one-shot mode.
2.  **In-Memory Database**: It uses a temporary, in-memory SQLite database for state management, ensuring that no persistent changes are made to your actual database.
3.  **Block Processing**: It fetches and processes blocks in batches (defaulting to 50 blocks per batch) within the specified `--from` and `--to` range.
4.  **Script Evaluation**: For each transaction and log in the processed blocks, it evaluates your monitor's `filter_script`.
5.  **Real Notifications (Test Mode)**: Any matches found will trigger *real* notifications to your configured actions. During development, it's highly recommended to configure your actions to point to test endpoints (e.g., [Webhook.site](https://webhook.site/)) to avoid sending unwanted alerts.
6.  **Summary Report**: After processing the entire block range, the command prints a human-readable summary report of all detected matches to standard output. This provides a clear overview of the results, including total blocks processed, total matches, and breakdowns by monitor and action.

**Usage:**

```bash
cargo run --release -- dry-run --from <START_BLOCK> --to <END_BLOCK> [--config-dir <PATH>]
```

**Arguments:**

*   `--from <BLOCK>`: The starting block number for the dry run (inclusive).
*   `--to <BLOCK>`: The ending block number for the dry run (inclusive).

**Options:**

*   `--config-dir <PATH>`: (Optional) Specifies a custom directory to load configuration files from. Defaults to `configs/`.

**Example:**

To test your monitors against blocks 15,000,000 to 15,000,100 on the network defined in your [`app.yaml`](../user_guide/app_yaml.md):

```bash
cargo run --release -- dry-run --from 15000000 --to 15000100
```

This will produce a report similar to the following:
```
Dry Run Report
==============

Summary
-------
- Blocks Processed: 15000000 to 15000100 (101 blocks)
- Total Matches Found: 27

Matches by Monitor
------------------
- "Large USDC Transfers": 15
- "Admin Function Calls": 12

Notifications Dispatched
------------------------
- "slack-critical": 15
- "stdout-verbose": 12
```

For a practical example of using `dry-run` to test a monitor, refer to the [Basic ETH Transfer Monitor example](https://github.com/isSerge/argus-rs/tree/main/examples/1_basic_eth_transfer#how-to-run-dry-run-mode).

### `healthcheck`

The liveness probe used by the image's Docker `HEALTHCHECK`: it issues a single `GET` request and reports the verdict in its exit code.

```bash
cargo run --release -- healthcheck
```

By default it probes `http://127.0.0.1:8080/health`. Set `ARGUS_HEALTHCHECK_PORT` to target a server on a different port:

```bash
ARGUS_HEALTHCHECK_PORT=9090 cargo run --release -- healthcheck
```

A URL argument overrides the target entirely (must be absolute):

```bash
cargo run --release -- healthcheck http://127.0.0.1:9090/health
```

The HTTP client times out after 4 seconds and follows neither redirects nor proxies. Exit codes:

*   `0`: healthy — endpoint answered 2xx.
*   `1`: endpoint answered non-2xx (e.g. `503`).
*   `2`: no answer / transport failure; also clap usage errors and invalid or relative URL arguments.
*   `3`: non-empty invalid `ARGUS_HEALTHCHECK_PORT`, rejected before any request is sent; an empty value is treated as unset and defaults to 8080.

## Database Migrations

Database migrations are handled by `sqlx-cli`. This is not a direct subcommand of `argus` but is a critical part of the operational workflow.

Before running the application for the first time, or after any update that includes database changes, you must run the migrations:

```bash
sqlx migrate run
```
