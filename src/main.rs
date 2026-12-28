use argus::{
    cmd::{DryRunArgs, dry_run, healthcheck},
    context::{AppContextBuilder, AppMetrics},
    supervisor::Supervisor,
};
use argus_core::config::InitialStartBlock;
use argus_store::SqliteStateRepository;
use clap::{Parser, Subcommand};
use tracing_subscriber::{EnvFilter, FmtSubscriber, fmt::format::FmtSpan};

#[derive(Parser)]
#[command(author, version, about, long_about = None)]
struct Cli {
    #[command(subcommand)]
    command: Commands,
}

#[derive(Subcommand)]
enum Commands {
    /// Runs the main monitoring supervisor.
    Run {
        #[arg(short, long)]
        config_dir: Option<String>,
        #[arg(long, value_parser = parse_start_block_arg)]
        from: Option<InitialStartBlock>,
    },
    /// Performs a dry run of a single monitor over a specified block range.
    DryRun(DryRunArgs),
    /// Probes a running instance and exits non-zero unless it answers 2xx.
    Healthcheck {
        #[arg(default_value = "http://127.0.0.1:8080/health")]
        url: String,
    },
}

/// Parses the start block argument, which can be either "latest", positive or
/// negative integer.
fn parse_start_block_arg(s: &str) -> Result<InitialStartBlock, String> {
    if s.eq_ignore_ascii_case("latest") {
        Ok(InitialStartBlock::Latest)
    } else {
        match s.parse::<i64>() {
            Ok(n) if n >= 0 => Ok(InitialStartBlock::Absolute(n as u64)),
            Ok(n) if n < 0 => Ok(InitialStartBlock::Offset(n)),
            _ => Err(format!("Invalid start block: must be an integer or 'latest', got '{}'", s)),
        }
    }
}

#[tokio::main]
#[tracing::instrument(level = "info")]
async fn main() -> Result<(), Box<dyn std::error::Error>> {
    // Initialize tracing subscriber.
    // Set ARGUS_LOG_SPANS=1 to emit span-close events (useful for profiling /
    // dry-run timing). Disabled by default to keep production log volume low.
    let span_events = match std::env::var("ARGUS_LOG_SPANS").as_deref() {
        Ok("1") => FmtSpan::CLOSE,
        _ => FmtSpan::NONE,
    };
    let subscriber = FmtSubscriber::builder()
        .with_env_filter(EnvFilter::from_default_env())
        .with_span_events(span_events)
        .finish();
    tracing::subscriber::set_global_default(subscriber).expect("setting default subscriber failed");

    let cli = Cli::parse();

    match cli.command {
        Commands::Run { config_dir, from } => run_supervisor(config_dir, from).await?,
        Commands::DryRun(args) => dry_run::execute(args).await?,
        Commands::Healthcheck { url } => {
            if let Err(err) = healthcheck::execute(url).await {
                eprintln!("{err}");
                std::process::exit(err.exit_code());
            }
        }
    }

    Ok(())
}

async fn run_supervisor(
    config_dir: Option<String>,
    from_block_override: Option<InitialStartBlock>,
) -> Result<(), Box<dyn std::error::Error>> {
    let context = AppContextBuilder::new(config_dir, from_block_override).build().await?;
    let app_metrics = AppMetrics::default();

    let supervisor = Supervisor::<SqliteStateRepository>::builder()
        .context(context)
        .app_metrics(app_metrics)
        .build();

    tracing::info!("Supervisor initialized, starting monitoring...");

    let _ = supervisor.run().await;

    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn healthcheck_defaults_to_the_image_probe_url() {
        let Cli { command: Commands::Healthcheck { url } } =
            Cli::parse_from(["argus", "healthcheck"])
        else {
            panic!("expected the healthcheck subcommand");
        };
        assert_eq!(url, "http://127.0.0.1:8080/health");
    }
}
