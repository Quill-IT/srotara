use std::path::PathBuf;
use std::process::ExitCode;

use clap::Parser;
use serde::Serialize;
use srotara_server::config::ServerConfig;

#[derive(Debug, Parser)]
#[command(name = "srotara-server", disable_version_flag = true)]
struct Arguments {
    /// YAML configuration file.
    #[arg(long, value_name = "PATH", required_unless_present = "version")]
    config: Option<PathBuf>,
    /// Print complete build/version diagnostics.
    #[arg(long)]
    version: bool,
}

#[derive(Serialize)]
struct StartupFailure<'a> {
    event: &'static str,
    error: &'a str,
}

#[tokio::main]
async fn main() -> ExitCode {
    let arguments = Arguments::parse();
    if arguments.version {
        println!(
            "srotara-server {} commit={} target={} profile={} api={} storage_format={} license=SSPL-1.0",
            env!("CARGO_PKG_VERSION"),
            env!("SROTARA_BUILD_COMMIT"),
            env!("SROTARA_BUILD_TARGET"),
            env!("SROTARA_BUILD_PROFILE"),
            srotara_api::API_VERSION,
            srotara_api::STORAGE_FORMAT_VERSION,
        );
        return ExitCode::SUCCESS;
    }

    let Some(config_path) = arguments.config else {
        emit_startup_failure("configuration path is required");
        return ExitCode::from(2);
    };
    let config = match ServerConfig::load(&config_path) {
        Ok(config) => config,
        Err(error) => {
            emit_startup_failure(&error.to_string());
            return ExitCode::from(2);
        }
    };

    if let Err(error) =
        srotara_observability::init(&config.source.log.filter, config.source.log.json)
    {
        emit_startup_failure(&error.to_string());
        return ExitCode::from(2);
    }

    if let Err(error) = srotara_server::serve(config).await {
        tracing::error!(event = "server_startup_failed", %error, "server failed");
        return ExitCode::from(1);
    }

    ExitCode::SUCCESS
}

fn emit_startup_failure(error: &str) {
    let failure = StartupFailure {
        event: "server_startup_failed",
        error,
    };
    match serde_json::to_string(&failure) {
        Ok(json) => eprintln!("{json}"),
        Err(_) => eprintln!("server_startup_failed"),
    }
}
