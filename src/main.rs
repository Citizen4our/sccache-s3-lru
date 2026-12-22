//! Entry point for the `sccache-s3-lru` binary.

#![deny(missing_docs)]

use std::process::ExitCode;

use clap::Parser;
use sccache_s3_lru::app;
use sccache_s3_lru::config::{Config, ValidatedConfig};
use tokio::signal;
use tokio::signal::unix::{SignalKind, signal as unix_signal};
use tracing as log;
use tracing_subscriber::{EnvFilter, fmt};

#[tokio::main]
async fn main() -> ExitCode {
    fmt()
        .with_env_filter(
            EnvFilter::try_from_default_env().unwrap_or_else(|_| EnvFilter::new("info")),
        )
        .init();

    let config = match ValidatedConfig::try_from(Config::parse()) {
        Ok(config) => config,
        Err(e) => {
            log::error!("Invalid configuration: {e}");
            return ExitCode::from(2);
        }
    };

    let shutdown = async {
        let mut term = unix_signal(SignalKind::terminate()).expect("install `SIGTERM` handler");
        tokio::select! {
            _ = signal::ctrl_c() => {}
            _ = term.recv() => {}
        }
    };
    match app::run(config, shutdown).await {
        Ok(()) => ExitCode::SUCCESS,
        Err(e) => {
            log::error!("Fatal: {e}");
            ExitCode::FAILURE
        }
    }
}
