//! The `event-bridge` binary.

use std::error::Error;
use std::io::{IsTerminal, Read, Write};
use std::net::TcpStream;
use std::process::ExitCode;
use std::time::Duration;

use clap::{Parser, Subcommand};
use event_bridge::config::Config;
use event_bridge::{App, http};
use tokio::net::TcpListener;
use tokio::signal::unix::{SignalKind, signal};
use tokio_util::sync::CancellationToken;
use tracing_subscriber::EnvFilter;

/// How long `health` waits for the server.
const HEALTH_TIMEOUT: Duration = Duration::from_secs(5);

/// A small WebSocket pub/sub bridge. Without a command it runs the server.
#[derive(Parser)]
#[command(version)]
struct Cli {
    #[command(subcommand)]
    command: Option<Command>,
    #[command(flatten)]
    config: Config,
}

#[derive(Subcommand)]
enum Command {
    /// Ask the server running here whether it is well: the container's health check.
    Health,
}

fn main() -> ExitCode {
    let Cli { command, config } = Cli::parse();
    start_log();
    let result = match command {
        None => serve(config),
        Some(Command::Health) => health(&config),
    };
    match result {
        Ok(()) => ExitCode::SUCCESS,
        Err(error) => {
            tracing::error!("{error}");
            ExitCode::FAILURE
        }
    }
}

/// Lines to read on a terminal, JSON for a log collector otherwise. `RUST_LOG` picks what is logged.
fn start_log() {
    let filter = EnvFilter::try_from_default_env().unwrap_or_else(|_| "info".into());
    let log = tracing_subscriber::fmt().with_env_filter(filter).with_writer(std::io::stderr);
    if std::io::stderr().is_terminal() {
        log.init();
    } else {
        log.json().flatten_event(true).init();
    }
}

#[tokio::main]
async fn serve(config: Config) -> Result<(), Box<dyn Error>> {
    let Config { host, port, .. } = &config;
    let listener = TcpListener::bind((host.as_str(), *port))
        .await
        .map_err(|error| format!("listening on {host}, port {port}: {error}"))?;
    let address = listener.local_addr()?;
    tracing::info!(%address, commit = config.commit, "listening");

    let app = App::new(config);
    stop_on_signal(app.stop.clone())?;
    http::serve(listener, app).await?;
    tracing::info!("stopped");
    Ok(())
}

/// In a container the server is PID 1, for which SIGTERM does nothing unless it is handled.
fn stop_on_signal(stop: CancellationToken) -> std::io::Result<()> {
    let mut terminate = signal(SignalKind::terminate())?;
    let mut interrupt = signal(SignalKind::interrupt())?;
    tokio::spawn(async move {
        tokio::select! {
            _ = terminate.recv() => {}
            _ = interrupt.recv() => {}
        }
        tracing::info!("shutting down");
        stop.cancel();
    });
    Ok(())
}

fn health(config: &Config) -> Result<(), Box<dyn Error>> {
    // The server's own address will do even when it is 0.0.0.0: connecting to that reaches this machine.
    let mut stream = TcpStream::connect((config.host.as_str(), config.port))?;
    stream.set_read_timeout(Some(HEALTH_TIMEOUT))?;
    stream.write_all(b"GET /health HTTP/1.0\r\n\r\n")?;
    let mut answer = String::new();
    stream.read_to_string(&mut answer)?;
    if answer.split(' ').nth(1) == Some("200") { Ok(()) } else { Err(format!("unhealthy: {answer}").into()) }
}

#[cfg(test)]
mod tests {
    use clap::CommandFactory;

    use super::*;

    fn parse(args: &[&str]) -> Result<Cli, clap::Error> {
        Cli::try_parse_from([&["event-bridge"], args].concat())
    }

    #[test]
    fn arguments_are_consistent() {
        Cli::command().debug_assert();
    }

    #[test]
    fn reads_its_settings() {
        let args = ["--host", "127.0.0.1", "--port", "7661", "--max-message-bytes", "2048"];
        let config = parse(&args).unwrap().config;
        assert_eq!((config.host.as_str(), config.port, config.max_message_bytes.get()), ("127.0.0.1", 7661, 2048));
    }

    #[test]
    fn refuses_bad_arguments() {
        let bad: [&[&str]; 6] = [
            &["--port", "http"],
            &["--port", "65536"],
            &["--max-message-bytes", "0"],
            &["--max-message-bytes", "1MB"],
            &["-port=7777"],
            &["start"],
        ];
        for args in bad {
            assert!(parse(args).is_err(), "{args:?}");
        }
    }
}
