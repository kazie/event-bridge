//! The `event-bridge` binary.

use std::cmp::Reverse;
use std::error::Error;
use std::io::{self, ErrorKind, IsTerminal, Read, Write};
use std::net::TcpStream;
use std::process::ExitCode;
use std::time::{Duration, SystemTime};

use clap::{Parser, Subcommand};
use event_bridge::config::Config;
use event_bridge::store::{self, SavedState};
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
    /// Show the states saved in the state file, also while the server is running. Topics may hold room codes.
    States {
        /// Print the state of this topic, instead of a list with each topic's age and size.
        topic: Option<String>,
    },
}

fn main() -> ExitCode {
    let Cli { command, config } = Cli::parse();
    start_log();
    let result = match command {
        None => serve(config),
        Some(Command::Health) => health(&config),
        Some(Command::States { topic }) => states(&config, topic.as_deref()),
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
    let log = tracing_subscriber::fmt().with_env_filter(filter).with_writer(io::stderr);
    if io::stderr().is_terminal() {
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
fn stop_on_signal(stop: CancellationToken) -> io::Result<()> {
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

fn states(config: &Config, topic: Option<&str>) -> Result<(), Box<dyn Error>> {
    let path = config.state_file.as_deref().ok_or("no --state-file (BRIDGE_STATE_FILE)")?;
    let states = store::read(path).map_err(|error| format!("reading {}: {error}", path.display()))?;
    let text = match topic {
        Some(topic) => {
            let state = states.into_iter().find(|state| state.topic == topic);
            without_control_codes(&state.ok_or("no state is saved for this topic")?.data) + "\n"
        }
        None => list(states, SystemTime::now()),
    };
    match io::stdout().write_all(text.as_bytes()) {
        // Into `head`, for example.
        Err(error) if error.kind() == ErrorKind::BrokenPipe => Ok(()),
        result => Ok(result?),
    }
}

/// The same JSON, but nothing in it that a terminal would obey. JSON itself forbids those before the space; the others,
/// from "delete" on, can only be in its strings.
fn without_control_codes(json: &str) -> String {
    let escaped = |letter: char| {
        if letter >= '\u{7f}' && letter.is_control() {
            format!("\\u{:04x}", u32::from(letter))
        } else {
            letter.to_string()
        }
    };
    json.chars().map(escaped).collect()
}

/// One line for each, the newest first.
fn list(mut states: Vec<SavedState>, now: SystemTime) -> String {
    states.sort_by_key(|state| Reverse(state.changed));
    let line = |SavedState { topic, changed, data }: &SavedState| {
        let minutes = now.duration_since(*changed).unwrap_or_default().as_secs() / 60;
        let (hours, minutes, bytes) = (minutes / 60, minutes % 60, data.len());
        // In quotes and escaped: anyone may choose a topic, and could put control codes for the terminal in it.
        format!("{hours:3} h {minutes:2} min  {bytes:8} bytes  {topic:?}\n")
    };
    states.iter().map(line).collect()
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
    fn lists_states_by_age_without_control_codes() {
        let now = SystemTime::now();
        let state = |topic: &str, minutes| SavedState {
            topic: topic.to_owned(),
            changed: now - Duration::from_mins(minutes),
            data: "[1]".to_owned(),
        };
        let expected = "  0 h  5 min         3 bytes  \"\\u{1b}[31mred\"\n 26 h  1 min         3 bytes  \"game/A\"\n";
        assert_eq!(list(vec![state("game/A", 26 * 60 + 1), state("\u{1b}[31mred", 5)], now), expected);
    }

    #[test]
    fn prints_the_same_json_without_control_codes() {
        let json = "{\n  \"a\": \"é \u{9b}2J \u{7f} 🎉\"\n}";
        assert_eq!(without_control_codes(json), "{\n  \"a\": \"é \\u009b2J \\u007f 🎉\"\n}");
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
