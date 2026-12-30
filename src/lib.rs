//! A small WebSocket pub/sub bridge: clients subscribe to topics, and whatever is published to a topic reaches all of
//! its subscribers, numbered and in one order. The README describes the protocol.

use std::sync::Arc;
use std::sync::atomic::AtomicBool;

use tokio_util::sync::CancellationToken;
use tokio_util::task::TaskTracker;

use crate::broker::Broker;
use crate::clock::Clock;
use crate::config::Config;

mod broker;
mod clock;
pub mod config;
mod connection;
pub mod http;
mod protocol;
mod states;
pub mod store;

/// What every request and connection shares.
#[derive(Clone)]
pub struct App {
    config: Arc<Config>,
    broker: Arc<Broker>,
    /// The open WebSockets: counted for `/health`, and waited for at shutdown.
    connections: TaskTracker,
    clock: Clock,
    /// Whether the states are being saved, for `/health`.
    saving: Arc<AtomicBool>,
    /// Cancelled when the server should stop.
    pub stop: CancellationToken,
}

impl App {
    pub fn new(config: Config) -> Self {
        Self {
            config: Arc::new(config),
            broker: Arc::default(),
            connections: TaskTracker::new(),
            clock: Clock::start(),
            saving: Arc::default(),
            stop: CancellationToken::new(),
        }
    }
}
