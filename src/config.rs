//! The settings, from the command line or `BRIDGE_*` environment variables.

use std::num::NonZeroUsize;
use std::path::PathBuf;
use std::time::Duration;

use clap::Args;

#[derive(Debug, Clone, Args)]
pub struct Config {
    /// The address to listen on.
    #[arg(long, env = "BRIDGE_HOST", default_value_t = Self::default().host)]
    pub host: String,
    /// The port to listen on.
    #[arg(long, env = "BRIDGE_PORT", default_value_t = Self::default().port)]
    pub port: u16,
    /// The largest message accepted from a client, over the WebSocket or HTTP.
    #[arg(long, env = "BRIDGE_MAX_MESSAGE_BYTES", default_value_t = Self::default().max_message_bytes)]
    pub max_message_bytes: NonZeroUsize,
    /// Where to save the topics' latest states, so that they outlive a restart. Without it they are only in memory.
    #[arg(long, env = "BRIDGE_STATE_FILE")]
    pub state_file: Option<PathBuf>,
    /// The git revision this was built from, shown by `/health`. The image sets it.
    #[arg(long, env = "BRIDGE_COMMIT", default_value_t = Self::default().commit, hide = true)]
    pub commit: String,
    /// How often each client is pinged. Not a setting: tests shorten it.
    #[arg(skip = Self::default().ping_period)]
    pub ping_period: Duration,
    /// How long a client may take to answer a ping, or to accept a message, before it is dropped. Generous, because a
    /// ping waits behind whatever a slow client hasn't received yet. Not a setting: tests shorten it.
    #[arg(skip = Self::default().response_timeout)]
    pub response_timeout: Duration,
    /// How long a member who has promised regular `ping`s may go without one, before it is dropped. Browsers run the timers
    /// of a hidden page as rarely as once a minute. Not a setting: tests shorten it.
    #[arg(skip = Self::default().page_timeout)]
    pub page_timeout: Duration,
    /// How long someone whose connection ended stays a member of their rooms: enough to reload a page. Not a setting:
    /// tests shorten it.
    #[arg(skip = Self::default().rejoin_time)]
    pub rejoin_time: Duration,
}

impl Default for Config {
    fn default() -> Self {
        Self {
            host: "0.0.0.0".to_owned(),
            port: 8080,
            max_message_bytes: NonZeroUsize::new(1024 * 1024).expect("a mebibyte isn't zero"),
            state_file: None,
            commit: "unknown".to_owned(),
            ping_period: Duration::from_secs(15),
            response_timeout: Duration::from_mins(1),
            page_timeout: Duration::from_mins(2),
            rejoin_time: Duration::from_secs(5),
        }
    }
}
