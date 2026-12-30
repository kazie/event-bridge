//! The time the bridge tells its clients, for them to have one clock in common.

use std::time::{Duration, Instant, SystemTime, UNIX_EPOCH};

/// The time it was started plus what has passed since, so it never jumps, even when the system's clock is set.
#[derive(Debug, Clone, Copy)]
pub struct Clock {
    started: Duration,
    since: Instant,
}

impl Clock {
    pub fn start() -> Self {
        Self { started: SystemTime::now().duration_since(UNIX_EPOCH).unwrap_or_default(), since: Instant::now() }
    }

    /// In milliseconds since 1970.
    pub fn now(&self) -> u64 {
        (self.started + self.since.elapsed()).as_millis().try_into().unwrap_or(u64::MAX)
    }
}
