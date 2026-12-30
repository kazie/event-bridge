//! Tests of the running bridge. `contract` is what clients rely on, `limits` is when it hangs up on them,
//! and `saving` is what outlives a restart.

mod client;
mod contract;
mod limits;
mod saving;
