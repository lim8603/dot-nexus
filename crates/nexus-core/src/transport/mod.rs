//! Transport boundary (`http`, `ws`, `server`) — strictly delegates to `service` without SQL or invariants.

pub mod http;
pub mod server;
pub mod ws;
