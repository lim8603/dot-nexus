//! Transport boundary (`http`, `ws`, `ui`, `server`) — strictly delegates to `service` without SQL or invariants.

pub mod http;
pub mod server;
pub mod ui;
pub mod ws;
