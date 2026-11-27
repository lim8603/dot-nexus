//! Transport boundary (`http`, `ws`) — strictly delegates to `service` without SQL or invariants.

pub mod http;
pub mod ws;
