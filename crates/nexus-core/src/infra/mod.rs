//! Infrastructure adapters (`ADR-001`): concrete SQLite `HubStore`, filesystem, TLS, and mDNS.

pub mod fs;
pub mod mdns;
pub(crate) mod orchestration;
pub mod store;
pub mod tls;
