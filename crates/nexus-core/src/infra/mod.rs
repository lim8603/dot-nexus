//! Infrastructure adapters (`ADR-001`): concrete SQLite `HubStore`, filesystem, TLS, and mDNS.

pub mod fs;
pub mod mdns;
pub mod store;
pub mod tls;
