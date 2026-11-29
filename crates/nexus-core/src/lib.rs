//! `nexus-core`: Central Hub Server following the Pragmatic Hexagonal Modular Monolith (`ADR-001`).
//!
//! # Module Dependency Boundaries (`REQ-006 R5`)
//! - `transport` (`http`, `ws`) -> `service`, `domain`, `state` (no SQL or domain invariants)
//! - `service` -> `domain`, `ports`, `infra::store::HubStore` (use-case orchestration)
//! - `infra` -> `domain`, `ports` (SQLite UoW store, filesystem, TLS, mDNS)
//! - `domain` -> pure types, parsers, guards, and state invariants (no I/O, no `axum`, no DB)

pub mod domain;
pub mod infra;
pub mod ports;
pub mod service;
pub mod state;
pub mod transport;

pub use domain::model::HubConfig;
pub use infra::store::HubStore;
pub use ports::{Clock, EventPublisher};
pub use state::AppState;
pub use transport::http::build_router;
pub use transport::server::BoundHubServer;
