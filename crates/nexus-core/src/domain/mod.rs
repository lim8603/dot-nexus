//! Pure domain layer: models, invariants, parsers, blind guard, and state machine rules.
//!
//! This module MUST remain free of `axum`, SQLite, filesystem, and network I/O dependencies.

pub mod auth;
pub mod blind_guard;
pub mod media;
pub mod mention;
pub mod model;
pub mod state_machine;
