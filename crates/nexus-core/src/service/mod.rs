//! Use-case orchestration services (`ADR-001`).
//!
//! Services depend only on `domain`, `ports` (`Clock`, `EventPublisher`), and concrete
//! `infra::store::HubStore`.

pub mod ambient;
pub mod auth;
pub mod dispatch;
pub mod eval;
pub mod handoff;
pub mod lock;
pub(crate) mod mission;
pub(crate) mod mission_completion;
pub mod orchestrator;
pub mod room;
pub mod worker;
