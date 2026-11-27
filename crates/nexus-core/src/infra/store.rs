//! Concrete SQLite Unit-of-Work store (`HubStore`) scaffold (`ADR-001`, `REQ-006 R5`).
//!
//! Full 20-table SQLite WAL + single-writer `BEGIN IMMEDIATE` serialization will be implemented
//! in `TASK-002`.

use std::path::PathBuf;

/// Backing mode for `HubStore`.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum StoreBackend {
    /// Ephemeral in-memory SQLite (`:memory:`) used for integration tests.
    InMemory,
    /// Persistent on-disk SQLite WAL database under `.nexus/nexus.db`.
    File(PathBuf),
}

/// Concrete Unit-of-Work persistence boundary directly injected into `service` modules.
#[derive(Debug, Clone)]
pub struct HubStore {
    backend: StoreBackend,
}

impl HubStore {
    /// Creates a `HubStore` configured for an in-memory SQLite database.
    #[must_use]
    pub const fn in_memory() -> Self {
        Self {
            backend: StoreBackend::InMemory,
        }
    }

    /// Creates a `HubStore` targeting an on-disk SQLite database path.
    #[must_use]
    pub fn open_file(db_path: impl Into<PathBuf>) -> Self {
        Self {
            backend: StoreBackend::File(db_path.into()),
        }
    }

    /// Returns the configured storage backend descriptor.
    #[must_use]
    pub const fn backend(&self) -> &StoreBackend {
        &self.backend
    }
}
