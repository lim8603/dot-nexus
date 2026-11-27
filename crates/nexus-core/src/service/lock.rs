//! Shared resource lock & FIFO waiter coordinator service (`ADR-004`, `TASK-006`).

use std::sync::Arc;

use crate::infra::store::HubStore;
use crate::ports::{Clock, EventPublisher};

/// Service coordinating exclusive resource locks, Fencing Tokens (`lease_id`), and FIFO promotion.
#[derive(Clone)]
pub struct LockService {
    store: Arc<HubStore>,
    clock: Arc<dyn Clock>,
    events: Arc<dyn EventPublisher>,
}

impl LockService {
    /// Creates a new `LockService`.
    #[must_use]
    pub fn new(
        store: Arc<HubStore>,
        clock: Arc<dyn Clock>,
        events: Arc<dyn EventPublisher>,
    ) -> Self {
        Self {
            store,
            clock,
            events,
        }
    }

    /// Returns a reference to the backing `HubStore`.
    #[must_use]
    pub fn store(&self) -> &Arc<HubStore> {
        &self.store
    }

    /// Returns a reference to the injected `Clock`.
    #[must_use]
    pub fn clock(&self) -> &Arc<dyn Clock> {
        &self.clock
    }

    /// Returns a reference to the injected `EventPublisher`.
    #[must_use]
    pub fn events(&self) -> &Arc<dyn EventPublisher> {
        &self.events
    }
}
