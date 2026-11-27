//! Two-phase atomic context handoff service (`ADR-005`, `TASK-012`).

use std::sync::Arc;

use crate::infra::store::HubStore;
use crate::ports::{Clock, EventPublisher};

/// Service coordinating `#N -> #N+1` generation handoffs and idempotent commit acknowledgements.
#[derive(Clone)]
pub struct HandoffService {
    store: Arc<HubStore>,
    clock: Arc<dyn Clock>,
    events: Arc<dyn EventPublisher>,
}

impl HandoffService {
    /// Creates a new `HandoffService`.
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
