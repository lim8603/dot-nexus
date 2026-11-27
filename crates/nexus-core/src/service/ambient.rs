//! Room-scoped ambient listener & autonomous interjection coordinator (`FR-020`, `TASK-022`).

use std::sync::Arc;

use crate::infra::store::HubStore;
use crate::ports::{Clock, EventPublisher};

/// Service coordinating ambient listener debounce, shared fan-out budgets, and `[[NO_REPLY]]` suppression.
#[derive(Clone)]
pub struct AmbientService {
    store: Arc<HubStore>,
    clock: Arc<dyn Clock>,
    events: Arc<dyn EventPublisher>,
}

impl AmbientService {
    /// Creates a new `AmbientService`.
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
