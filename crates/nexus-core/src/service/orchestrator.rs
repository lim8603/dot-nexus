//! Thread orchestrator service (`Parallel Ask`, `Debate`, `Mission` — `TASK-013`, `TASK-016`, `TASK-017`).

use std::sync::Arc;

use crate::infra::store::HubStore;
use crate::ports::{Clock, EventPublisher};

/// Service coordinating structured multi-agent thread workflows.
#[derive(Clone)]
pub struct OrchestratorService {
    store: Arc<HubStore>,
    clock: Arc<dyn Clock>,
    events: Arc<dyn EventPublisher>,
}

impl OrchestratorService {
    /// Creates a new `OrchestratorService`.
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
