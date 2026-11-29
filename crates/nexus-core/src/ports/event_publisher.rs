//! `EventPublisher` port decoupling domain services from WebSocket fan-out (`ADR-001`).

use std::sync::Mutex;

use tokio::sync::broadcast;

use crate::domain::model::DomainEvent;

/// Non-blocking domain event publisher injected into hub services.
pub trait EventPublisher: Send + Sync {
    /// Publishes a committed domain event to downstream subscribers.
    fn publish(&self, event: DomainEvent);

    /// Subscribes to future domain events when backed by a broadcast channel.
    fn subscribe_events(&self) -> Option<broadcast::Receiver<DomainEvent>> {
        None
    }
}

/// Production `EventPublisher` backed by a bounded `tokio::sync::broadcast` channel.
#[derive(Debug, Clone)]
pub struct BroadcastEventPublisher {
    sender: broadcast::Sender<DomainEvent>,
}

impl BroadcastEventPublisher {
    /// Creates a new broadcast publisher with the given ring buffer capacity.
    #[must_use]
    pub fn new(capacity: usize) -> Self {
        let (sender, _) = broadcast::channel(capacity.max(16));
        Self { sender }
    }

    /// Subscribes a WebSocket or background listener to future domain events.
    #[must_use]
    pub fn subscribe(&self) -> broadcast::Receiver<DomainEvent> {
        self.sender.subscribe()
    }
}

impl EventPublisher for BroadcastEventPublisher {
    fn publish(&self, event: DomainEvent) {
        // Ignore `SendError` when no WebSocket clients are currently subscribed.
        let _ = self.sender.send(event);
    }

    fn subscribe_events(&self) -> Option<broadcast::Receiver<DomainEvent>> {
        Some(self.subscribe())
    }
}

/// Deterministic in-memory `EventPublisher` for verifying emitted events in tests.
#[derive(Debug, Default)]
pub struct RecordingEventPublisher {
    events: Mutex<Vec<DomainEvent>>,
}

impl RecordingEventPublisher {
    /// Creates an empty recording publisher.
    #[must_use]
    pub fn new() -> Self {
        Self::default()
    }

    /// Returns a cloned snapshot of all published events in order.
    #[must_use]
    pub fn snapshot(&self) -> Vec<DomainEvent> {
        self.events
            .lock()
            .map(|guard| guard.clone())
            .unwrap_or_else(|poisoned| poisoned.into_inner().clone())
    }
}

impl EventPublisher for RecordingEventPublisher {
    fn publish(&self, event: DomainEvent) {
        if let Ok(mut guard) = self.events.lock() {
            guard.push(event);
        }
    }
}
