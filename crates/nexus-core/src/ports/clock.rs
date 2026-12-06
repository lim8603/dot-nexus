//! `Clock` port for deterministic TTL, deadline, cooldown, and debounce testing (`ADR-001`).

use std::sync::Mutex;
use std::sync::atomic::{AtomicI64, Ordering};

use chrono::{DateTime, Duration, Utc};

/// Time source abstraction injected into hub services.
pub trait Clock: Send + Sync {
    /// Returns the current UTC timestamp.
    fn now_utc(&self) -> DateTime<Utc>;
}

/// Production wall-clock implementation backed by `Utc::now()`.
#[derive(Debug, Default, Clone, Copy)]
pub struct SystemClock;

impl Clock for SystemClock {
    fn now_utc(&self) -> DateTime<Utc> {
        Utc::now()
    }
}

/// Deterministic controllable clock for unit and integration tests.
#[derive(Debug)]
pub struct FixedClock {
    current: Mutex<DateTime<Utc>>,
}

impl FixedClock {
    /// Creates a deterministic clock initialized to `initial`.
    #[must_use]
    pub fn new(initial: DateTime<Utc>) -> Self {
        Self {
            current: Mutex::new(initial),
        }
    }

    /// Creates a deterministic clock initialized to the current UTC second plus `.123s` so RFC3339
    /// timestamps keep a fixed byte length across test steps without depending on `chrono` in
    /// downstream test crates (`REQ-066 R1`).
    #[must_use]
    pub fn now_fixed_millis_123() -> Self {
        let secs = Utc::now().timestamp();
        let initial = DateTime::<Utc>::from_timestamp(secs, 123_000_000).unwrap_or_else(Utc::now);
        Self::new(initial)
    }

    /// Advances the clock forward by `delta`.
    pub fn advance(&self, delta: Duration) {
        if let Ok(mut guard) = self.current.lock() {
            *guard += delta;
        }
    }

    /// Advances the clock forward by `delta_ms` milliseconds.
    pub fn advance_ms(&self, delta_ms: i64) {
        self.advance(Duration::milliseconds(delta_ms));
    }
}

impl Clock for FixedClock {
    fn now_utc(&self) -> DateTime<Utc> {
        self.current
            .lock()
            .map(|guard| *guard)
            .unwrap_or_else(|poisoned| *poisoned.into_inner())
    }
}

/// Real-time wall clock shifted by a dynamically adjustable millisecond offset for skew and
/// fast-forward TTL integration tests (`REQ-064 R2/R3`).
#[derive(Debug, Default)]
pub struct OffsetClock {
    offset_ms: AtomicI64,
}

impl OffsetClock {
    /// Creates an offset clock starting at `Utc::now() + offset_ms`.
    #[must_use]
    pub const fn new(offset_ms: i64) -> Self {
        Self {
            offset_ms: AtomicI64::new(offset_ms),
        }
    }

    /// Shifts the current clock offset by `delta_ms` milliseconds.
    pub fn shift_ms(&self, delta_ms: i64) {
        self.offset_ms.fetch_add(delta_ms, Ordering::SeqCst);
    }
}

impl Clock for OffsetClock {
    fn now_utc(&self) -> DateTime<Utc> {
        Utc::now() + Duration::milliseconds(self.offset_ms.load(Ordering::SeqCst))
    }
}

#[cfg(test)]
mod tests {
    use chrono::{Duration, TimeZone, Utc};

    use super::{Clock, FixedClock};

    #[test]
    fn fixed_clock_advances_deterministically() {
        let start = Utc.with_ymd_and_hms(2026, 11, 27, 9, 0, 0).unwrap();
        let clock = FixedClock::new(start);
        assert_eq!(clock.now_utc(), start);

        clock.advance(Duration::seconds(30));
        assert_eq!(clock.now_utc(), start + Duration::seconds(30));
    }
}
