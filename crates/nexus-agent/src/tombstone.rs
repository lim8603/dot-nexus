//! Bounded, TTL-expiring `cancelled_run_ids` tombstone cache (`interface_contract.md` §3.2,
//! `REQ-009 R2`).
//!
//! Populated from incoming `dispatch.cancel` frames (including cancellations for runs not yet
//! started) and `worker.registered.cancelled_run_ids`. Before starting any `dispatch.request`,
//! the daemon checks this cache and immediately discards tombstoned runs without spawning an
//! adapter or sending `run.started`.

use std::collections::{HashMap, VecDeque};
use std::time::{Duration, Instant};

/// Default maximum number of tombstoned run IDs retained (`interface_contract.md` §3.2).
pub const DEFAULT_TOMBSTONE_CAPACITY: usize = 1024;

/// Default TTL for a tombstoned run ID (`10 minutes`, `interface_contract.md` §3.2).
pub const DEFAULT_TOMBSTONE_TTL: Duration = Duration::from_secs(600);

/// Bounded FIFO + TTL cache of cancelled `run_id` tombstones.
#[derive(Debug)]
pub struct CancelledRunTombstones {
    capacity: usize,
    ttl: Duration,
    entries: HashMap<String, Instant>,
    order: VecDeque<(String, Instant)>,
}

impl CancelledRunTombstones {
    /// Creates a new tombstone cache with the given capacity (`>= 1`) and TTL.
    #[must_use]
    pub fn new(capacity: usize, ttl: Duration) -> Self {
        Self {
            capacity: capacity.max(1),
            ttl,
            entries: HashMap::new(),
            order: VecDeque::new(),
        }
    }

    /// Creates a tombstone cache using the specification defaults (`1024` entries, `10m` TTL).
    #[must_use]
    pub fn with_defaults() -> Self {
        Self::new(DEFAULT_TOMBSTONE_CAPACITY, DEFAULT_TOMBSTONE_TTL)
    }

    /// Inserts or refreshes a cancelled `run_id` tombstone at timestamp `now`.
    pub fn insert(&mut self, run_id: impl Into<String>, now: Instant) {
        self.purge_expired(now);
        let run_id = run_id.into();
        let expires_at = now.checked_add(self.ttl).unwrap_or(now);

        if let Some(existing) = self.entries.get_mut(&run_id) {
            *existing = expires_at;
            self.order.push_back((run_id, expires_at));
            self.compact_order_if_bloated();
            return;
        }

        while self.entries.len() >= self.capacity {
            let Some((oldest_id, oldest_exp)) = self.order.pop_front() else {
                break;
            };
            if self.entries.get(&oldest_id) == Some(&oldest_exp) {
                self.entries.remove(&oldest_id);
            }
        }

        self.entries.insert(run_id.clone(), expires_at);
        self.order.push_back((run_id, expires_at));
    }

    /// Returns `true` if `run_id` is currently tombstoned and unexpired at `now`.
    pub fn contains(&mut self, run_id: &str, now: Instant) -> bool {
        self.purge_expired(now);
        self.entries
            .get(run_id)
            .is_some_and(|&expires_at| expires_at > now)
    }

    /// Returns the number of active unexpired tombstones at `now`.
    pub fn len(&mut self, now: Instant) -> usize {
        self.purge_expired(now);
        self.entries.len()
    }

    /// Returns `true` when zero active unexpired tombstones remain at `now`.
    pub fn is_empty(&mut self, now: Instant) -> bool {
        self.len(now) == 0
    }

    fn purge_expired(&mut self, now: Instant) {
        while let Some((_, front_exp)) = self.order.front() {
            if *front_exp > now {
                break;
            }
            let (id, exp) = self.order.pop_front().expect("checked front");
            if self.entries.get(&id) == Some(&exp) {
                self.entries.remove(&id);
            }
        }
    }

    fn compact_order_if_bloated(&mut self) {
        if self.order.len() <= self.capacity.saturating_mul(2) {
            return;
        }
        self.order
            .retain(|(id, exp)| self.entries.get(id) == Some(exp));
    }
}

#[cfg(test)]
mod tests {
    use std::time::{Duration, Instant};

    use super::CancelledRunTombstones;

    #[test]
    fn tombstone_enforces_fifo_capacity_and_ttl_expiry() {
        let t0 = Instant::now();
        let mut cache = CancelledRunTombstones::new(3, Duration::from_secs(10));

        cache.insert("run-1", t0);
        cache.insert("run-2", t0 + Duration::from_secs(1));
        cache.insert("run-3", t0 + Duration::from_secs(2));
        assert_eq!(cache.len(t0 + Duration::from_secs(2)), 3);

        // Inserting a 4th item evicts `run-1` (FIFO).
        cache.insert("run-4", t0 + Duration::from_secs(3));
        assert!(!cache.contains("run-1", t0 + Duration::from_secs(3)));
        assert!(cache.contains("run-2", t0 + Duration::from_secs(3)));
        assert!(cache.contains("run-3", t0 + Duration::from_secs(3)));
        assert!(cache.contains("run-4", t0 + Duration::from_secs(3)));

        // After 11s (`t0 + 11s`), `run-2` (inserted at t0+1, expires at t0+11) has expired,
        // while `run-3` (t0+12) and `run-4` (t0+13) remain active.
        let t11 = t0 + Duration::from_secs(11);
        assert!(!cache.contains("run-2", t11));
        assert!(cache.contains("run-3", t11));
        assert!(cache.contains("run-4", t11));
        assert_eq!(cache.len(t11), 2);

        // After 14s, all tombstones have expired.
        let t14 = t0 + Duration::from_secs(14);
        assert!(cache.is_empty(t14));
    }
}
