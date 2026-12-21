//! In-memory metric counters.

use std::sync::atomic::{AtomicU64, Ordering};

use serde::Serialize;

/// Atomic counters updated by the proxy and the evictor.
#[derive(Debug, Default)]
pub struct Metrics {
    puts: AtomicU64,
    touches: AtomicU64,
    removes: AtomicU64,
    evicted_objects: AtomicU64,
    evicted_bytes: AtomicU64,
    evict_errors: AtomicU64,
    passes: AtomicU64,
}

/// Snapshot of [`Metrics`] rendered by the admin status endpoint.
#[derive(Debug, Eq, PartialEq, Serialize)]
pub struct MetricsSnapshot {
    /// Successful tracked `PUT` requests.
    pub puts: u64,

    /// `GET` or `HEAD` hits on tracked objects.
    pub touches: u64,

    /// Successful tracked `DELETE` requests.
    pub removes: u64,

    /// Objects deleted by eviction.
    pub evicted_objects: u64,

    /// Bytes deleted by eviction.
    pub evicted_bytes: u64,

    /// Failed eviction operations.
    pub evict_errors: u64,

    /// Completed eviction passes.
    pub passes: u64,
}

impl Metrics {
    /// Increments the tracked `PUT` counter.
    pub fn inc_put(&self) {
        self.puts.fetch_add(1, Ordering::Relaxed);
    }

    /// Increments the tracked hit counter.
    pub fn inc_touch(&self) {
        self.touches.fetch_add(1, Ordering::Relaxed);
    }

    /// Increments the tracked `DELETE` counter.
    pub fn inc_remove(&self) {
        self.removes.fetch_add(1, Ordering::Relaxed);
    }

    /// Records one completed eviction pass.
    pub fn record_pass(&self, deleted_objects: u64, deleted_bytes: u64, errors: u64) {
        self.passes.fetch_add(1, Ordering::Relaxed);
        self.evicted_objects
            .fetch_add(deleted_objects, Ordering::Relaxed);
        self.evicted_bytes
            .fetch_add(deleted_bytes, Ordering::Relaxed);
        self.evict_errors.fetch_add(errors, Ordering::Relaxed);
    }

    /// Returns the current counter values.
    pub fn snapshot(&self) -> MetricsSnapshot {
        let read = |counter: &AtomicU64| counter.load(Ordering::Relaxed);
        MetricsSnapshot {
            puts: read(&self.puts),
            touches: read(&self.touches),
            removes: read(&self.removes),
            evicted_objects: read(&self.evicted_objects),
            evicted_bytes: read(&self.evicted_bytes),
            evict_errors: read(&self.evict_errors),
            passes: read(&self.passes),
        }
    }
}
