//! LRU eviction passes and the background evictor loop.

use std::collections::HashSet;
use std::future::Future;
use std::sync::Arc;
use std::time::Duration;

use serde::Serialize;
use tokio::sync::{Mutex, Notify};
use tracing as log;

use crate::backend::Backend;
use crate::blocking;
use crate::index::Index;
use crate::key::ObjectKey;
use crate::metrics::Metrics;

/// Statistics of one eviction pass.
#[derive(Clone, Debug, Default, Eq, PartialEq, Serialize)]
pub struct PassStats {
    /// Number of deleted objects.
    pub deleted_objects: u64,

    /// Number of deleted bytes.
    pub deleted_bytes: u64,

    /// Number of failed operations.
    pub errors: u64,
}

/// Options for one eviction pass.
#[derive(Clone, Debug)]
pub struct PassOptions {
    target_bytes: u64,
    batch: usize,
    vacuum_threshold: Option<f64>,
    vacuum_grace: Duration,
}

impl PassOptions {
    /// Delay before the master vacuum call.
    ///
    /// SeaweedFS deletes volume chunks asynchronously; its filer deletion queue polls about every
    /// 1.1 s.
    pub const DEFAULT_VACUUM_GRACE: Duration = Duration::from_secs(3);

    /// Builds pass options without vacuum.
    pub fn new(target_bytes: u64, batch: usize) -> Self {
        Self {
            target_bytes,
            batch,
            vacuum_threshold: None,
            vacuum_grace: Self::DEFAULT_VACUUM_GRACE,
        }
    }

    /// Enables the master vacuum with a garbage threshold.
    #[must_use]
    pub fn with_vacuum_threshold(mut self, threshold: f64) -> Self {
        self.vacuum_threshold = Some(threshold);
        self
    }

    /// Sets the delay before the master vacuum call.
    #[must_use]
    pub fn with_vacuum_grace(mut self, grace: Duration) -> Self {
        self.vacuum_grace = grace;
        self
    }
}

/// Settings that control the eviction watermarks and scheduling.
#[derive(Clone, Debug)]
pub struct EvictionSettings {
    /// Size at which eviction starts.
    pub high: u64,

    /// Size at which eviction stops.
    pub low: u64,

    /// Objects deleted per backend round.
    pub batch: usize,

    /// Optional master vacuum garbage threshold.
    pub vacuum_threshold: Option<f64>,

    /// Safety sweep interval.
    pub interval: Duration,
}

/// Deletes the least recently used objects until the tracked size is at or below the target.
///
/// Failed deletes are skipped for the rest of the pass. A touched or overwritten object is kept.
pub async fn run_pass<B: Backend>(
    index: &Arc<Index>,
    backend: &B,
    metrics: &Metrics,
    options: &PassOptions,
) -> PassStats {
    let mut stats = PassStats::default();
    let mut skip: HashSet<String> = HashSet::new();

    loop {
        let index_ref = Arc::clone(index);
        let total = blocking(move || index_ref.total_bytes()).await;
        if total <= options.target_bytes {
            break;
        }
        let index_ref = Arc::clone(index);
        let batch = options.batch;
        let skip_query = skip.clone();
        let candidates = match blocking(move || index_ref.oldest(batch, &skip_query)).await {
            Ok(candidates) => candidates,
            Err(e) => {
                log::error!("Cannot read index: {e}");
                stats.errors += 1;
                break;
            }
        };
        if candidates.is_empty() {
            break;
        }
        let mut progressed = false;
        for entry in candidates {
            let index_ref = Arc::clone(index);
            let total = blocking(move || index_ref.total_bytes()).await;
            if total <= options.target_bytes {
                break;
            }
            let _key_guard = index.lock_key(&entry.id).await;
            let index_ref = Arc::clone(index);
            let check_id = entry.id.clone();
            let last_access = entry.last_access;
            let unchanged =
                match blocking(move || index_ref.is_unchanged(&check_id, last_access)).await {
                    Ok(unchanged) => unchanged,
                    Err(e) => {
                        log::error!(id = %entry.id, "Cannot check index row: {e}");
                        stats.errors += 1;
                        skip.insert(entry.id);
                        continue;
                    }
                };
            // A hit or a new PUT since selection changed `last_access`: keep the object.
            if !unchanged {
                progressed = true;
                continue;
            }
            let Ok(key) = entry.id.parse::<ObjectKey>() else {
                let index_ref = Arc::clone(index);
                let remove_id = entry.id.clone();
                match blocking(move || index_ref.remove(&remove_id)).await {
                    Ok(_) => progressed = true,
                    Err(e) => {
                        log::error!(id = %entry.id, "Cannot remove invalid row: {e}");
                        stats.errors += 1;
                        skip.insert(entry.id);
                    }
                }
                continue;
            };
            match backend.delete(&key).await {
                Ok(_) => {
                    let index_ref = Arc::clone(index);
                    let remove_id = entry.id.clone();
                    match blocking(move || index_ref.remove(&remove_id)).await {
                        Ok(_) => {
                            stats.deleted_objects += 1;
                            stats.deleted_bytes += entry.size;
                            progressed = true;
                        }
                        Err(e) => {
                            log::error!(id = %entry.id, "Cannot remove evicted row: {e}");
                            stats.errors += 1;
                            skip.insert(entry.id);
                        }
                    }
                }
                Err(e) => {
                    log::warn!(id = %entry.id, "Delete failed: {e}");
                    stats.errors += 1;
                    skip.insert(entry.id);
                }
            }
        }
        if !progressed {
            break;
        }
    }

    metrics.record_pass(stats.deleted_objects, stats.deleted_bytes, stats.errors);

    if let (Some(threshold), true) = (options.vacuum_threshold, stats.deleted_bytes > 0) {
        tokio::time::sleep(options.vacuum_grace).await;
        if let Err(e) = backend.vacuum(threshold).await {
            log::warn!("Vacuum request failed: {e}");
        }
    }
    stats
}

/// Background evictor that serializes passes and reconcile scans.
pub struct Evictor<B> {
    index: Arc<Index>,
    backend: Arc<B>,
    metrics: Arc<Metrics>,
    notify: Arc<Notify>,
    settings: EvictionSettings,
    pass_lock: Arc<Mutex<()>>,
}

impl<B: Backend + 'static> Evictor<B> {
    /// Builds an evictor around the index, backend, metrics, and notify handle.
    pub fn new(
        index: Arc<Index>,
        backend: Arc<B>,
        metrics: Arc<Metrics>,
        notify: Arc<Notify>,
        settings: EvictionSettings,
    ) -> Self {
        Self {
            index,
            backend,
            metrics,
            notify,
            settings,
            pass_lock: Arc::new(Mutex::new(())),
        }
    }

    /// Returns the lock that serializes eviction passes and reconcile scans.
    pub fn lock_handle(&self) -> Arc<Mutex<()>> {
        Arc::clone(&self.pass_lock)
    }

    /// Wakes the evictor when the tracked size passed the high watermark.
    pub fn wake_if_over_high(&self, total_bytes: u64) {
        if total_bytes > self.settings.high {
            self.notify.notify_one();
        }
    }

    /// Runs one pass.
    ///
    /// Passes never overlap.
    pub async fn pass(&self, target_bytes: u64) -> PassStats {
        let _guard = self.pass_lock.lock().await;
        let mut options = PassOptions::new(target_bytes, self.settings.batch);
        if let Some(threshold) = self.settings.vacuum_threshold {
            options = options.with_vacuum_threshold(threshold);
        }
        run_pass(&self.index, &*self.backend, &self.metrics, &options).await
    }

    /// Waits for a wake-up (a `PUT` passed the high watermark) or the safety timer, then evicts.
    pub async fn run(self: Arc<Self>, shutdown: impl Future<Output = ()>) {
        tokio::pin!(shutdown);
        loop {
            tokio::select! {
                () = &mut shutdown => break,
                () = self.notify.notified() => {}
                () = tokio::time::sleep(self.settings.interval) => {}
            }
            let index_ref = Arc::clone(&self.index);
            let total = blocking(move || index_ref.total_bytes()).await;
            if total > self.settings.high {
                self.pass(self.settings.low).await;
            }
        }
    }
}

#[cfg(test)]
mod test {
    use std::sync::Arc;
    use std::sync::atomic::Ordering;
    use std::time::Duration;

    use tokio::sync::Notify;

    use super::{EvictionSettings, Evictor, PassOptions, run_pass};
    use crate::index::Index;
    use crate::metrics::Metrics;
    use crate::testing::FakeBackend;

    /// Five 100-byte objects `b/k1`..`b/k5`, `k1` the oldest.
    fn fixture() -> (Arc<Index>, Arc<FakeBackend>, Arc<Metrics>) {
        let index = Arc::new(Index::open_in_memory().unwrap());
        let items: Vec<(String, u64, i64)> = (1..=5).map(|n| (format!("b/k{n}"), 100, n)).collect();
        for (id, size, at) in &items {
            index.record_put(id, *size, *at).unwrap();
        }
        let refs: Vec<(&str, u64, i64)> = items
            .iter()
            .map(|(id, s, t)| (id.as_str(), *s, *t))
            .collect();
        (
            index,
            Arc::new(FakeBackend::with_objects(&refs)),
            Arc::new(Metrics::default()),
        )
    }

    fn options(target: u64) -> PassOptions {
        PassOptions::new(target, 10).with_vacuum_grace(Duration::ZERO)
    }

    #[tokio::test]
    async fn evicts_oldest_first_until_the_target() {
        let (index, backend, metrics) = fixture();
        let stats = run_pass(&index, &*backend, &metrics, &options(250)).await;
        assert_eq!(backend.deleted_ids(), ["b/k1", "b/k2", "b/k3"]);
        assert_eq!(
            (stats.deleted_objects, stats.deleted_bytes, stats.errors),
            (3, 300, 0)
        );
        assert_eq!(index.total_bytes(), 200);
        assert_eq!(metrics.snapshot().evicted_objects, 3);
    }

    #[tokio::test]
    async fn does_nothing_at_or_below_the_target() {
        let (index, backend, metrics) = fixture();
        let stats = run_pass(&index, &*backend, &metrics, &options(500)).await;
        assert_eq!(stats.deleted_objects, 0);
        assert!(backend.deleted_ids().is_empty());
    }

    #[tokio::test]
    async fn a_touched_entry_is_evicted_later() {
        let (index, backend, metrics) = fixture();
        index.touch("b/k1", 99).unwrap();
        run_pass(&index, &*backend, &metrics, &options(250)).await;
        assert_eq!(backend.deleted_ids(), ["b/k2", "b/k3", "b/k4"]);
    }

    #[tokio::test]
    async fn a_failed_delete_is_skipped_and_the_pass_goes_on() {
        let (index, backend, metrics) = fixture();
        backend.failing.lock().unwrap().insert("b/k2".to_owned());
        let stats = run_pass(&index, &*backend, &metrics, &options(250)).await;
        assert_eq!(backend.deleted_ids(), ["b/k1", "b/k3", "b/k4"]);
        assert_eq!(stats.errors, 1);
        assert!(
            index.is_unchanged("b/k2", 2).unwrap(),
            "failed id stays in the index"
        );
        assert_eq!(metrics.snapshot().evict_errors, 1);
    }

    #[tokio::test]
    async fn the_pass_ends_when_every_delete_fails() {
        let (index, backend, metrics) = fixture();
        for n in 1..=5 {
            backend.failing.lock().unwrap().insert(format!("b/k{n}"));
        }
        let stats = run_pass(&index, &*backend, &metrics, &options(0)).await;
        assert_eq!(stats.deleted_objects, 0);
        assert_eq!(stats.errors, 5);
        assert_eq!(index.object_count(), 5);
    }

    #[tokio::test]
    async fn an_entry_touched_after_selection_is_kept() {
        let (index, backend, metrics) = fixture();
        let hook_index = Arc::clone(&index);
        *backend.on_delete.lock().unwrap() = Some(Box::new(move |key| {
            if key.id() == "b/k1" {
                hook_index.touch("b/k2", 1_000).unwrap();
            }
        }));
        run_pass(&index, &*backend, &metrics, &options(250)).await;
        assert_eq!(backend.deleted_ids(), ["b/k1", "b/k3", "b/k4"]);
        assert!(index.touch("b/k2", 1_001).unwrap(), "k2 is still indexed");
    }

    #[tokio::test]
    async fn already_gone_counts_as_deleted() {
        let (index, backend, metrics) = fixture();
        backend.report_already_gone.store(true, Ordering::SeqCst);
        let stats = run_pass(&index, &*backend, &metrics, &options(250)).await;
        assert_eq!(stats.deleted_objects, 3);
        assert_eq!(index.total_bytes(), 200);
    }

    #[tokio::test]
    async fn vacuum_runs_only_when_configured_and_bytes_were_deleted() {
        let (index, backend, metrics) = fixture();
        let with_vacuum = PassOptions::new(250, 10)
            .with_vacuum_threshold(0.3)
            .with_vacuum_grace(Duration::ZERO);
        run_pass(&index, &*backend, &metrics, &with_vacuum).await;
        assert_eq!(backend.vacuums.lock().unwrap().as_slice(), [0.3]);

        run_pass(&index, &*backend, &metrics, &with_vacuum).await; // already at target
        assert_eq!(backend.vacuums.lock().unwrap().len(), 1);

        let (index2, backend2, metrics2) = fixture();
        run_pass(&index2, &*backend2, &metrics2, &options(250)).await;
        assert!(backend2.vacuums.lock().unwrap().is_empty());
    }

    #[tokio::test]
    async fn the_loop_evicts_when_notified_without_waiting_for_the_timer() {
        let (index, backend, metrics) = fixture();
        let evictor = Arc::new(Evictor::new(
            Arc::clone(&index),
            Arc::clone(&backend),
            Arc::clone(&metrics),
            Arc::new(Notify::new()),
            EvictionSettings {
                high: 250,
                low: 100,
                batch: 10,
                vacuum_threshold: None,
                interval: Duration::from_secs(3600),
            },
        ));
        let (stop, stopped) = tokio::sync::oneshot::channel::<()>();
        let task = tokio::spawn(Arc::clone(&evictor).run(async move {
            _ = stopped.await;
        }));

        evictor.notify.notify_one();
        tokio::time::timeout(Duration::from_secs(5), async {
            while index.total_bytes() > 100 {
                tokio::time::sleep(Duration::from_millis(10)).await;
            }
        })
        .await
        .expect("evicted down to the low watermark");

        _ = stop.send(());
        task.await.unwrap();
    }
}
