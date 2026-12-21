//! Startup reconcile between the SeaweedFS listing and the index.

use std::collections::HashSet;
use std::sync::{Arc, Mutex, PoisonError};
use std::time::Duration;

use derive_more::{Display, Error, From};
use serde::Serialize;
use tracing as log;

use crate::backend::{Backend, BackendError};
use crate::evictor::PassGate;
use crate::index::{Index, IndexError, now_ns};

/// Possible errors returned by a reconcile scan.
#[derive(Debug, Display, Error, From)]
pub enum ReconcileError {
    /// Listing the backend failed.
    Backend(#[from] BackendError),

    /// Updating the index failed.
    Index(#[from] IndexError),
}

/// Statistics of one reconcile scan.
#[derive(Clone, Debug, Default, Eq, PartialEq, Serialize)]
pub struct ReconcileStats {
    /// Number of objects listed by the backend.
    pub listed: u64,

    /// Number of objects added to the index.
    pub added: u64,

    /// Number of ghost rows removed from the index.
    pub pruned: u64,
}

/// State of the startup reconcile rendered by the admin status endpoint.
#[derive(Clone, Debug, Eq, PartialEq, Serialize)]
#[serde(tag = "state", rename_all = "snake_case")]
pub enum ReconcileStatus {
    /// Reconcile has not started yet.
    Pending,

    /// Reconcile is disabled.
    Skipped,

    /// Reconcile is in progress.
    Running,

    /// Reconcile finished.
    Done {
        /// Reconcile statistics.
        #[serde(flatten)]
        stats: ReconcileStats,
    },

    /// Reconcile failed and will be retried.
    Failed {
        /// Error message.
        error: String,
    },
}

/// Reconcile status behind a private mutex.
#[derive(Debug)]
pub struct Reconciler {
    status: Mutex<ReconcileStatus>,
}

impl Reconciler {
    /// Creates a reconciler with the initial status.
    pub fn new(initial: ReconcileStatus) -> Self {
        Self {
            status: Mutex::new(initial),
        }
    }

    /// Returns a copy of the current status.
    pub fn snapshot(&self) -> ReconcileStatus {
        self.status
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .clone()
    }

    /// Replaces the current status.
    pub fn set(&self, status: ReconcileStatus) {
        *self.status.lock().unwrap_or_else(PoisonError::into_inner) = status;
    }
}

/// Adds unknown backend objects to the index and removes ghost rows.
///
/// # Errors
///
/// See [`ReconcileError`] for details.
pub async fn run<B: Backend>(
    index: &Arc<Index>,
    backend: &B,
) -> Result<ReconcileStats, ReconcileError> {
    let started = now_ns();
    let listed = backend.list_all().await?;
    let mut seen = HashSet::with_capacity(listed.len());
    let mut items = Vec::with_capacity(listed.len());
    for object in listed {
        let id = object.key.id();
        seen.insert(id.clone());
        items.push((id, object.size, object.mtime_ns));
    }
    let added = index.upsert_many(&items).await?;
    let pruned = index.prune_missing(&seen, started).await?;
    Ok(ReconcileStats {
        listed: u64::try_from(items.len()).unwrap_or(u64::MAX),
        added,
        pruned,
    })
}

/// Runs [`run()`] until it succeeds.
///
/// Each failure is reported in the [`Reconciler`] status and retried after the provided
/// [`Duration`]. The [`PassGate`] serializes reconcile attempts with eviction passes.
pub async fn run_until_done<B: Backend>(
    index: &Arc<Index>,
    backend: &B,
    status: &Reconciler,
    retry: Duration,
    gate: &PassGate,
) {
    loop {
        status.set(ReconcileStatus::Running);
        let result = gate.run_exclusive(run(index, backend)).await;
        match result {
            Ok(stats) => {
                log::info!(?stats, "Reconcile finished");
                status.set(ReconcileStatus::Done { stats });
                return;
            }
            Err(e) => {
                log::warn!("Reconcile failed; retrying: {e}");
                status.set(ReconcileStatus::Failed {
                    error: e.to_string(),
                });
                tokio::time::sleep(retry).await;
            }
        }
    }
}

#[cfg(test)]
mod test {
    use std::collections::HashSet;
    use std::sync::Arc;
    use std::sync::atomic::Ordering;
    use std::time::Duration;

    use super::{ReconcileStats, ReconcileStatus, Reconciler, run, run_until_done};
    use crate::evictor::PassGate;
    use crate::index::Index;
    use crate::testing::FakeBackend;

    fn order(index: &Index) -> Vec<String> {
        index
            .oldest_sync(100, &HashSet::new())
            .unwrap()
            .into_iter()
            .map(|e| e.id)
            .collect()
    }

    #[test]
    fn done_status_serializes_stats_at_top_level() {
        let status = ReconcileStatus::Done {
            stats: ReconcileStats {
                listed: 2,
                added: 1,
                pruned: 3,
            },
        };
        let json = serde_json::to_value(&status).unwrap();

        assert_eq!(json["state"], "done");
        assert_eq!(json["listed"], 2);
        assert_eq!(json["added"], 1);
        assert_eq!(json["pruned"], 3);
    }

    #[tokio::test]
    async fn adds_unknown_objects_ordered_by_backend_time() {
        let index = Arc::new(Index::open_in_memory().unwrap());
        let backend =
            FakeBackend::with_objects(&[("b/new", 5, 300), ("b/old", 7, 100), ("b/mid", 9, 200)]);
        let stats = run(&index, &backend).await.unwrap();
        assert_eq!((stats.listed, stats.added, stats.pruned), (3, 3, 0));
        assert_eq!(order(&index), ["b/old", "b/mid", "b/new"]);
        assert_eq!(index.total_bytes_sync(), 21);
    }

    #[tokio::test]
    async fn never_changes_an_existing_row() {
        let index = Arc::new(Index::open_in_memory().unwrap());
        index.record_put_sync("b/a", 10, i64::MAX - 1).unwrap();
        let backend = FakeBackend::with_objects(&[("b/a", 99, 1)]);
        let stats = run(&index, &backend).await.unwrap();
        assert_eq!(stats.added, 0);
        assert_eq!(index.total_bytes_sync(), 10);
        assert_eq!(
            index.oldest_sync(1, &HashSet::new()).unwrap()[0].last_access,
            i64::MAX - 1
        );
    }

    #[tokio::test]
    async fn prunes_rows_the_backend_no_longer_lists() {
        let index = Arc::new(Index::open_in_memory().unwrap());
        index.record_put_sync("b/ghost", 4, 1).unwrap();
        index.record_put_sync("b/kept", 6, 1).unwrap();
        let backend = FakeBackend::with_objects(&[("b/kept", 6, 1)]);
        let stats = run(&index, &backend).await.unwrap();
        assert_eq!(stats.pruned, 1);
        assert_eq!(order(&index), ["b/kept"]);
        assert_eq!(index.total_bytes_sync(), 6);
    }

    #[tokio::test]
    async fn keeps_rows_written_after_the_scan_started() {
        let index = Arc::new(Index::open_in_memory().unwrap());
        index.record_put_sync("b/live", 5, i64::MAX).unwrap(); // Newer than any scan start.
        let backend = FakeBackend::default();
        let stats = run(&index, &backend).await.unwrap();
        assert_eq!(stats.pruned, 0);
        assert_eq!(index.object_count_sync(), 1);
    }

    #[tokio::test]
    async fn a_backend_error_leaves_the_index_untouched() {
        let index = Arc::new(Index::open_in_memory().unwrap());
        index.record_put_sync("b/a", 1, 1).unwrap();
        let backend = FakeBackend::default();
        backend.fail_list.store(true, Ordering::SeqCst);
        assert!(run(&index, &backend).await.is_err());
        assert_eq!(index.object_count_sync(), 1);
    }

    #[tokio::test]
    async fn run_until_done_retries_and_reports_each_state() {
        let index = Arc::new(Index::open_in_memory().unwrap());
        let backend = FakeBackend::with_objects(&[("b/a", 3, 1)]);
        backend.fail_list.store(true, Ordering::SeqCst);
        let status = Reconciler::new(ReconcileStatus::Pending);
        let gate = PassGate::new();

        let driver = run_until_done(&index, &backend, &status, Duration::from_millis(10), &gate);
        let flip = async {
            loop {
                if matches!(status.snapshot(), ReconcileStatus::Failed { .. }) {
                    backend.fail_list.store(false, Ordering::SeqCst);
                    break;
                }
                tokio::time::sleep(Duration::from_millis(5)).await;
            }
        };
        tokio::time::timeout(Duration::from_secs(5), async { tokio::join!(driver, flip) })
            .await
            .expect("reconcile finished");

        assert_eq!(
            status.snapshot(),
            ReconcileStatus::Done {
                stats: ReconcileStats {
                    listed: 1,
                    added: 1,
                    pruned: 0,
                }
            }
        );
    }
}
