//! Admin HTTP endpoints: health, status, and manual eviction.

use std::sync::Arc;

use axum::extract::{Query, State};
use axum::routing::{get, post};
use axum::{Json, Router};
use fs_err as fs;
use serde::{Deserialize, Serialize};
use tracing as log;

use crate::blocking;
use crate::evictor::PassStats;
use crate::metrics::MetricsSnapshot;
use crate::reconcile::ReconcileStatus;
use crate::state::AppState;

#[derive(Debug, Serialize)]
struct Status {
    total_bytes: u64,
    objects: u64,
    high_watermark_bytes: u64,
    low_watermark_bytes: u64,
    index_consistent: bool,
    reconcile: ReconcileStatus,
    counters: MetricsSnapshot,
    peak_rss_kib: Option<u64>,
}

#[derive(Debug, Deserialize)]
struct EvictQuery {
    target_bytes: Option<u64>,
}

/// Builds the admin router with `/healthz`, `/status`, and `/evict`.
pub fn router(state: Arc<AppState>) -> Router {
    Router::new()
        .route("/healthz", get(|| async { "ok" }))
        .route("/status", get(status))
        .route("/evict", post(evict))
        .with_state(state)
}

async fn status(State(state): State<Arc<AppState>>) -> Json<Status> {
    let index = Arc::clone(state.index());
    let (total_bytes, objects, index_consistent) = blocking(move || {
        let index_consistent = match index.verify_totals() {
            Ok(consistent) => consistent,
            Err(e) => {
                log::error!("Index verification failed: {e}");
                false
            }
        };
        (index.total_bytes(), index.object_count(), index_consistent)
    })
    .await;
    let peak_rss_kib = blocking(peak_rss_kib).await;
    Json(Status {
        total_bytes,
        objects,
        high_watermark_bytes: state.config().high,
        low_watermark_bytes: state.config().low,
        index_consistent,
        reconcile: state.reconciler().snapshot(),
        counters: state.metrics().snapshot(),
        peak_rss_kib,
    })
}

async fn evict(
    State(state): State<Arc<AppState>>,
    Query(query): Query<EvictQuery>,
) -> Json<PassStats> {
    let evictor = Arc::clone(state.evictor());
    let target = query.target_bytes.unwrap_or(state.config().low);
    let stats = match tokio::spawn(async move { evictor.pass(target).await }).await {
        Ok(stats) => stats,
        Err(e) => {
            log::error!("Eviction task failed: {e}");
            PassStats::default()
        }
    };
    Json(stats)
}

/// Returns peak resident memory from `/proc/self/status` (Linux only).
fn peak_rss_kib() -> Option<u64> {
    let status = fs::read_to_string("/proc/self/status").ok()?;
    let line = status
        .lines()
        .find_map(|line| line.strip_prefix("VmHWM:"))?;
    line.trim()
        .trim_end_matches("kB")
        .trim()
        .parse::<u64>()
        .ok()
}
