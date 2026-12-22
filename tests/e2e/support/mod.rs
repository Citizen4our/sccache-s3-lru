//! Shared helpers for Docker end-to-end tests.

use std::future::Future;
use std::time::{Duration, Instant};

use tokio::time::sleep;

pub mod admin;
pub mod s3;
pub mod stack;

/// Polls `probe` every 200 ms until it returns `Some`.
///
/// # Panics
///
/// When the timeout expires.
pub async fn wait_until<T, F, Fut>(what: &str, timeout: Duration, mut probe: F) -> T
where
    F: FnMut() -> Fut,
    Fut: Future<Output = Option<T>>,
{
    let deadline = Instant::now() + timeout;
    loop {
        if let Some(value) = probe().await {
            return value;
        }
        assert!(
            Instant::now() < deadline,
            "timed out after {timeout:?} waiting for: {what}",
        );
        sleep(Duration::from_millis(200)).await;
    }
}
