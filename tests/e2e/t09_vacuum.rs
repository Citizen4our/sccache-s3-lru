use std::time::Duration;

use crate::support::stack::{Options, Stack};
use crate::support::{s3, wait_until};

const MIB: usize = 1024 * 1024;
const LOW: u64 = 8 * 1024 * 1024;

fn incompressible(seed: u64, len: usize) -> Vec<u8> {
    let mut state = seed.wrapping_mul(0x9E37_79B9_7F4A_7C15) | 1;
    let mut out = Vec::with_capacity(len);
    while out.len() < len {
        state ^= state << 13;
        state ^= state >> 7;
        state ^= state << 17;
        out.extend_from_slice(&state.to_le_bytes());
    }
    out.truncate(len);
    out
}

fn vacuum_options(vacuum_threshold: Option<&str>) -> Options {
    Options {
        high: Some("24MiB".into()),
        low: Some("8MiB".into()),
        vacuum_threshold: vacuum_threshold.map(str::to_owned),
        volume_limit_mb: Some(8),
        batch: None,
        interval: Some("3600s".into()),
    }
}

async fn put_thirty(stack: &Stack) {
    let proxy = stack.proxy_s3();
    for n in 0..30 {
        s3::put(
            &proxy,
            &format!("sccache/v/{n:02}"),
            incompressible(n as u64 + 1, MIB),
        )
        .await;
    }
}

#[ignore = "needs Docker; run with `just e2e`"]
#[tokio::test]
async fn e13a_eviction_plus_vacuum_returns_disk_space() {
    let stack = Stack::start(vacuum_options(Some("0.0001"))).await;
    let admin = stack.admin();
    admin.wait_reconciled().await;

    put_thirty(&stack).await;
    admin
        .wait_status(
            "at least 17 evicted objects",
            Duration::from_secs(60),
            |status| {
                status["counters"]["evicted_objects"]
                    .as_u64()
                    .is_some_and(|count| count >= 17)
            },
        )
        .await;
    wait_until(
        "seaweed disk below 16 MiB",
        Duration::from_secs(90),
        || async { (stack.seaweed_disk_kib() < 16 * 1024).then_some(()) },
    )
    .await;

    let status = admin.status().await;
    let total = status["total_bytes"].as_u64().expect("total bytes");
    // The 5 PUTs after the 25th trigger stay below `high` and fit above `low`.
    let ceiling = LOW + 5 * MIB as u64;
    assert!(
        total <= ceiling,
        "index total {total} exceeds low watermark plus the 5 tail PUTs ({ceiling})"
    );
    s3::assert_index_matches_s3(&stack).await;
}

#[ignore = "needs Docker; run with `just e2e`"]
#[tokio::test]
async fn e13b_without_vacuum_the_disk_stays_full() {
    let stack = Stack::start(vacuum_options(None)).await;
    let admin = stack.admin();
    admin.wait_reconciled().await;

    put_thirty(&stack).await;
    admin
        .wait_status(
            "eviction pass finished",
            Duration::from_secs(60),
            |status| {
                status["counters"]["passes"]
                    .as_u64()
                    .is_some_and(|passes| passes >= 1)
                    && status["counters"]["evicted_objects"]
                        .as_u64()
                        .is_some_and(|count| count >= 17)
            },
        )
        .await;

    tokio::time::sleep(Duration::from_secs(20)).await;
    let disk = stack.seaweed_disk_kib();
    assert!(
        disk > 24 * 1024,
        "disk use {disk} KiB should stay above 24 MiB without vacuum"
    );
    s3::assert_index_matches_s3(&stack).await;
}
