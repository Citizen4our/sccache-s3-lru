use std::time::Duration;

use futures_util::StreamExt as _;

use crate::support::s3;
use crate::support::stack::{Options, Stack};

fn key(n: usize) -> String {
    format!("sccache/a/{}/{n}", n % 16)
}

async fn put_batch(client: &aws_sdk_s3::Client, range: std::ops::Range<usize>, fill: u8) {
    futures_util::stream::iter(range.map(|n| {
        let client = client.clone();
        async move { s3::put(&client, &key(n), vec![fill; 100]).await }
    }))
    .buffer_unordered(32)
    .for_each(|()| async {})
    .await;
}

#[ignore = "needs Docker; run with `just e2e`"]
#[tokio::test]
async fn e10_reconcile_reads_existing_objects_in_mtime_order_across_pages() {
    let stack = Stack::start(Options::default()).await;
    let admin = stack.admin();
    admin.wait_reconciled().await;
    let direct = stack.seaweed_s3();

    put_batch(&direct, 0..100, 0x11).await;
    tokio::time::sleep(Duration::from_millis(1100)).await;
    put_batch(&direct, 100..2500, 0x22).await;

    stack.restart_proxy().await;
    let status = admin.wait_reconciled().await;
    assert_eq!(status["reconcile"]["listed"], 2500);
    assert_eq!(status["objects"], 2500);
    assert_eq!(status["total_bytes"], 250_000);

    let evicted = admin.evict(240_000).await;
    assert_eq!(evicted["deleted_objects"], 100);

    for n in 0..100 {
        assert_eq!(
            s3::head_len(&direct, &key(n)).await,
            None,
            "batch A key {n} should be gone"
        );
    }
    for n in (100..2500).step_by(48).take(50) {
        assert_eq!(
            s3::head_len(&direct, &key(n)).await,
            Some(100),
            "batch B key {n} should stay"
        );
    }
    s3::assert_index_matches_s3(&stack).await;
}

#[ignore = "needs Docker; run with `just e2e`"]
#[tokio::test]
async fn e19_reconcile_retries_until_seaweed_is_back() {
    let stack = Stack::start(Options::default()).await;
    let admin = stack.admin();
    admin.wait_reconciled().await;
    stack.stop_seaweed();
    stack.kill_proxy();
    stack.start_proxy().await;
    admin
        .wait_status(
            "reconcile failed while seaweed is down",
            Duration::from_secs(30),
            |status| status["reconcile"]["state"] == "failed",
        )
        .await;
    stack.start_seaweed().await;
    admin
        .wait_status(
            "reconcile done after seaweed returns",
            Duration::from_secs(60),
            |status| status["reconcile"]["state"] == "done",
        )
        .await;
    s3::assert_index_matches_s3(&stack).await;
}
