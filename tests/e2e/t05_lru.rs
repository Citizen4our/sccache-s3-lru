use std::time::Duration;

use crate::support::s3;
use crate::support::stack::{Options, Stack};

fn kib(count: usize) -> Vec<u8> {
    vec![7u8; count * 1024]
}

#[tokio::test]
#[ignore = "needs Docker; run with `just e2e`"]
async fn e05_hit_moves_an_object_to_the_back_of_the_queue() {
    let stack = Stack::start(Options {
        high: Some("10KiB".into()),
        low: Some("6KiB".into()),
        interval: Some("3600s".into()),
        ..Options::default()
    })
    .await;
    let admin = stack.admin();
    admin.wait_reconciled().await;
    let proxy = stack.proxy_s3();
    let direct = stack.seaweed_s3();

    for n in 0..10 {
        s3::put(&proxy, &format!("sccache/k{n:02}"), kib(1)).await;
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
    assert_eq!(s3::get(&proxy, "sccache/k00").await, Some(kib(1)));

    s3::put(&proxy, "sccache/k10", kib(1)).await;

    let status = admin
        .wait_status(
            "eviction down to the low watermark",
            Duration::from_secs(30),
            |status| {
                status["total_bytes"]
                    .as_u64()
                    .is_some_and(|bytes| bytes <= 6144)
            },
        )
        .await;
    assert_eq!(status["counters"]["evicted_objects"], 5);

    for n in [0, 6, 7, 8, 9, 10] {
        let key = format!("sccache/k{n:02}");
        assert!(
            s3::head_len(&direct, &key).await.is_some(),
            "{key} should survive"
        );
    }
    for n in 1..=5 {
        let key = format!("sccache/k{n:02}");
        assert_eq!(
            s3::head_len(&direct, &key).await,
            None,
            "{key} should be evicted"
        );
    }
    s3::assert_index_matches_s3(&stack).await;
}

#[tokio::test]
#[ignore = "needs Docker; run with `just e2e`"]
async fn e06_a_miss_changes_nothing() {
    let stack = Stack::start(Options::default()).await;
    let admin = stack.admin();
    admin.wait_reconciled().await;
    let proxy = stack.proxy_s3();

    assert_eq!(s3::get(&proxy, "sccache/missing").await, None);

    let status = admin.status().await;
    assert_eq!(status["counters"]["touches"], 0);
    assert_eq!(status["objects"], 0);
    s3::assert_index_matches_s3(&stack).await;
}

#[tokio::test]
#[ignore = "needs Docker; run with `just e2e`"]
async fn e07_an_overwrite_replaces_the_size() {
    let stack = Stack::start(Options::default()).await;
    let admin = stack.admin();
    admin.wait_reconciled().await;
    let proxy = stack.proxy_s3();

    s3::put(&proxy, "sccache/k", kib(3)).await;
    s3::put(&proxy, "sccache/k", kib(1)).await;

    let status = admin.status().await;
    assert_eq!(status["objects"], 1);
    assert_eq!(status["total_bytes"], 1024);
    s3::assert_index_matches_s3(&stack).await;
}

#[tokio::test]
#[ignore = "needs Docker; run with `just e2e`"]
async fn e17_manual_evict_to_zero_empties_the_bucket() {
    let stack = Stack::start(Options::default()).await;
    let admin = stack.admin();
    admin.wait_reconciled().await;
    let proxy = stack.proxy_s3();

    for n in 0..20 {
        s3::put(&proxy, &format!("sccache/o{n:02}"), kib(1)).await;
    }

    let stats = admin.evict(0).await;
    assert_eq!(stats["deleted_objects"], 20);
    assert_eq!(stats["errors"], 0);
    assert!(s3::list_all(&stack.seaweed_s3()).await.is_empty());
    assert_eq!(admin.status().await["total_bytes"], 0);
    s3::assert_index_matches_s3(&stack).await;
}
