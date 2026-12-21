use std::time::Duration;

use crate::support::s3;
use crate::support::stack::{Options, Stack};

fn kib(count: usize) -> Vec<u8> {
    vec![5u8; count * 1024]
}

#[tokio::test]
#[ignore = "needs Docker; run with `just e2e`"]
async fn e08_a_graceful_restart_keeps_the_queue() {
    let stack = Stack::start(Options::default()).await;
    let admin = stack.admin();
    admin.wait_reconciled().await;
    let proxy = stack.proxy_s3();
    let direct = stack.seaweed_s3();

    for name in ["a", "b", "c"] {
        s3::put(&proxy, &format!("sccache/{name}"), kib(1)).await;
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
    assert_eq!(s3::get(&proxy, "sccache/a").await, Some(kib(1)));

    stack.restart_proxy().await;
    admin.wait_reconciled().await;

    let status = admin.status().await;
    assert_eq!(status["objects"], 3);
    assert_eq!(status["total_bytes"], 3072);

    admin.evict(2048).await;
    assert_eq!(s3::head_len(&direct, "sccache/b").await, None);
    assert!(s3::head_len(&direct, "sccache/a").await.is_some());
    assert!(s3::head_len(&direct, "sccache/c").await.is_some());
    s3::assert_index_matches_s3(&stack).await;
}

#[tokio::test]
#[ignore = "needs Docker; run with `just e2e`"]
async fn e09_kill_minus_nine_keeps_committed_rows() {
    let stack = Stack::start(Options::default()).await;
    let admin = stack.admin();
    admin.wait_reconciled().await;
    let proxy = stack.proxy_s3();

    for n in 0..10 {
        s3::put(&proxy, &format!("sccache/k{n:02}"), kib(1)).await;
    }

    stack.kill_proxy();
    stack.start_proxy().await;
    let status = admin.wait_reconciled().await;

    assert_eq!(status["objects"], 10);
    assert_eq!(status["reconcile"]["added"], 0);
    assert_eq!(status["reconcile"]["pruned"], 0);
    s3::assert_index_matches_s3(&stack).await;
}

#[tokio::test]
#[ignore = "needs Docker; run with `just e2e`"]
async fn e18_reconcile_removes_ghost_rows() {
    let stack = Stack::start(Options::default()).await;
    let admin = stack.admin();
    admin.wait_reconciled().await;
    let proxy = stack.proxy_s3();
    let direct = stack.seaweed_s3();

    for n in 0..5 {
        s3::put(&proxy, &format!("sccache/k{n}"), kib(1)).await;
    }
    assert_eq!(admin.status().await["objects"], 5);

    s3::delete(&direct, "sccache/k1").await;
    s3::delete(&direct, "sccache/k3").await;
    assert_eq!(admin.status().await["objects"], 5);

    stack.restart_proxy().await;
    let status = admin.wait_reconciled().await;
    assert_eq!(status["objects"], 3);
    assert_eq!(status["reconcile"]["pruned"], 2);
    s3::assert_index_matches_s3(&stack).await;
}
