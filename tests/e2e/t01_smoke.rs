use crate::support::s3;
use crate::support::stack::{Options, Stack};

#[tokio::test]
#[ignore = "needs Docker; run with `just e2e`"]
async fn e01_stack_boots_and_the_proxy_tracks_a_put() {
    let stack = Stack::start(Options::default()).await;
    let admin = stack.admin();
    admin.wait_reconciled().await;

    let proxy = stack.proxy_s3();
    s3::put(&proxy, "sccache/k/1", b"hello".to_vec()).await;

    assert_eq!(
        s3::get(&proxy, "sccache/k/1").await,
        Some(b"hello".to_vec())
    );
    assert_eq!(
        s3::get(&stack.seaweed_s3(), "sccache/k/1").await,
        Some(b"hello".to_vec())
    );

    let status = admin.status().await;
    assert_eq!(status["objects"], 1);
    assert_eq!(status["total_bytes"], 5);
    assert_eq!(status["index_consistent"], true);
    assert_eq!(status["counters"]["puts"], 1);
    s3::assert_index_matches_s3(&stack).await;
}
