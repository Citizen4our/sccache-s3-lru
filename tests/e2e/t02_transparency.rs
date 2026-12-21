use crate::support::s3;
use crate::support::stack::{Options, Stack};

fn pattern(len: usize) -> Vec<u8> {
    (0..len).map(|n| u8::try_from(n % 251).unwrap()).collect()
}

#[tokio::test]
#[ignore = "needs Docker; run with `just e2e`"]
async fn e02_objects_read_through_the_proxy_equal_objects_read_directly() {
    let stack = Stack::start(Options::default()).await;
    stack.admin().wait_reconciled().await;
    let proxy = stack.proxy_s3();
    let direct = stack.seaweed_s3();

    let sizes = [0_usize, 1, 1024, 300 * 1024, 5 * 1024 * 1024];
    for size in sizes {
        s3::put(&proxy, &format!("sccache/t/{size}"), pattern(size)).await;
    }

    for size in sizes {
        let key = format!("sccache/t/{size}");
        let via_proxy = s3::get(&proxy, &key).await.expect("object exists");
        let direct_read = s3::get(&direct, &key).await.expect("object exists");
        assert_eq!(via_proxy, pattern(size), "proxy body for {size}");
        assert_eq!(direct_read, pattern(size), "direct body for {size}");
        assert_eq!(
            s3::head_len(&proxy, &key).await,
            Some(size as u64),
            "HEAD length for {size}"
        );
    }

    assert_eq!(
        s3::list_all(&proxy).await,
        s3::list_all(&direct).await,
        "listings are equal"
    );
    assert_eq!(s3::get(&proxy, "sccache/t/missing").await, None);

    s3::delete(&proxy, "sccache/t/1024").await;
    assert_eq!(s3::get(&direct, "sccache/t/1024").await, None);
    assert_eq!(s3::head_len(&proxy, "sccache/t/1024").await, None);

    let status = stack.admin().status().await;
    assert_eq!(status["objects"], 4);
    s3::assert_index_matches_s3(&stack).await;
}

#[tokio::test]
#[ignore = "needs Docker; run with `just e2e`"]
async fn e02b_a_bucket_level_call_and_another_bucket_pass_through_untracked() {
    let stack = Stack::start(Options::default()).await;
    stack.admin().wait_reconciled().await;
    let proxy = stack.proxy_s3();

    proxy
        .create_bucket()
        .bucket("other")
        .send()
        .await
        .expect("create other bucket via the proxy");
    proxy
        .put_object()
        .bucket("other")
        .key("x")
        .body(vec![1_u8, 2, 3].into())
        .send()
        .await
        .expect("put into the other bucket");

    let status = stack.admin().status().await;
    assert_eq!(status["objects"], 0, "other buckets are not tracked");
    let listed = proxy
        .list_objects_v2()
        .bucket("other")
        .send()
        .await
        .expect("list other");
    assert_eq!(listed.contents().len(), 1);
}
