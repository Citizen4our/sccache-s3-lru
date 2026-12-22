use std::io::Write as _;
use std::time::Duration;

use aws_sdk_s3::primitives::ByteStream;

use crate::support::s3;
use crate::support::stack::{Options, Stack};

#[ignore = "needs Docker; run with `just e2e`"]
#[tokio::test]
async fn e11_two_hundred_parallel_requests_leave_a_consistent_index() {
    let stack = Stack::start(Options::default()).await;
    let admin = stack.admin();
    admin.wait_reconciled().await;
    let proxy = stack.proxy_s3();

    let mut puts = Vec::new();
    for n in 0..200 {
        let proxy = proxy.clone();
        puts.push(tokio::spawn(async move {
            let key = format!("sccache/p/{n}");
            let body = vec![u8::try_from(n % 251).unwrap(); 2048];
            s3::put(&proxy, &key, body.clone()).await;
            let got = s3::get(&proxy, &key).await.expect("object exists");
            assert_eq!(got, body, "body for {n}");
        }));
    }
    let mut misses = Vec::new();
    for n in 0..50 {
        let proxy = proxy.clone();
        misses.push(tokio::spawn(async move {
            assert_eq!(s3::get(&proxy, &format!("sccache/missing/{n}")).await, None);
        }));
    }
    for task in puts {
        task.await.expect("put task does not fail");
    }
    for task in misses {
        task.await.expect("miss task does not fail");
    }

    let status = admin.status().await;
    assert_eq!(status["index_consistent"], true);
    assert_eq!(status["objects"], 200);
    assert_eq!(status["total_bytes"], 200 * 2048);
    assert_eq!(status["counters"]["puts"], 200);
    assert_eq!(status["counters"]["touches"], 200);
    s3::assert_index_matches_s3(&stack).await;
}

#[ignore = "needs Docker; run with `just e2e`"]
#[tokio::test]
async fn e12_a_dead_backend_gives_502_and_the_proxy_recovers() {
    let stack = Stack::start(Options::default()).await;
    let admin = stack.admin();
    admin.wait_reconciled().await;
    let proxy = stack.proxy_s3();

    s3::put(&proxy, "sccache/first", vec![1u8; 1024]).await;

    stack.stop_seaweed();
    let response = reqwest::Client::new()
        .put(format!("{}/sccache/sccache/failed", stack.proxy_url()))
        .body(vec![2u8; 1024])
        .send()
        .await
        .expect("proxy answers");
    assert_eq!(response.status(), 502);
    assert_eq!(admin.status().await["objects"], 1);
    assert!(admin.healthz().await, "/healthz stays up");

    let evict = admin.evict(0).await;
    assert_eq!(evict["deleted_objects"], 0);
    assert!(evict["errors"].as_u64().expect("errors count") >= 1);
    assert_eq!(admin.status().await["objects"], 1);

    stack.start_seaweed().await;
    s3::put(&proxy, "sccache/second", vec![3u8; 1024]).await;
    let evict = admin.evict(0).await;
    assert_eq!(evict["deleted_objects"], 2);
    assert_eq!(admin.status().await["objects"], 0);
    s3::assert_index_matches_s3(&stack).await;
}

#[ignore = "needs Docker; run with `just e2e`"]
#[tokio::test]
async fn e16_killing_the_proxy_mid_upload_leaves_no_phantom_row() {
    let stack = Stack::start(Options::default()).await;
    let admin = stack.admin();
    admin.wait_reconciled().await;

    let mut file = tempfile::NamedTempFile::new().expect("temp file");
    let block = vec![0xCD_u8; 1024 * 1024];
    // 256 MiB stays in flight through `docker compose kill` on fast local disks.
    for _ in 0..256 {
        file.write_all(&block).expect("write block");
    }
    file.flush().expect("flush");

    let proxy = stack.proxy_s3();
    let path = file.path().to_path_buf();
    let upload = tokio::spawn(async move {
        let body = ByteStream::from_path(&path).await.expect("open stream");
        proxy
            .put_object()
            .bucket(s3::BUCKET)
            .key("sccache/partial")
            .body(body)
            .send()
            .await
    });

    tokio::time::sleep(Duration::from_millis(300)).await;
    assert_eq!(
        admin.status().await["counters"]["puts"],
        0,
        "upload has not finished"
    );
    assert!(!upload.is_finished(), "upload is still in flight");

    stack.kill_proxy();
    let result = upload.await.expect("upload task does not panic");
    assert!(result.is_err(), "upload must fail when the proxy is killed");

    stack.start_proxy().await;
    admin.wait_reconciled().await;
    s3::assert_index_matches_s3(&stack).await;
}
