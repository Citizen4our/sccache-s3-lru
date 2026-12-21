use std::io::Write as _;

use aws_sdk_s3::primitives::ByteStream;

use crate::support::s3;
use crate::support::stack::{Options, Stack};

const MIB: u64 = 1024 * 1024;

#[tokio::test]
#[ignore = "needs Docker; run with `just e2e`"]
async fn e04_a_64_mib_put_is_not_buffered_in_the_proxy() {
    let stack = Stack::start(Options::default()).await;
    let admin = stack.admin();
    admin.wait_reconciled().await;

    let mut file = tempfile::NamedTempFile::new().expect("temp file");
    let block = vec![0xAB_u8; MIB as usize];
    for _ in 0..64 {
        file.write_all(&block).expect("write block");
    }
    file.flush().expect("flush");

    let body = ByteStream::from_path(file.path())
        .await
        .expect("open stream");
    stack
        .proxy_s3()
        .put_object()
        .bucket(s3::BUCKET)
        .key("sccache/big")
        .body(body)
        .send()
        .await
        .expect("large PUT");

    assert_eq!(
        s3::head_len(&stack.seaweed_s3(), "sccache/big").await,
        Some(64 * MIB)
    );
    let status = admin.status().await;
    assert_eq!(status["total_bytes"], 64 * MIB);
    assert_eq!(status["objects"], 1);

    let peak_kib = status["peak_rss_kib"]
        .as_u64()
        .expect("peak RSS is reported on Linux");
    assert!(
        peak_kib < 48 * 1024,
        "peak RSS {peak_kib} KiB suggests the body was buffered"
    );
}
