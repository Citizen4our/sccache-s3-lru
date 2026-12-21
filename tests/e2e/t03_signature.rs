use crate::support::s3;
use crate::support::stack::{Options, Stack};

#[tokio::test]
#[ignore = "needs Docker; run with `just e2e`"]
async fn e03_a_wrong_secret_is_rejected_by_seaweed_and_leaves_no_row() {
    let stack = Stack::start(Options::default()).await;
    stack.admin().wait_reconciled().await;

    let forged = stack.proxy_client_with_secret("not-the-secret");
    let result = forged
        .put_object()
        .bucket(s3::BUCKET)
        .key("sccache/forged")
        .body(b"x".to_vec().into())
        .send()
        .await;
    let text = format!("{:?}", result.expect_err("a forged signature must fail"));
    assert!(
        text.contains("SignatureDoesNotMatch") || text.contains("403"),
        "unexpected error: {text}"
    );

    let status = stack.admin().status().await;
    assert_eq!(status["objects"], 0);
    assert_eq!(s3::get(&stack.seaweed_s3(), "sccache/forged").await, None);

    s3::put(&stack.proxy_s3(), "sccache/real", b"ok".to_vec()).await;
    assert_eq!(stack.admin().status().await["objects"], 1);
}
