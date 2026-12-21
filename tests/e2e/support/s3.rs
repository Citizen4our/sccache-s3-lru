use std::time::Duration;

use aws_sdk_s3::Client;
use aws_sdk_s3::config::{BehaviorVersion, Credentials, Region, RequestChecksumCalculation};

use super::stack::Stack;
use super::wait_until;

pub const BUCKET: &str = "sccache";

pub fn client(endpoint: &str, access_key: &str, secret_key: &str) -> Client {
    let credentials = Credentials::new(access_key, secret_key, None, None, "e2e");
    let config = aws_sdk_s3::Config::builder()
        .behavior_version(BehaviorVersion::latest())
        .region(Region::new("us-east-1"))
        .endpoint_url(endpoint)
        .force_path_style(true)
        .credentials_provider(credentials)
        .request_checksum_calculation(RequestChecksumCalculation::WhenRequired)
        .build();
    Client::from_conf(config)
}

pub async fn put(client: &Client, key: &str, body: Vec<u8>) {
    client
        .put_object()
        .bucket(BUCKET)
        .key(key)
        .body(body.into())
        .send()
        .await
        .unwrap_or_else(|err| panic!("put {key}: {err:?}"));
}

pub async fn get(client: &Client, key: &str) -> Option<Vec<u8>> {
    match client.get_object().bucket(BUCKET).key(key).send().await {
        Ok(output) => Some(
            output
                .body
                .collect()
                .await
                .expect("read body")
                .into_bytes()
                .to_vec(),
        ),
        Err(err)
            if err
                .as_service_error()
                .is_some_and(|inner| inner.is_no_such_key()) =>
        {
            None
        }
        Err(err) => panic!("get {key}: {err:?}"),
    }
}

pub async fn head_len(client: &Client, key: &str) -> Option<u64> {
    match client.head_object().bucket(BUCKET).key(key).send().await {
        Ok(output) => {
            Some(u64::try_from(output.content_length().unwrap_or_default()).unwrap_or_default())
        }
        Err(err)
            if err
                .as_service_error()
                .is_some_and(|inner| inner.is_not_found()) =>
        {
            None
        }
        Err(err) => panic!("head {key}: {err:?}"),
    }
}

pub async fn delete(client: &Client, key: &str) {
    client
        .delete_object()
        .bucket(BUCKET)
        .key(key)
        .send()
        .await
        .unwrap_or_else(|err| panic!("delete {key}: {err:?}"));
}

/// Lists every object in the bucket as `(key, size)`, sorted by key.
pub async fn list_all(client: &Client) -> Vec<(String, u64)> {
    let mut pages = client
        .list_objects_v2()
        .bucket(BUCKET)
        .into_paginator()
        .send();
    let mut found = Vec::new();
    while let Some(page) = pages.try_next().await.expect("list page") {
        for object in page.contents() {
            found.push((
                object.key().unwrap_or_default().to_owned(),
                u64::try_from(object.size().unwrap_or_default()).unwrap_or_default(),
            ));
        }
    }
    found.sort();
    found
}

/// Checks that the S3 listing from SeaweedFS equals the proxy totals.
pub async fn assert_index_matches_s3(stack: &Stack) {
    let seaweed = stack.seaweed_s3();
    let admin = stack.admin();
    wait_until(
        "index to match the S3 listing",
        Duration::from_secs(30),
        || async {
            let listed = list_all(&seaweed).await;
            let bytes: u64 = listed.iter().map(|(_, size)| size).sum();
            let status = admin.status().await;
            let same = status["objects"].as_u64() == Some(listed.len() as u64)
                && status["total_bytes"].as_u64() == Some(bytes)
                && status["index_consistent"] == true;
            same.then_some(())
        },
    )
    .await;
}
