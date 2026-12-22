//! In-process proxy and admin integration tests.

use std::collections::{HashMap, HashSet};
use std::io;
use std::net::SocketAddr;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Mutex};
use std::time::Duration;

use axum::Router;
use axum::body::{Body, to_bytes};
use axum::extract::{Request, State};
use axum::http::{Method, StatusCode};
use axum::response::{IntoResponse, Response};
use bytes::Bytes;
use clap::Parser;
use futures_util::TryStreamExt as _;
use sccache_s3_lru::config::{Config, ValidatedConfig};
use sccache_s3_lru::index::Index;
use sccache_s3_lru::state::AppState;
use sccache_s3_lru::testing::MockFiler;

#[derive(Clone, Debug)]
struct Seen {
    method: Method,
    path: String,
    host: Option<String>,
    content_length: Option<String>,
}

/// Minimal S3-like upstream. It stores whole bodies, or only counts them when `discard` is set.
#[derive(Default)]
struct MockS3 {
    objects: Mutex<HashMap<String, Bytes>>,
    seen: Mutex<Vec<Seen>>,
    counted: AtomicU64,
    discard: std::sync::atomic::AtomicBool,
    forced_status: Mutex<Option<u16>>,
}

async fn upstream_handler(State(s3): State<Arc<MockS3>>, request: Request) -> Response {
    let (parts, body) = request.into_parts();
    let header = |name: &str| {
        parts
            .headers
            .get(name)
            .and_then(|v| v.to_str().ok())
            .map(str::to_owned)
    };
    s3.seen.lock().unwrap().push(Seen {
        method: parts.method.clone(),
        path: parts.uri.path().to_owned(),
        host: header("host"),
        content_length: header("content-length"),
    });
    if let Some(code) = *s3.forced_status.lock().unwrap() {
        return StatusCode::from_u16(code).unwrap().into_response();
    }
    let key = parts.uri.path().to_owned();
    match parts.method {
        Method::PUT => {
            if s3.discard.load(Ordering::SeqCst) {
                let mut stream = body.into_data_stream();
                while let Some(chunk) = stream.try_next().await.unwrap() {
                    s3.counted.fetch_add(chunk.len() as u64, Ordering::SeqCst);
                }
            } else {
                let bytes = to_bytes(body, usize::MAX).await.unwrap();
                s3.counted.fetch_add(bytes.len() as u64, Ordering::SeqCst);
                s3.objects.lock().unwrap().insert(key, bytes);
            }
            ([("etag", "\"abc\""), ("x-amz-request-id", "req-1")], "").into_response()
        }
        Method::GET | Method::HEAD => match s3.objects.lock().unwrap().get(&key) {
            Some(bytes) if parts.method == Method::GET => {
                ([("etag", "\"abc\"")], bytes.clone()).into_response()
            }
            Some(bytes) => {
                ([("content-length", bytes.len().to_string())], Body::empty()).into_response()
            }
            None => StatusCode::NOT_FOUND.into_response(),
        },
        Method::DELETE => {
            s3.objects.lock().unwrap().remove(&key);
            StatusCode::NO_CONTENT.into_response()
        }
        _ => StatusCode::METHOD_NOT_ALLOWED.into_response(),
    }
}

struct Harness {
    proxy: SocketAddr,
    s3: Arc<MockS3>,
    state: Arc<AppState>,
    http: reqwest::Client,
}

impl Harness {
    async fn start(high: u64) -> Self {
        let s3 = Arc::new(MockS3::default());
        let app = Router::new()
            .fallback(upstream_handler)
            .with_state(Arc::clone(&s3));
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let upstream = listener.local_addr().unwrap();
        tokio::spawn(async move { axum::serve(listener, app).await.unwrap() });
        Self::start_with(s3, &format!("http://{upstream}"), high).await
    }

    async fn start_with(s3: Arc<MockS3>, upstream_url: &str, high: u64) -> Self {
        let config = Config::parse_from([
            "sccache-s3-lru",
            "--upstream",
            upstream_url,
            "--filer",
            "http://127.0.0.1:1",
            "--bucket",
            "sccache",
            "--high",
            &high.to_string(),
            "--low",
            "1",
        ]);
        let config = ValidatedConfig::try_from(config).unwrap();
        let state = AppState::new(config, Index::open_in_memory().unwrap()).unwrap();
        let app = Router::new()
            .fallback(sccache_s3_lru::proxy::forward)
            .with_state(Arc::clone(&state));
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let proxy = listener.local_addr().unwrap();
        tokio::spawn(async move { axum::serve(listener, app).await.unwrap() });
        Self {
            proxy,
            s3,
            state,
            http: reqwest::Client::new(),
        }
    }

    fn url(&self, path: &str) -> String {
        format!("http://{}{path}", self.proxy)
    }

    fn last_seen(&self) -> Seen {
        self.s3
            .seen
            .lock()
            .unwrap()
            .last()
            .cloned()
            .expect("upstream saw a request")
    }

    async fn last_access(&self) -> i64 {
        self.state.index().oldest(1, &HashSet::new()).await.unwrap()[0].last_access
    }
}

#[tokio::test]
async fn host_header_is_preserved() {
    let h = Harness::start(u64::MAX).await;
    let response = h
        .http
        .put(h.url("/sccache/k"))
        .header("host", "proxy.test:8333")
        .body("data")
        .send()
        .await
        .unwrap();
    assert_eq!(response.status(), 200);
    let seen = h.last_seen();
    assert_eq!(seen.host.as_deref(), Some("proxy.test:8333"));
    assert_eq!(seen.method, Method::PUT);
    assert_eq!(seen.path, "/sccache/k");
}

#[tokio::test]
async fn put_keeps_content_length_and_body() {
    let h = Harness::start(u64::MAX).await;
    h.http
        .put(h.url("/sccache/k"))
        .body("hello world")
        .send()
        .await
        .unwrap();
    assert_eq!(h.last_seen().content_length.as_deref(), Some("11"));
    assert_eq!(
        h.s3.objects.lock().unwrap()["/sccache/k"],
        Bytes::from_static(b"hello world")
    );
}

#[tokio::test]
async fn put_records_size_and_a_hit_touches() {
    let h = Harness::start(u64::MAX).await;
    h.http
        .put(h.url("/sccache/k"))
        .body("12345")
        .send()
        .await
        .unwrap();
    assert_eq!(
        (
            h.state.index().total_bytes().await,
            h.state.index().object_count().await
        ),
        (5, 1)
    );
    let after_put = h.last_access().await;

    tokio::time::sleep(Duration::from_millis(5)).await;
    let got = h.http.get(h.url("/sccache/k")).send().await.unwrap();
    assert_eq!(got.bytes().await.unwrap(), "12345");
    assert!(h.last_access().await > after_put);
}

#[tokio::test]
async fn a_miss_does_not_touch_or_add() {
    let h = Harness::start(u64::MAX).await;
    let response = h.http.get(h.url("/sccache/missing")).send().await.unwrap();
    assert_eq!(response.status(), 404);
    assert_eq!(h.state.index().object_count().await, 0);
}

#[tokio::test]
async fn head_hit_touches() {
    let h = Harness::start(u64::MAX).await;
    h.http
        .put(h.url("/sccache/k"))
        .body("1")
        .send()
        .await
        .unwrap();
    let after_put = h.last_access().await;
    tokio::time::sleep(Duration::from_millis(5)).await;
    let head = h.http.head(h.url("/sccache/k")).send().await.unwrap();
    assert_eq!(head.status(), 200);
    assert_eq!(head.headers()["content-length"], "1");
    assert!(h.last_access().await > after_put);
}

#[tokio::test]
async fn delete_removes_the_row() {
    let h = Harness::start(u64::MAX).await;
    h.http
        .put(h.url("/sccache/k"))
        .body("123")
        .send()
        .await
        .unwrap();
    let response = h.http.delete(h.url("/sccache/k")).send().await.unwrap();
    assert_eq!(response.status(), 204);
    assert_eq!(
        (
            h.state.index().total_bytes().await,
            h.state.index().object_count().await
        ),
        (0, 0)
    );
}

#[tokio::test]
async fn other_buckets_pass_through_untracked() {
    let h = Harness::start(u64::MAX).await;
    h.http
        .put(h.url("/other/k"))
        .body("123")
        .send()
        .await
        .unwrap();
    assert_eq!(h.s3.objects.lock().unwrap().len(), 1);
    assert_eq!(h.state.index().object_count().await, 0);
}

#[tokio::test]
async fn requests_with_a_query_string_are_not_tracked() {
    let h = Harness::start(u64::MAX).await;
    h.http
        .put(h.url("/sccache/k?partNumber=1&uploadId=u"))
        .body("123")
        .send()
        .await
        .unwrap();
    assert_eq!(h.state.index().object_count().await, 0);
}

#[tokio::test]
async fn the_aws_sdk_x_id_query_is_tracked() {
    let h = Harness::start(u64::MAX).await;
    let put = h
        .http
        .put(h.url("/sccache/k?x-id=PutObject"))
        .body("123")
        .send()
        .await
        .unwrap();
    assert_eq!(put.status(), 200);
    assert_eq!(h.state.index().object_count().await, 1);

    let mixed = h
        .http
        .put(h.url("/sccache/m?x-id=PutObject&partNumber=1"))
        .body("1")
        .send()
        .await
        .unwrap();
    assert_eq!(mixed.status(), 200);
    assert_eq!(h.state.index().object_count().await, 1);
}

#[tokio::test]
async fn decoded_content_length_without_aws_chunked_uses_streamed_size() {
    let h = Harness::start(u64::MAX).await;
    h.http
        .put(h.url("/sccache/k"))
        .header("x-amz-decoded-content-length", "3")
        .body("0123456789")
        .send()
        .await
        .unwrap();

    assert_eq!(h.state.index().total_bytes().await, 10);
}

#[tokio::test]
async fn aws_chunked_decoded_content_length_wins() {
    let h = Harness::start(u64::MAX).await;
    h.http
        .put(h.url("/sccache/k"))
        .header("content-encoding", "aws-chunked")
        .header("x-amz-decoded-content-length", "3")
        .body("0123456789")
        .send()
        .await
        .unwrap();

    assert_eq!(h.state.index().total_bytes().await, 3);
}

#[tokio::test]
async fn aws_chunked_decoded_content_length_is_clamped_to_streamed() {
    let h = Harness::start(u64::MAX).await;
    h.http
        .put(h.url("/sccache/k"))
        .header("content-encoding", "gzip, aws-chunked")
        .header("x-amz-decoded-content-length", "100")
        .body("0123456789")
        .send()
        .await
        .unwrap();

    assert_eq!(h.state.index().total_bytes().await, 10);
}

#[tokio::test]
async fn an_overwrite_replaces_the_size() {
    let h = Harness::start(u64::MAX).await;
    h.http
        .put(h.url("/sccache/k"))
        .body("1234567890")
        .send()
        .await
        .unwrap();
    h.http
        .put(h.url("/sccache/k"))
        .body("123")
        .send()
        .await
        .unwrap();
    assert_eq!(
        (
            h.state.index().total_bytes().await,
            h.state.index().object_count().await
        ),
        (3, 1)
    );
}

#[tokio::test]
async fn upstream_errors_pass_through_and_are_not_recorded() {
    let h = Harness::start(u64::MAX).await;
    *h.s3.forced_status.lock().unwrap() = Some(500);
    let response = h
        .http
        .put(h.url("/sccache/k"))
        .body("123")
        .send()
        .await
        .unwrap();
    assert_eq!(response.status(), 500);
    assert_eq!(h.state.index().object_count().await, 0);
}

#[tokio::test]
async fn an_unreachable_upstream_gives_502_and_no_row() {
    let h = Harness::start_with(Arc::new(MockS3::default()), "http://127.0.0.1:1", u64::MAX).await;
    let response = h
        .http
        .put(h.url("/sccache/k"))
        .body("123")
        .send()
        .await
        .unwrap();
    assert_eq!(response.status(), 502);
    assert_eq!(h.state.index().object_count().await, 0);
}

#[derive(Clone, Default)]
struct LogBuffer(Arc<Mutex<Vec<u8>>>);

impl io::Write for LogBuffer {
    fn write(&mut self, buf: &[u8]) -> io::Result<usize> {
        self.0.lock().unwrap().extend_from_slice(buf);
        Ok(buf.len())
    }

    fn flush(&mut self) -> io::Result<()> {
        Ok(())
    }
}

#[tokio::test]
async fn upstream_failure_log_omits_query_string() {
    let h = Harness::start_with(Arc::new(MockS3::default()), "http://127.0.0.1:1", u64::MAX).await;
    let buffer = LogBuffer::default();
    let writer = buffer.clone();
    let subscriber = tracing_subscriber::fmt()
        .with_max_level(tracing::Level::WARN)
        .with_ansi(false)
        .with_writer(move || writer.clone())
        .finish();
    let guard = tracing::subscriber::set_default(subscriber);
    let response = h
        .http
        .put(h.url("/sccache/k?X-Amz-Signature=secret&X-Amz-Credential=abc"))
        .body("123")
        .send()
        .await
        .unwrap();

    assert_eq!(response.status(), 502);
    drop(guard);
    let logs = String::from_utf8(buffer.0.lock().unwrap().clone()).unwrap();
    assert!(logs.contains("Upstream request failed"), "{logs}");
    assert!(!logs.contains("secret"), "{logs}");
    assert!(!logs.contains("X-Amz-Credential"), "{logs}");
}

#[tokio::test]
async fn response_headers_pass_through() {
    let h = Harness::start(u64::MAX).await;
    let response = h
        .http
        .put(h.url("/sccache/k"))
        .body("1")
        .send()
        .await
        .unwrap();
    assert_eq!(response.headers()["etag"], "\"abc\"");
    assert_eq!(response.headers()["x-amz-request-id"], "req-1");
}

#[tokio::test]
async fn a_put_over_the_high_watermark_wakes_the_evictor() {
    let h = Harness::start(10).await;
    let (stop, stopped) = tokio::sync::oneshot::channel::<()>();
    let evictor = Arc::clone(h.state.evictor());
    let task = tokio::spawn(evictor.run(async move {
        _ = stopped.await;
    }));

    h.http
        .put(h.url("/sccache/k"))
        .body("0123456789ABCDEF")
        .send()
        .await
        .unwrap();
    let status_url = admin_url(&h.state, "/status").await;
    tokio::time::timeout(Duration::from_secs(5), async {
        loop {
            let status: serde_json::Value = h
                .http
                .get(&status_url)
                .send()
                .await
                .unwrap()
                .json()
                .await
                .unwrap();
            if status["counters"]["evict_errors"]
                .as_u64()
                .is_some_and(|count| count >= 1)
            {
                break;
            }
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    })
    .await
    .expect("evictor woke and ran a pass against the unreachable filer");

    _ = stop.send(());
    task.await.unwrap();
}

#[tokio::test]
async fn a_large_put_streams_through_with_the_exact_size() {
    let h = Harness::start(u64::MAX).await;
    h.s3.discard.store(true, Ordering::SeqCst);
    let chunk = Bytes::from(vec![7u8; 1024 * 1024]);
    let total = 32_u64;
    let stream =
        futures_util::stream::iter((0..total).map(move |_| Ok::<_, std::io::Error>(chunk.clone())));
    let response = h
        .http
        .put(h.url("/sccache/big"))
        .header("content-length", total * 1024 * 1024)
        .body(reqwest::Body::wrap_stream(stream))
        .send()
        .await
        .unwrap();
    assert_eq!(response.status(), 200);
    assert_eq!(h.s3.counted.load(Ordering::SeqCst), total * 1024 * 1024);
    assert_eq!(h.state.index().total_bytes().await, total * 1024 * 1024);
}

async fn admin_url(state: &Arc<AppState>, path: &str) -> String {
    let app = sccache_s3_lru::admin::router(Arc::clone(state));
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    tokio::spawn(async move { axum::serve(listener, app).await.unwrap() });
    format!("http://{addr}{path}")
}

#[tokio::test]
async fn status_reports_totals_counters_and_consistency() {
    let h = Harness::start(u64::MAX).await;
    h.http
        .put(h.url("/sccache/a"))
        .body("1234")
        .send()
        .await
        .unwrap();
    h.http.get(h.url("/sccache/a")).send().await.unwrap();

    let status: serde_json::Value = h
        .http
        .get(admin_url(&h.state, "/status").await)
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    assert_eq!(status["total_bytes"], 4);
    assert_eq!(status["objects"], 1);
    assert_eq!(status["index_consistent"], true);
    assert_eq!(status["counters"]["puts"], 1);
    assert_eq!(status["counters"]["touches"], 1);
    assert_eq!(status["reconcile"]["state"], "pending");
}

#[tokio::test]
async fn healthz_answers_ok() {
    let h = Harness::start(u64::MAX).await;
    let response = h
        .http
        .get(admin_url(&h.state, "/healthz").await)
        .send()
        .await
        .unwrap();
    assert_eq!(response.status(), 200);
}

#[tokio::test]
async fn evict_endpoint_deletes_the_oldest_through_the_filer() {
    let filer = Arc::new(MockFiler::default());
    let filer_addr = filer.spawn().await;

    let s3 = Arc::new(MockS3::default());
    let app = Router::new()
        .fallback(upstream_handler)
        .with_state(Arc::clone(&s3));
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let upstream = listener.local_addr().unwrap();
    tokio::spawn(async move { axum::serve(listener, app).await.unwrap() });

    let config = Config::parse_from([
        "sccache-s3-lru",
        "--upstream",
        &format!("http://{upstream}"),
        "--filer",
        &format!("http://{filer_addr}"),
        "--bucket",
        "sccache",
    ]);
    let config = ValidatedConfig::try_from(config).unwrap();
    let state = AppState::new(config, Index::open_in_memory().unwrap()).unwrap();
    let proxy_app = Router::new()
        .fallback(sccache_s3_lru::proxy::forward)
        .with_state(Arc::clone(&state));
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let proxy = listener.local_addr().unwrap();
    tokio::spawn(async move { axum::serve(listener, proxy_app).await.unwrap() });

    let http = reqwest::Client::new();
    for name in ["k1", "k2", "k3"] {
        http.put(format!("http://{proxy}/sccache/{name}"))
            .body(vec![0u8; 100])
            .send()
            .await
            .unwrap();
        tokio::time::sleep(Duration::from_millis(2)).await;
    }

    let stats: serde_json::Value = http
        .post(admin_url(&state, "/evict?target_bytes=100").await)
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    assert_eq!(stats["deleted_objects"], 2);
    assert_eq!(filer.deletes.lock().unwrap().as_slice(), ["k1", "k2"]);
    assert_eq!(state.index().total_bytes().await, 100);
}
