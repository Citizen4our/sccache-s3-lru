//! Streaming S3 reverse proxy that observes object traffic.

use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering};

use axum::body::Body;
use axum::extract::{Request, State};
use axum::http::{HeaderMap, Method, StatusCode};
use axum::response::{IntoResponse, Response};
use futures_util::TryStreamExt as _;
use tracing as log;

use crate::index::{IndexError, now_ns};
use crate::key::ObjectKey;
use crate::state::AppState;

const HOP_BY_HOP: [&str; 8] = [
    "connection",
    "keep-alive",
    "proxy-authenticate",
    "proxy-authorization",
    "te",
    "trailer",
    "transfer-encoding",
    "upgrade",
];

fn forwardable(headers: &HeaderMap) -> HeaderMap {
    let mut kept = headers.clone();
    for name in HOP_BY_HOP {
        kept.remove(name);
    }
    kept
}

/// Checks whether a query string is absent or only carries AWS SDK `x-id` operation markers.
///
/// AWS SDKs add a bare `x-id=<Operation>` parameter to every call. It carries no routing meaning.
fn has_no_operation_query(query: Option<&str>) -> bool {
    query.is_none_or(|query| {
        query.is_empty()
            || query
                .split('&')
                .all(|pair| pair.split_once('=').is_some_and(|(name, _)| name == "x-id"))
    })
}

/// Returns the object size of a `PUT`.
///
/// Uses `x-amz-decoded-content-length` only for `aws-chunked` requests, clamped to the streamed
/// byte count. Other requests use the streamed byte count.
pub fn put_size(headers: &HeaderMap, streamed: u64) -> u64 {
    let aws_chunked = headers
        .get("content-encoding")
        .and_then(|value| value.to_str().ok())
        .is_some_and(|value| {
            value
                .split(',')
                .any(|encoding| encoding.trim().eq_ignore_ascii_case("aws-chunked"))
        });
    if !aws_chunked {
        return streamed;
    }
    headers
        .get("x-amz-decoded-content-length")
        .and_then(|value| value.to_str().ok())
        .and_then(|value| value.parse::<u64>().ok())
        .map_or(streamed, |decoded| decoded.min(streamed))
}

/// Forwards one request to SeaweedFS and tracks the index mutation.
pub async fn forward(State(state): State<Arc<AppState>>, request: Request) -> Response {
    let (parts, body) = request.into_parts();
    let path = parts.uri.path().to_owned();
    let path_and_query = parts
        .uri
        .path_and_query()
        .map_or("/", |value| value.as_str());
    let url = format!("{}{path_and_query}", state.upstream());
    let trackable_key = (has_no_operation_query(parts.uri.query())
        && !parts.headers.contains_key("x-amz-copy-source"))
    .then(|| ObjectKey::try_from((parts.uri.path(), state.config().bucket.as_str())).ok())
    .flatten();
    let _key_guard = match &trackable_key {
        Some(key) if [Method::PUT, Method::DELETE].contains(&parts.method) => {
            Some(state.index().lock_key(&key.id()).await)
        }
        _ => None,
    };

    let streamed = Arc::new(AtomicU64::new(0));
    let mut builder = state
        .http()
        .request(parts.method.clone(), &url)
        .headers(forwardable(&parts.headers));
    if matches!(parts.method, Method::PUT | Method::POST | Method::PATCH) {
        let counter = Arc::clone(&streamed);
        let stream = body.into_data_stream().inspect_ok(move |chunk| {
            counter.fetch_add(chunk.len() as u64, Ordering::Relaxed);
        });
        builder = builder.body(reqwest::Body::wrap_stream(stream));
    }

    let upstream = match builder.send().await {
        Ok(upstream) => upstream,
        Err(e) => {
            let e = e.without_url();
            log::warn!(path = %path, "Upstream request failed: {e}");
            return (StatusCode::BAD_GATEWAY, "upstream unavailable").into_response();
        }
    };
    let status = upstream.status();

    if let Some(key) = &trackable_key {
        observe(
            &state,
            &parts.method,
            key,
            status,
            put_size(&parts.headers, streamed.load(Ordering::Relaxed)),
        )
        .await;
    }

    let mut headers = upstream.headers().clone();
    for name in HOP_BY_HOP {
        headers.remove(name);
    }
    let mut response = Response::new(Body::from_stream(upstream.bytes_stream()));
    *response.status_mut() = status;
    *response.headers_mut() = headers;
    response
}

async fn observe(
    state: &AppState,
    method: &Method,
    key: &ObjectKey,
    status: StatusCode,
    put_size: u64,
) {
    let id = key.id();
    let now = now_ns();
    let method = method.clone();
    let result: Result<Option<u64>, IndexError> = match method {
        Method::PUT if status.is_success() => {
            state.metrics().inc_put();
            match state.index().record_put(&id, put_size, now).await {
                Ok(()) => Ok(Some(state.index().total_bytes().await)),
                Err(e) => Err(e),
            }
        }
        Method::GET | Method::HEAD if status == StatusCode::OK => {
            state.metrics().inc_touch();
            state.index().touch(&id, now).await.map(|_| None)
        }
        Method::DELETE if status.is_success() => {
            state.metrics().inc_remove();
            state.index().remove(&id).await.map(|_| None)
        }
        _ => Ok(None),
    };
    match result {
        Ok(Some(total)) => state.evictor().wake_if_over_high(total),
        Ok(None) => {}
        Err(e) => log::error!(id = %id, "Index update failed: {e}"),
    }
}
