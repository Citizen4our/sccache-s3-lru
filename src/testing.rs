//! Test doubles. They are part of the library so integration tests can use them.

use std::collections::{BTreeMap, HashSet};
use std::net::SocketAddr;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex};

use axum::Router;
use axum::extract::State;
use axum::http::{Method, StatusCode, Uri};
use axum::response::{IntoResponse, Response};
use serde_json::json;

use crate::backend::{Backend, BackendError, DeleteOutcome, ListedObject};
use crate::key::ObjectKey;

type DeleteHook = Box<dyn Fn(&ObjectKey) + Send + Sync>;

/// In-memory `Backend`. Fields are public so tests can arrange and inspect it.
#[derive(Default)]
pub struct FakeBackend {
    /// id -> (size, mtime_ns)
    pub objects: Mutex<BTreeMap<String, (u64, i64)>>,
    pub failing: Mutex<HashSet<String>>,
    pub deleted: Mutex<Vec<String>>,
    pub vacuums: Mutex<Vec<f64>>,
    pub on_delete: Mutex<Option<DeleteHook>>,
    pub report_already_gone: AtomicBool,
    pub fail_list: AtomicBool,
}

impl FakeBackend {
    pub fn with_objects(items: &[(&str, u64, i64)]) -> Self {
        let backend = Self::default();
        for (id, size, mtime) in items {
            backend
                .objects
                .lock()
                .unwrap()
                .insert((*id).to_owned(), (*size, *mtime));
        }
        backend
    }

    pub fn deleted_ids(&self) -> Vec<String> {
        self.deleted.lock().unwrap().clone()
    }
}

impl Backend for FakeBackend {
    async fn delete(&self, key: &ObjectKey) -> Result<DeleteOutcome, BackendError> {
        if let Some(hook) = self.on_delete.lock().unwrap().as_ref() {
            hook(key);
        }
        let id = key.id();
        if self.failing.lock().unwrap().contains(&id) {
            return Err(BackendError::Status {
                status: 500,
                what: id,
            });
        }
        self.deleted.lock().unwrap().push(id.clone());
        let existed = self.objects.lock().unwrap().remove(&id).is_some();
        if existed && !self.report_already_gone.load(Ordering::SeqCst) {
            Ok(DeleteOutcome::Deleted)
        } else {
            Ok(DeleteOutcome::AlreadyGone)
        }
    }

    async fn list_all(&self) -> Result<Vec<ListedObject>, BackendError> {
        if self.fail_list.load(Ordering::SeqCst) {
            return Err(BackendError::Status {
                status: 503,
                what: "list".to_owned(),
            });
        }
        let objects = self.objects.lock().unwrap();
        Ok(objects
            .iter()
            .filter_map(|(id, (size, mtime_ns))| {
                id.parse::<ObjectKey>().ok().map(|key| ListedObject {
                    key,
                    size: *size,
                    mtime_ns: *mtime_ns,
                })
            })
            .collect())
    }

    async fn vacuum(&self, threshold: f64) -> Result<(), BackendError> {
        self.vacuums.lock().unwrap().push(threshold);
        Ok(())
    }
}

/// HTTP mock of the SeaweedFS filer listing and delete API plus the master vacuum endpoint.
#[derive(Default)]
pub struct MockFiler {
    /// Bucket-relative path -> (size, mtime as RFC 3339).
    pub files: Mutex<BTreeMap<String, (u64, String)>>,
    pub deletes: Mutex<Vec<String>>,
    pub vacuum_queries: Mutex<Vec<String>>,
    /// When set, every delete answers with this status.
    pub forced_delete_status: Mutex<Option<u16>>,
    /// When set, every listing answers 404.
    pub bucket_missing: AtomicBool,
}

impl MockFiler {
    pub fn add(&self, path: &str, size: u64, mtime: &str) {
        self.files
            .lock()
            .unwrap()
            .insert(path.to_owned(), (size, mtime.to_owned()));
    }

    pub async fn spawn(self: &Arc<Self>) -> SocketAddr {
        let app = Router::new()
            .fallback(Self::handle)
            .with_state(Arc::clone(self));
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0")
            .await
            .expect("bind mock filer");
        let addr = listener.local_addr().expect("mock filer address");
        tokio::spawn(async move {
            axum::serve(listener, app).await.expect("serve mock filer");
        });
        addr
    }

    async fn handle(State(filer): State<Arc<Self>>, method: Method, uri: Uri) -> Response {
        let path = uri.path().to_owned();
        if path == "/vol/vacuum" {
            filer
                .vacuum_queries
                .lock()
                .unwrap()
                .push(uri.query().unwrap_or_default().to_owned());
            return (StatusCode::OK, "{}").into_response();
        }
        let Some(rest) = path.strip_prefix("/buckets/") else {
            return StatusCode::NOT_FOUND.into_response();
        };
        let (bucket, relative) = rest.split_once('/').unwrap_or((rest, ""));
        match method {
            Method::DELETE => {
                filer.deletes.lock().unwrap().push(relative.to_owned());
                if let Some(code) = *filer.forced_delete_status.lock().unwrap() {
                    return StatusCode::from_u16(code)
                        .expect("valid status")
                        .into_response();
                }
                if filer.files.lock().unwrap().remove(relative).is_some() {
                    StatusCode::NO_CONTENT.into_response()
                } else {
                    StatusCode::NOT_FOUND.into_response()
                }
            }
            Method::GET => filer.list(
                bucket,
                relative.trim_end_matches('/'),
                uri.query().unwrap_or_default(),
            ),
            _ => StatusCode::METHOD_NOT_ALLOWED.into_response(),
        }
    }

    fn list(&self, bucket: &str, dir: &str, query: &str) -> Response {
        if self.bucket_missing.load(Ordering::SeqCst) {
            return StatusCode::NOT_FOUND.into_response();
        }
        let params: BTreeMap<&str, &str> = query
            .split('&')
            .filter_map(|pair| pair.split_once('='))
            .collect();
        let limit: usize = params
            .get("limit")
            .and_then(|value| value.parse::<usize>().ok())
            .unwrap_or(1000);
        let after = params.get("lastFileName").copied().unwrap_or_default();
        let prefix = if dir.is_empty() {
            String::new()
        } else {
            format!("{dir}/")
        };

        // name -> Some((size, mtime)) for a file, None for a directory
        let mut children: BTreeMap<String, Option<(u64, String)>> = BTreeMap::new();
        for (path, (size, mtime)) in self.files.lock().unwrap().iter() {
            let Some(tail) = path.strip_prefix(&prefix) else {
                continue;
            };
            match tail.split_once('/') {
                Some((first, _)) => {
                    children.insert(first.to_owned(), None);
                }
                None => {
                    children.insert(tail.to_owned(), Some((*size, mtime.clone())));
                }
            }
        }
        if children.is_empty() && !dir.is_empty() {
            return StatusCode::NOT_FOUND.into_response();
        }
        let remaining: Vec<_> = children
            .into_iter()
            .filter(|(name, _)| name.as_str() > after)
            .collect();
        let more = remaining.len() > limit;
        let page: Vec<_> = remaining.into_iter().take(limit).collect();
        let last = page
            .last()
            .map(|(name, _)| name.clone())
            .unwrap_or_default();
        let entries: Vec<serde_json::Value> = page
            .iter()
            .map(|(name, child)| match child {
                Some((size, mtime)) => json!({
                    "FullPath": format!("/buckets/{bucket}/{prefix}{name}"),
                    "Mtime": mtime, "FileSize": size, "Mode": 432,
                }),
                None => json!({
                    "FullPath": format!("/buckets/{bucket}/{prefix}{name}"),
                    "Mtime": "2026-01-01T00:00:00Z", "FileSize": 0, "Mode": 2_147_484_153_u64,
                }),
            })
            .collect();
        let entries = if entries.is_empty() {
            serde_json::Value::Null
        } else {
            entries.into()
        };
        axum::Json(json!({
            "Path": format!("/buckets/{bucket}/{dir}"),
            "Entries": entries, "Limit": limit,
            "LastFileName": last, "ShouldDisplayLoadMore": more,
        }))
        .into_response()
    }
}
