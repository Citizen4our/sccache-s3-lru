//! Backend trait and the SeaweedFS filer client.

use std::future::Future;
use std::time::Duration;

use derive_more::{Display, Error, From};
use reqwest::{Client, StatusCode};
use serde::Deserialize;
use time::OffsetDateTime;
use time::format_description::well_known::Rfc3339;

use crate::key::ObjectKey;

/// Possible errors returned by backend operations.
#[derive(Debug, Display, Error, From)]
pub enum BackendError {
    /// The request to the backend failed.
    #[display("request to the backend failed: {_0}")]
    Http(#[from] reqwest::Error),

    /// The backend answered with an unexpected HTTP status.
    #[display("the backend answered {status} for {what}")]
    Status {
        /// HTTP status code.
        status: u16,

        /// Operation description.
        what: String,
    },

    /// The backend response could not be decoded.
    #[display("the backend sent a body this proxy cannot read: {_0}")]
    Decode(#[error(not(source))] String),

    /// A required backend endpoint is not configured.
    #[display("{_0} is not configured")]
    NotConfigured(#[error(not(source))] &'static str),
}

/// Result of deleting an object from the backend.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum DeleteOutcome {
    /// The object was deleted.
    Deleted,

    /// The object was already missing.
    AlreadyGone,
}

/// Object returned by the filer listing.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct ListedObject {
    /// Object key.
    pub key: ObjectKey,

    /// File size in bytes.
    pub size: u64,

    /// Modification time in nanoseconds since the Unix epoch.
    pub mtime_ns: i64,
}

/// Storage backend operations used by the evictor and reconcile.
pub trait Backend: Send + Sync {
    /// Deletes one object.
    ///
    /// # Errors
    ///
    /// See [`BackendError`] for details.
    fn delete(
        &self,
        key: &ObjectKey,
    ) -> impl Future<Output = Result<DeleteOutcome, BackendError>> + Send;

    /// Lists every object in the tracked bucket.
    ///
    /// # Errors
    ///
    /// See [`BackendError`] for details.
    fn list_all(&self) -> impl Future<Output = Result<Vec<ListedObject>, BackendError>> + Send;

    /// Asks the master to vacuum volumes above the garbage threshold.
    ///
    /// # Errors
    ///
    /// See [`BackendError`] for details.
    fn vacuum(&self, threshold: f64) -> impl Future<Output = Result<(), BackendError>> + Send;
}

#[derive(Debug, Deserialize)]
#[serde(rename_all = "PascalCase")]
struct Listing {
    entries: Option<Vec<ListingEntry>>,
    #[serde(default)]
    should_display_load_more: bool,
    #[serde(default)]
    last_file_name: String,
}

#[derive(Debug, Deserialize)]
#[serde(rename_all = "PascalCase")]
struct ListingEntry {
    full_path: String,
    mtime: String,
    #[serde(default)]
    file_size: u64,
    mode: u64,
}

/// SeaweedFS filer client that lists and deletes objects through the filer HTTP API.
pub struct FilerClient {
    http: Client,
    filer: String,
    master: Option<String>,
    bucket: String,
    page_size: usize,
}

impl FilerClient {
    /// Bit 31 of the filer `Mode` marks a directory (Go `os.ModeDir`).
    const MODE_DIR: u64 = 1 << 31;
    const REQUEST_TIMEOUT: Duration = Duration::from_secs(30);
    const VACUUM_TIMEOUT: Duration = Duration::from_secs(300);

    /// Builds a filer client for one bucket.
    pub fn new(http: Client, filer: &str, master: Option<&str>, bucket: &str) -> Self {
        Self {
            http,
            filer: filer.trim_end_matches('/').to_owned(),
            master: master.map(|url| url.trim_end_matches('/').to_owned()),
            bucket: bucket.to_owned(),
            page_size: 1000,
        }
    }

    /// Sets the maximum number of entries per listing page.
    #[must_use]
    pub fn with_page_size(mut self, page_size: usize) -> Self {
        self.page_size = page_size;
        self
    }

    /// Returns one listing page, or `None` when the directory does not exist.
    async fn list_page(&self, dir: &str, after: &str) -> Result<Option<Listing>, BackendError> {
        let url = if dir.is_empty() {
            format!("{}/buckets/{}/", self.filer, self.bucket)
        } else {
            format!(
                "{}/buckets/{}/{}/",
                self.filer,
                self.bucket,
                ObjectKey::encode_segments(dir)
            )
        };
        let mut request = self
            .http
            .get(url)
            .timeout(Self::REQUEST_TIMEOUT)
            .header("Accept", "application/json")
            .query(&[("limit", self.page_size.to_string())]);
        if !after.is_empty() {
            request = request.query(&[("lastFileName", after)]);
        }
        let response = request.send().await?;
        match response.status() {
            StatusCode::NOT_FOUND => Ok(None),
            status if status.is_success() => response
                .json::<Listing>()
                .await
                .map(Some)
                .map_err(|e| BackendError::Decode(e.to_string())),
            status => Err(BackendError::Status {
                status: status.as_u16(),
                what: format!("list {dir}"),
            }),
        }
    }
}

impl Backend for FilerClient {
    async fn delete(&self, key: &ObjectKey) -> Result<DeleteOutcome, BackendError> {
        let response = self
            .http
            .delete(format!("{}{}", self.filer, key.filer_path()))
            .timeout(Self::REQUEST_TIMEOUT)
            .send()
            .await?;
        match response.status() {
            StatusCode::NO_CONTENT | StatusCode::OK => Ok(DeleteOutcome::Deleted),
            StatusCode::NOT_FOUND => Ok(DeleteOutcome::AlreadyGone),
            status => Err(BackendError::Status {
                status: status.as_u16(),
                what: format!("delete {}", key.id()),
            }),
        }
    }

    async fn list_all(&self) -> Result<Vec<ListedObject>, BackendError> {
        let root = format!("/buckets/{}/", self.bucket);
        let mut found = Vec::new();
        let mut pending = vec![String::new()];
        while let Some(dir) = pending.pop() {
            let mut after = String::new();
            loop {
                let Some(page) = self.list_page(&dir, &after).await? else {
                    break;
                };
                for entry in page.entries.unwrap_or_default() {
                    let Some(relative) = entry.full_path.strip_prefix(&root) else {
                        continue;
                    };
                    let name = relative.rsplit('/').next().unwrap_or(relative);
                    if entry.mode & Self::MODE_DIR != 0 {
                        if !name.starts_with('.') {
                            pending.push(relative.to_owned());
                        }
                        continue;
                    }
                    let Some(key) = ObjectKey::new(&self.bucket, relative) else {
                        continue;
                    };
                    let mtime = OffsetDateTime::parse(&entry.mtime, &Rfc3339)
                        .map_err(|e| BackendError::Decode(format!("mtime {}: {e}", entry.mtime)))?;
                    let mtime_ns = i64::try_from(mtime.unix_timestamp_nanos()).unwrap_or(i64::MAX);
                    found.push(ListedObject {
                        key,
                        size: entry.file_size,
                        mtime_ns,
                    });
                }
                if !page.should_display_load_more || page.last_file_name.is_empty() {
                    break;
                }
                after = page.last_file_name;
            }
        }
        Ok(found)
    }

    async fn vacuum(&self, threshold: f64) -> Result<(), BackendError> {
        let master = self
            .master
            .as_ref()
            .ok_or(BackendError::NotConfigured("the master URL"))?;
        let response = self
            .http
            .get(format!("{master}/vol/vacuum"))
            .timeout(Self::VACUUM_TIMEOUT)
            .query(&[("garbageThreshold", threshold.to_string())])
            .send()
            .await?;
        if response.status().is_success() {
            Ok(())
        } else {
            Err(BackendError::Status {
                status: response.status().as_u16(),
                what: "vacuum".to_owned(),
            })
        }
    }
}

#[cfg(test)]
mod test {
    use std::collections::BTreeMap;
    use std::sync::Arc;

    use super::{Backend, BackendError, DeleteOutcome, FilerClient};
    use crate::key::ObjectKey;
    use crate::testing::MockFiler;

    async fn client(filer: &Arc<MockFiler>, page: usize) -> FilerClient {
        let addr = filer.spawn().await;
        let base = format!("http://{addr}");
        FilerClient::new(reqwest::Client::new(), &base, Some(&base), "sccache").with_page_size(page)
    }

    #[tokio::test]
    async fn list_all_walks_nested_directories_and_follows_paging() {
        let filer = Arc::new(MockFiler::default());
        filer.add("sccache/a/1/h1", 11, "1970-01-01T00:00:10Z");
        filer.add("sccache/a/1/h2", 12, "1970-01-01T00:00:10.5Z");
        filer.add("sccache/a/1/h3", 13, "1970-01-01T00:00:11Z");
        filer.add("sccache/a/2/h4", 14, "1970-01-01T00:00:12Z");
        filer.add("sccache/.sccache_check", 13, "1970-01-01T00:00:13Z");
        let client = client(&filer, 2).await;

        let listed = client.list_all().await.unwrap();
        let found: BTreeMap<String, (u64, i64)> = listed
            .iter()
            .map(|o| (o.key.id(), (o.size, o.mtime_ns)))
            .collect();

        assert_eq!(found.len(), 5);
        assert_eq!(found["sccache/sccache/a/1/h1"], (11, 10_000_000_000));
        assert_eq!(found["sccache/sccache/a/1/h2"], (12, 10_500_000_000));
        assert_eq!(found["sccache/sccache/.sccache_check"].0, 13);
    }

    #[tokio::test]
    async fn list_all_skips_dot_directories() {
        let filer = Arc::new(MockFiler::default());
        filer.add("sccache/x", 1, "1970-01-01T00:00:01Z");
        filer.add(".uploads/part", 9, "1970-01-01T00:00:01Z");
        let listed = client(&filer, 10).await.list_all().await.unwrap();
        assert_eq!(listed.len(), 1);
    }

    #[tokio::test]
    async fn list_all_treats_a_missing_or_empty_bucket_as_empty() {
        let filer = Arc::new(MockFiler::default());
        let empty = client(&filer, 10).await.list_all().await.unwrap();
        assert!(empty.is_empty());

        filer
            .bucket_missing
            .store(true, std::sync::atomic::Ordering::SeqCst);
        let missing = client(&filer, 10).await.list_all().await.unwrap();
        assert!(missing.is_empty());
    }

    #[tokio::test]
    async fn delete_maps_filer_statuses() {
        let filer = Arc::new(MockFiler::default());
        filer.add("sccache/a/h1", 1, "1970-01-01T00:00:01Z");
        let client = client(&filer, 10).await;
        let key = ObjectKey::new("sccache", "sccache/a/h1").unwrap();

        assert_eq!(client.delete(&key).await.unwrap(), DeleteOutcome::Deleted);
        assert_eq!(
            client.delete(&key).await.unwrap(),
            DeleteOutcome::AlreadyGone
        );

        *filer.forced_delete_status.lock().unwrap() = Some(500);
        let err = client.delete(&key).await.unwrap_err();
        assert!(
            matches!(err, BackendError::Status { status: 500, .. }),
            "{err}"
        );
        assert_eq!(filer.deletes.lock().unwrap()[0], "sccache/a/h1");
    }

    #[tokio::test]
    async fn vacuum_calls_the_master_with_the_threshold() {
        let filer = Arc::new(MockFiler::default());
        client(&filer, 10).await.vacuum(0.3).await.unwrap();
        assert_eq!(
            filer.vacuum_queries.lock().unwrap().as_slice(),
            ["garbageThreshold=0.3"]
        );
    }

    #[tokio::test]
    async fn vacuum_without_a_master_is_an_error() {
        let client = FilerClient::new(
            reqwest::Client::new(),
            "http://127.0.0.1:1",
            None,
            "sccache",
        );
        assert!(matches!(
            client.vacuum(0.3).await,
            Err(BackendError::NotConfigured(_))
        ));
    }
}
