//! CLI and environment configuration.

use std::net::SocketAddr;
use std::ops::Deref;
use std::path::PathBuf;
use std::time::Duration;

use bytesize::ByteSize;
use clap::Parser;
use derive_more::{Display, Error};
use reqwest::Url;

/// Possible errors returned by configuration validation.
#[derive(Debug, Display, Eq, Error, PartialEq)]
pub enum ConfigError {
    /// Low watermark is not below high watermark.
    #[display("low watermark `{low}` must be below high watermark `{high}`")]
    Watermarks {
        /// Low watermark in bytes.
        low: u64,

        /// High watermark in bytes.
        high: u64,
    },

    /// Vacuum threshold is set without a master URL.
    #[display("a vacuum threshold needs a master URL (`--master`)")]
    VacuumNeedsMaster,

    /// Vacuum threshold is outside `(0, 1]`.
    #[display("the vacuum threshold must be in the range (0, 1]")]
    VacuumRange,

    /// Batch size is zero.
    #[display("batch size must be greater than zero")]
    BatchZero,

    /// Interval is zero.
    #[display("interval must be greater than zero")]
    IntervalZero,

    /// Bucket name is empty or contains `/`.
    #[display("bucket name `{bucket}` is invalid")]
    Bucket {
        /// Invalid bucket name.
        bucket: String,
    },

    /// Endpoint URL is not a valid HTTP URL.
    #[display("`{field}` must be an http URL without query or fragment")]
    Url {
        /// Field name.
        field: &'static str,
    },
}

fn parse_size(raw: &str) -> Result<u64, String> {
    raw.parse::<ByteSize>().map(|size| size.as_u64())
}

fn parse_interval(raw: &str) -> Result<Duration, String> {
    humantime::parse_duration(raw).map_err(|e| e.to_string())
}

fn valid_url(raw: &str) -> bool {
    Url::parse(raw).is_ok_and(|url| {
        url.scheme() == "http"
            && url.host_str().is_some()
            && url.query().is_none()
            && url.fragment().is_none()
    })
}

/// Runtime settings.
///
/// Every option has an environment variable.
#[derive(Clone, Debug, Parser)]
#[command(version, about)]
pub struct Config {
    /// Address of the S3 proxy listener.
    #[arg(long, env = "LRU_LISTEN", default_value = "0.0.0.0:8333")]
    pub listen: SocketAddr,

    /// Address of the admin listener (`/healthz`, `/status`, `/evict`).
    #[arg(long, env = "LRU_ADMIN_LISTEN", default_value = "127.0.0.1:9100")]
    pub admin_listen: SocketAddr,

    /// HTTP base URL of the SeaweedFS S3 endpoint.
    #[arg(long, env = "LRU_UPSTREAM", default_value = "http://seaweed:8333")]
    pub upstream: String,

    /// HTTP base URL of the SeaweedFS filer for listing and delete.
    #[arg(long, env = "LRU_FILER", default_value = "http://seaweed:8888")]
    pub filer: String,

    /// HTTP base URL of the SeaweedFS master for vacuum, if any.
    #[arg(long, env = "LRU_MASTER")]
    pub master: Option<String>,

    /// Bucket whose objects are tracked.
    #[arg(long, env = "LRU_BUCKET", default_value = "sccache")]
    pub bucket: String,

    /// Path of the SQLite index file.
    #[arg(long, env = "LRU_DB", default_value = "/data/index.sqlite")]
    pub db: PathBuf,

    /// Tracked size at which eviction starts.
    #[arg(long, env = "LRU_HIGH", default_value = "10GiB", value_parser = parse_size)]
    pub high: u64,

    /// Tracked size at which eviction stops.
    #[arg(long, env = "LRU_LOW", default_value = "8GiB", value_parser = parse_size)]
    pub low: u64,

    /// Objects deleted per backend round before the size is checked again.
    #[arg(long, env = "LRU_BATCH", default_value_t = 200)]
    pub batch: usize,

    /// Period of the safety sweep that retries failed evictions.
    #[arg(long, env = "LRU_INTERVAL", default_value = "60s", value_parser = parse_interval)]
    pub interval: Duration,

    /// Master vacuum garbage threshold in `(0, 1]`, if any.
    #[arg(long, env = "LRU_VACUUM_THRESHOLD")]
    pub vacuum_threshold: Option<f64>,

    /// Indicator whether the startup reconcile is skipped (tests only).
    #[arg(long, env = "LRU_SKIP_RECONCILE")]
    pub skip_reconcile: bool,
}

/// Configuration that passed validation.
#[derive(Clone, Debug)]
pub struct ValidatedConfig(Config);

impl TryFrom<Config> for ValidatedConfig {
    type Error = ConfigError;

    fn try_from(config: Config) -> Result<Self, Self::Error> {
        config.validate()?;
        Ok(Self(config))
    }
}

impl Deref for ValidatedConfig {
    type Target = Config;

    fn deref(&self) -> &Self::Target {
        &self.0
    }
}

impl Config {
    /// Checks that the settings are internally consistent.
    ///
    /// # Errors
    ///
    /// See [`ConfigError`] for details.
    fn validate(&self) -> Result<(), ConfigError> {
        if self.low >= self.high {
            return Err(ConfigError::Watermarks {
                low: self.low,
                high: self.high,
            });
        }
        if self.batch == 0 {
            return Err(ConfigError::BatchZero);
        }
        if self.interval.is_zero() {
            return Err(ConfigError::IntervalZero);
        }
        if self.bucket.is_empty() || self.bucket.contains('/') {
            return Err(ConfigError::Bucket {
                bucket: self.bucket.clone(),
            });
        }
        if !valid_url(&self.upstream) {
            return Err(ConfigError::Url { field: "upstream" });
        }
        if !valid_url(&self.filer) {
            return Err(ConfigError::Url { field: "filer" });
        }
        if let Some(master) = &self.master
            && !valid_url(master)
        {
            return Err(ConfigError::Url { field: "master" });
        }
        if let Some(threshold) = self.vacuum_threshold {
            if self.master.is_none() {
                return Err(ConfigError::VacuumNeedsMaster);
            }
            if !(threshold > 0.0 && threshold <= 1.0) {
                return Err(ConfigError::VacuumRange);
            }
        }
        Ok(())
    }
}

#[cfg(test)]
mod test {
    use clap::Parser;

    use super::{Config, ConfigError};

    fn parse(args: &[&str]) -> Config {
        let mut full = vec!["sccache-s3-lru"];
        full.extend_from_slice(args);
        Config::try_parse_from(full).expect("args parse")
    }

    #[test]
    fn defaults_are_ten_and_eight_gibibytes() {
        let cfg = parse(&[]);
        assert_eq!(cfg.high, 10 * 1024 * 1024 * 1024);
        assert_eq!(cfg.low, 8 * 1024 * 1024 * 1024);
        assert_eq!(cfg.bucket, "sccache");
        assert_eq!(cfg.interval.as_secs(), 60);
        assert_eq!(cfg.validate(), Ok(()));
    }

    #[test]
    fn sizes_accept_binary_suffixes_and_plain_bytes() {
        let cfg = parse(&["--high", "3MiB", "--low", "2048"]);
        assert_eq!(cfg.high, 3 * 1024 * 1024);
        assert_eq!(cfg.low, 2048);
    }

    #[test]
    fn size_parser_rejects_garbage() {
        assert!(Config::try_parse_from(["sccache-s3-lru", "--high", "lots"]).is_err());
    }

    #[test]
    fn low_must_be_below_high() {
        let cfg = parse(&["--high", "1MiB", "--low", "1MiB"]);
        assert_eq!(
            cfg.validate(),
            Err(ConfigError::Watermarks {
                low: 1024 * 1024,
                high: 1024 * 1024
            })
        );
    }

    #[test]
    fn vacuum_threshold_needs_master_and_valid_range() {
        let no_master = parse(&["--vacuum-threshold", "0.3"]);
        assert_eq!(no_master.validate(), Err(ConfigError::VacuumNeedsMaster));

        let bad_range = parse(&["--vacuum-threshold", "1.5", "--master", "http://m:9333"]);
        assert_eq!(bad_range.validate(), Err(ConfigError::VacuumRange));

        let ok = parse(&["--vacuum-threshold", "0.3", "--master", "http://m:9333"]);
        assert_eq!(ok.validate(), Ok(()));
    }

    #[test]
    fn interval_accepts_humantime() {
        let cfg = parse(&["--interval", "1500ms"]);
        assert_eq!(cfg.interval.as_millis(), 1500);
    }

    #[test]
    fn rejects_zero_batch_zero_interval_and_invalid_bucket() {
        assert_eq!(
            parse(&["--batch", "0"]).validate(),
            Err(ConfigError::BatchZero)
        );
        assert_eq!(
            parse(&["--interval", "0s"]).validate(),
            Err(ConfigError::IntervalZero)
        );
        assert_eq!(
            parse(&["--bucket", ""]).validate(),
            Err(ConfigError::Bucket {
                bucket: String::new()
            })
        );
        assert_eq!(
            parse(&["--bucket", "a/b"]).validate(),
            Err(ConfigError::Bucket {
                bucket: "a/b".to_owned()
            })
        );
    }

    #[test]
    fn rejects_invalid_urls() {
        assert_eq!(
            parse(&["--upstream", "not a url"]).validate(),
            Err(ConfigError::Url { field: "upstream" })
        );
        assert_eq!(
            parse(&["--filer", "ftp://filer"]).validate(),
            Err(ConfigError::Url { field: "filer" })
        );
        assert_eq!(
            parse(&["--master", "nope", "--vacuum-threshold", "0.3"]).validate(),
            Err(ConfigError::Url { field: "master" })
        );
        assert_eq!(
            parse(&["--upstream", "https://seaweed:8333"]).validate(),
            Err(ConfigError::Url { field: "upstream" })
        );
        assert_eq!(
            parse(&["--filer", "http://seaweed:8888?x=1"]).validate(),
            Err(ConfigError::Url { field: "filer" })
        );
        assert_eq!(
            parse(&[
                "--master",
                "http://seaweed:9333#frag",
                "--vacuum-threshold",
                "0.3"
            ])
            .validate(),
            Err(ConfigError::Url { field: "master" })
        );
    }
}
