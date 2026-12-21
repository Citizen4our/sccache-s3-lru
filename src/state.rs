//! Shared application state construction.

use std::sync::Arc;
use std::time::Duration;

use derive_more::{Display, Error, From};
use tokio::sync::Notify;

use crate::backend::FilerClient;
use crate::config::{Config, ConfigError};
use crate::evictor::{EvictionSettings, Evictor};
use crate::index::Index;
use crate::metrics::Metrics;
use crate::reconcile::{ReconcileStatus, Reconciler};

/// Possible errors returned when building the application state.
#[derive(Debug, Display, Error, From)]
pub enum InitError {
    /// The configuration failed validation.
    #[display("{_0}")]
    Config(#[from] ConfigError),

    /// The HTTP client could not be built.
    #[display("http client: {_0}")]
    Client(#[from] reqwest::Error),
}

/// Shared state of the proxy and admin listeners.
pub struct AppState {
    config: Config,
    upstream: String,
    index: Arc<Index>,
    metrics: Arc<Metrics>,
    http: reqwest::Client,
    backend: Arc<FilerClient>,
    evictor: Arc<Evictor<FilerClient>>,
    reconcile: Reconciler,
}

impl AppState {
    /// Builds the state from validated settings.
    ///
    /// # Errors
    ///
    /// See [`InitError`] for details.
    pub fn new(config: Config, index: Index) -> Result<Arc<Self>, InitError> {
        config.validate()?;
        let http = reqwest::Client::builder()
            .redirect(reqwest::redirect::Policy::none())
            .connect_timeout(Duration::from_secs(5))
            .build()?;
        let index = Arc::new(index);
        let metrics = Arc::new(Metrics::default());
        let backend = Arc::new(FilerClient::new(
            http.clone(),
            &config.filer,
            config.master.as_deref(),
            &config.bucket,
        ));
        let settings = EvictionSettings {
            high: config.high,
            low: config.low,
            batch: config.batch,
            vacuum_threshold: config.vacuum_threshold,
            interval: config.interval,
        };
        let evictor = Arc::new(Evictor::new(
            Arc::clone(&index),
            Arc::clone(&backend),
            Arc::clone(&metrics),
            Arc::new(Notify::new()),
            settings,
        ));
        let initial = if config.skip_reconcile {
            ReconcileStatus::Skipped
        } else {
            ReconcileStatus::Pending
        };
        Ok(Arc::new(Self {
            upstream: config.upstream.trim_end_matches('/').to_owned(),
            config,
            index,
            metrics,
            http,
            backend,
            evictor,
            reconcile: Reconciler::new(initial),
        }))
    }

    /// Returns the LRU index.
    pub fn index(&self) -> &Arc<Index> {
        &self.index
    }

    pub(crate) fn config(&self) -> &Config {
        &self.config
    }

    pub(crate) fn upstream(&self) -> &str {
        &self.upstream
    }

    pub(crate) fn metrics(&self) -> &Arc<Metrics> {
        &self.metrics
    }

    pub(crate) fn http(&self) -> &reqwest::Client {
        &self.http
    }

    pub(crate) fn backend(&self) -> &Arc<FilerClient> {
        &self.backend
    }

    /// Returns the evictor handle.
    pub fn evictor(&self) -> &Arc<Evictor<FilerClient>> {
        &self.evictor
    }

    pub(crate) fn reconciler(&self) -> &Reconciler {
        &self.reconcile
    }
}
