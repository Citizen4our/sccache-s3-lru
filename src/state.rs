//! Shared application state construction.

use std::sync::Arc;
use std::time::Duration;

use derive_more::{Display, Error, From};
use tokio::sync::Notify;

use crate::backend::FilerClient;
use crate::config::{Config, ValidatedConfig};
use crate::evictor::{EvictionSettings, Evictor, PassGate};
use crate::index::Index;
use crate::metrics::Metrics;
use crate::reconcile::{ReconcileStatus, Reconciler};

/// Possible errors returned when building the application state.
#[derive(Debug, Display, Error, From)]
pub enum InitError {
    /// HTTP client could not be built.
    #[display("http client: {_0}")]
    Client(#[from] reqwest::Error),
}

/// Shared state of the proxy and admin listeners.
pub struct AppState {
    config: ValidatedConfig,
    upstream: String,
    index: Arc<Index>,
    metrics: Arc<Metrics>,
    http: reqwest::Client,
    backend: Arc<FilerClient>,
    evictor: Arc<Evictor<FilerClient>>,
    reconcile: Reconciler,
    pass_gate: PassGate,
}

impl AppState {
    /// Builds the state from validated settings.
    ///
    /// # Errors
    ///
    /// See [`InitError`] for details.
    pub fn new(config: ValidatedConfig, index: Index) -> Result<Arc<Self>, InitError> {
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
        let settings = EvictionSettings::from(&config);
        let pass_gate = PassGate::new();
        let evictor = Arc::new(Evictor::new(
            Arc::clone(&index),
            Arc::clone(&backend),
            Arc::clone(&metrics),
            Arc::new(Notify::new()),
            settings,
            pass_gate.clone(),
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
            pass_gate,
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

    pub(crate) fn pass_gate(&self) -> &PassGate {
        &self.pass_gate
    }
}
