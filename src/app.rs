//! Wiring of listeners, reconcile, and eviction tasks.

use std::future::Future;
use std::sync::Arc;
use std::time::Duration;

use axum::Router;
use derive_more::{Display, Error, From};
use tokio::sync::watch;
use tracing as log;

use crate::config::{Config, ConfigError};
use crate::index::{Index, IndexError};
use crate::reconcile::run_until_done;
use crate::state::{AppState, InitError};
use crate::{admin, proxy};

/// Possible errors returned when running the proxy and admin listeners.
#[derive(Debug, Display, Error, From)]
pub enum RunError {
    /// The configuration failed validation.
    #[display("{_0}")]
    Config(#[from] ConfigError),

    /// The SQLite index could not be opened.
    #[display("index: {_0}")]
    Index(#[from] IndexError),

    /// The application state could not be built.
    #[display("{_0}")]
    Init(#[from] InitError),

    /// A listener could not be bound.
    #[display("listen: {_0}")]
    Io(#[from] std::io::Error),
}

/// Builds the proxy router that forwards every request to SeaweedFS.
pub fn proxy_router(state: Arc<AppState>) -> Router {
    Router::new().fallback(proxy::forward).with_state(state)
}

/// Runs the proxy, admin, reconcile, and eviction tasks until `shutdown` completes.
///
/// # Errors
///
/// See [`RunError`] for details.
pub async fn run(
    config: Config,
    shutdown: impl Future<Output = ()> + Send + 'static,
) -> Result<(), RunError> {
    config.validate()?;
    let index = Index::open(&config.db)?;
    let state = AppState::new(config, index)?;

    let proxy_listener = tokio::net::TcpListener::bind(state.config().listen).await?;
    let admin_listener = tokio::net::TcpListener::bind(state.config().admin_listen).await?;
    log::info!(
        listen = %state.config().listen,
        admin = %state.config().admin_listen,
        "Started"
    );

    let (stop_tx, stop_rx) = watch::channel(false);
    let shutdown_task = tokio::spawn(async move {
        shutdown.await;
        _ = stop_tx.send(true);
    });
    let stopped = |mut rx: watch::Receiver<bool>| async move {
        _ = rx.wait_for(|stop| *stop).await;
    };

    let reconcile_task = if state.config().skip_reconcile {
        None
    } else {
        let state = Arc::clone(&state);
        let mut rx = stop_rx.clone();
        Some(tokio::spawn(async move {
            tokio::select! {
                () = run_until_done(
                    state.index(),
                    state.backend().as_ref(),
                    state.reconciler(),
                    Duration::from_secs(5),
                    state.evictor().lock_handle(),
                ) => {}
                () = async move {
                    _ = rx.wait_for(|stop| *stop).await;
                } => {}
            }
        }))
    };
    let evictor_task = tokio::spawn(Arc::clone(state.evictor()).run(stopped(stop_rx.clone())));

    let proxy_server = axum::serve(proxy_listener, proxy_router(Arc::clone(&state)))
        .with_graceful_shutdown(stopped(stop_rx.clone()));
    let admin_server = axum::serve(admin_listener, admin::router(Arc::clone(&state)))
        .with_graceful_shutdown(stopped(stop_rx));
    tokio::try_join!(proxy_server, admin_server)?;

    if let Err(e) = evictor_task.await {
        log::error!("Evictor task failed: {e}");
    }
    if let Some(task) = reconcile_task
        && let Err(e) = task.await
    {
        log::error!("Reconcile task failed: {e}");
    }
    if let Err(e) = shutdown_task.await {
        log::error!("Shutdown task failed: {e}");
    }
    Ok(())
}
