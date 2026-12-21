#![cfg_attr(any(doc, test), doc = include_str!("../README.md"))]
#![cfg_attr(not(any(doc, test)), doc = env!("CARGO_PKG_DESCRIPTION"))]
#![deny(missing_docs)]

pub mod admin;
pub mod app;
pub mod backend;
pub mod config;
pub mod evictor;
pub mod index;
pub mod key;
pub mod metrics;
pub mod proxy;
pub mod reconcile;
pub mod state;
#[doc(hidden)]
pub mod testing;

pub(crate) async fn blocking<T: Send + 'static>(f: impl FnOnce() -> T + Send + 'static) -> T {
    tokio::task::spawn_blocking(f)
        .await
        .expect("blocking task panicked")
}
