//! Docker end-to-end tests for the proxy stack.

mod support;
mod t01_smoke;
mod t02_transparency;
mod t03_signature;
mod t04_large_put;
mod t05_lru;
mod t06_restart;
mod t07_reconcile;
mod t08_resilience;
mod t09_vacuum;
mod t10_sccache;
