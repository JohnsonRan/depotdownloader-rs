//! A Rust port of SteamRE/DepotDownloader with a multi-endpoint CDN download engine.
//!
//! This crate primarily ships the `depotdownloader` CLI binary; its library modules are
//! exposed for integration testing and are not covered by stability guarantees during `0.x`.

pub mod cdn;
pub mod cli;
pub mod depot;
pub mod download;
pub mod error;
pub mod proto;
pub mod steam;
pub mod store;
pub mod ui;
