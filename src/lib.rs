//! COSM-Relay Rev.3.1 — lightweight, deterministic LangP messenger.
//!
//! No task/worker supervision, no AI decisions, no custom cryptography,
//! no custom persistent DB, no forced full-body logging.

pub mod checkpoint;
pub mod config;
pub mod core;
pub mod gate;
pub mod mcp_http;
pub mod presence;
pub mod runtime;
pub mod service_directory;
pub mod staging;
pub mod transport;
