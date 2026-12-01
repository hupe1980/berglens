//! # berglens
//!
//! A read-only lens onto Apache Iceberg. berglens answers SQL over any Iceberg REST catalog
//! under the caller's own identity, and enforces the catalog's read restrictions — the
//! required row filter and every column projection action of the REST specification —
//! before any user expression can see a value. Nothing it does writes to a table.
//!
//! The pieces an embedder uses:
//!
//! - [`config::Config`] — layered configuration.
//! - [`session::Lens`] — one catalog connection; [`session::Lens::query`] runs a statement for a
//!   [`identity::CatalogCredential`] and returns rows plus [`provenance::Provenance`].
//! - [`server`] — the HTTP service behind `berglens serve`.

#![forbid(unsafe_code)]

pub mod budget;
pub mod catalog;
pub mod config;
pub mod error;
pub mod flight;
pub mod identity;
pub mod lineage;
pub mod mcp;
pub mod output;
pub mod provenance;
pub mod quality;
pub mod restrict;
pub mod scan;
pub mod secret;
pub mod semantic;
pub mod server;
pub mod session;
pub mod storage;
pub mod trace;

pub use error::{Error, Result};
