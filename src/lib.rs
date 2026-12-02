//! # berglens
//!
//! A read-only lens onto Apache Iceberg: SQL, governed metrics, data-contract checks and an MCP
//! server over any Iceberg REST catalog. Every answer runs under the caller's own catalog identity,
//! and the catalog's read restrictions — the required row filter and every column projection action
//! of the REST specification — are enforced inside the scan, before any query expression sees a
//! value. Nothing berglens does writes to a table.
//!
//! The pieces an embedder uses:
//!
//! - [`config::Config`] — layered configuration.
//! - [`session::Lens`] — one catalog connection; [`Lens::query`](session::Lens::query) runs a
//!   statement for an [`identity::CatalogCredential`] and returns rows plus
//!   [`provenance::Provenance`].
//! - [`semantic`] — Apache Ossie models and wide-table metric queries
//!   ([`Lens::metric`](session::Lens::metric)).
//! - [`quality`] — ODCS data-contract checks ([`Lens::check`](session::Lens::check)) and
//!   [`lineage`] for their OpenLineage events.
//! - [`server`], [`mcp`], [`flight`] — the HTTP API, the MCP endpoint and Arrow Flight SQL.

#![forbid(unsafe_code)]

pub mod alerts;
pub mod budget;
pub mod catalog;
pub mod config;
pub mod erasure;
pub mod error;
pub mod flight;
pub mod identity;
pub mod lineage;
pub mod mcp;
pub mod output;
pub mod products;
pub mod provenance;
pub mod pushdown;
pub mod quality;
pub mod restrict;
pub mod scan;
pub mod secret;
pub mod semantic;
pub mod server;
pub mod session;
pub mod storage;
pub mod telemetry;
pub mod trace;
#[cfg(feature = "ui")]
pub mod ui;

pub use error::{Error, Result};
