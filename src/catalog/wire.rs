//! JSON shapes of the Iceberg REST catalog API that berglens reads.
//!
//! Only what the read path needs, but nothing it needs is dropped: `read-restrictions` is kept
//! as raw JSON and parsed strictly by [`crate::restrict`], so an unknown action or expression
//! fails the query instead of vanishing in deserialisation.

use std::collections::HashMap;

use serde::{Deserialize, Serialize};

/// `GET /v1/config`.
#[derive(Debug, Deserialize, Default)]
#[serde(rename_all = "kebab-case")]
pub struct ConfigResponse {
    /// Defaults the client may override.
    #[serde(default)]
    pub defaults: HashMap<String, String>,
    /// Values that override the client's.
    #[serde(default)]
    pub overrides: HashMap<String, String>,
    /// Endpoints the server supports, e.g. `"POST /v1/{prefix}/namespaces/{namespace}/tables/{table}/plan"`.
    #[serde(default)]
    pub endpoints: Option<Vec<String>>,
}

/// `GET …/namespaces`.
#[derive(Debug, Deserialize)]
#[serde(rename_all = "kebab-case")]
pub struct ListNamespacesResponse {
    /// Namespaces, each a list of levels.
    #[serde(default)]
    pub namespaces: Vec<Vec<String>>,
    /// Next page, if any.
    #[serde(default)]
    pub next_page_token: Option<String>,
}

/// A table identifier on the wire.
#[derive(Debug, Clone, Deserialize, Serialize, PartialEq, Eq)]
pub struct TableIdentifierWire {
    /// Namespace levels.
    pub namespace: Vec<String>,
    /// Table name.
    pub name: String,
}

/// `GET …/namespaces/{ns}/tables`.
#[derive(Debug, Deserialize)]
#[serde(rename_all = "kebab-case")]
pub struct ListTablesResponse {
    /// Tables in the namespace.
    #[serde(default)]
    pub identifiers: Vec<TableIdentifierWire>,
    /// Next page, if any.
    #[serde(default)]
    pub next_page_token: Option<String>,
}

/// A storage credential scoped to a location prefix.
#[derive(Debug, Clone, Deserialize)]
pub struct StorageCredential {
    /// Location prefix it covers.
    pub prefix: String,
    /// FileIO properties.
    pub config: HashMap<String, String>,
}

/// `GET …/tables/{table}`.
#[derive(Debug, Deserialize)]
#[serde(rename_all = "kebab-case")]
pub struct LoadTableResult {
    /// Location of the metadata file.
    #[serde(default)]
    pub metadata_location: Option<String>,
    /// The table metadata.
    pub metadata: iceberg::spec::TableMetadata,
    /// Table configuration (FileIO properties, `scan-planning-mode`, `token`).
    #[serde(default)]
    pub config: HashMap<String, String>,
    /// Vended credentials.
    #[serde(default)]
    pub storage_credentials: Vec<StorageCredential>,
    /// Restrictions for this caller, kept raw and parsed strictly.
    #[serde(default)]
    pub read_restrictions: Option<serde_json::Value>,
}

/// `POST …/plan` request.
#[derive(Debug, Serialize, Default)]
#[serde(rename_all = "kebab-case")]
pub struct PlanTableScanRequest {
    /// Snapshot to scan; current when absent.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub snapshot_id: Option<i64>,
    /// Columns to read.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub select: Option<Vec<String>>,
    /// Pruning filter.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub filter: Option<serde_json::Value>,
    /// Case-sensitive name binding.
    pub case_sensitive: bool,
}

/// Planning status.
#[derive(Debug, Clone, Copy, Deserialize, PartialEq, Eq)]
#[serde(rename_all = "lowercase")]
pub enum PlanStatus {
    /// Tasks are in the response.
    Completed,
    /// Poll `GET …/plan/{plan-id}`.
    Submitted,
    /// Planning was cancelled.
    Cancelled,
    /// Planning failed.
    Failed,
}

/// `POST …/plan` and `GET …/plan/{id}` responses.
#[derive(Debug, Deserialize)]
#[serde(rename_all = "kebab-case")]
pub struct PlanResult {
    /// Status.
    pub status: PlanStatus,
    /// Present when submitted.
    #[serde(default)]
    pub plan_id: Option<String>,
    /// Tasks, delete files, plan tasks.
    #[serde(flatten)]
    pub tasks: ScanTasks,
    /// Credentials for the files in this plan.
    #[serde(default)]
    pub storage_credentials: Vec<StorageCredential>,
    /// Failure detail.
    #[serde(default)]
    pub error: Option<serde_json::Value>,
}

/// File scan tasks, their delete files, and further plan tasks.
#[derive(Debug, Deserialize, Default)]
#[serde(rename_all = "kebab-case")]
pub struct ScanTasks {
    /// Delete files referenced by index from the file scan tasks.
    #[serde(default)]
    pub delete_files: Vec<ContentFile>,
    /// File scan tasks.
    #[serde(default)]
    pub file_scan_tasks: Vec<FileScanTaskWire>,
    /// Opaque plan tasks for `POST …/tasks`.
    #[serde(default)]
    pub plan_tasks: Vec<String>,
}

/// `POST …/tasks` request.
#[derive(Debug, Serialize)]
#[serde(rename_all = "kebab-case")]
pub struct FetchScanTasksRequest {
    /// The plan task to expand.
    pub plan_task: String,
}

/// A file scan task on the wire.
#[derive(Debug, Deserialize)]
#[serde(rename_all = "kebab-case")]
pub struct FileScanTaskWire {
    /// The data file.
    pub data_file: ContentFile,
    /// Indices into the response's `delete-files`.
    #[serde(default)]
    pub delete_file_references: Vec<usize>,
    /// Residual filter (applied anyway by berglens's own row filter where it matters).
    #[serde(default)]
    pub residual_filter: Option<serde_json::Value>,
}

/// A data or delete file on the wire.
#[derive(Debug, Clone, Deserialize)]
#[serde(rename_all = "kebab-case")]
pub struct ContentFile {
    /// `data`, `position-deletes` or `equality-deletes`.
    pub content: String,
    /// Location (may be a pre-signed `https://` URL).
    pub file_path: String,
    /// `parquet`, `avro`, `orc`, `puffin`.
    pub file_format: String,
    /// Partition spec id.
    pub spec_id: i32,
    /// File size.
    pub file_size_in_bytes: u64,
    /// Rows.
    pub record_count: u64,
    /// Equality field ids (equality deletes).
    #[serde(default)]
    pub equality_ids: Option<Vec<i32>>,
    /// First row id (v3).
    #[serde(default)]
    pub first_row_id: Option<i64>,
    /// Data file a deletion vector or scoped position delete applies to.
    #[serde(default)]
    pub referenced_data_file: Option<String>,
    /// Deletion-vector blob offset.
    #[serde(default)]
    pub content_offset: Option<i64>,
    /// Deletion-vector blob length.
    #[serde(default)]
    pub content_size_in_bytes: Option<i64>,
}
