//! What a query actually did, collected from the executed plan.

use serde::Serialize;

use crate::error::Error;
use crate::scan::TableRead;

/// Provenance of one query.
#[derive(Debug, Clone, Serialize, Default)]
pub struct Provenance {
    /// berglens's request id (joins to the catalog's audit trail).
    pub request_id: String,
    /// W3C trace id.
    pub trace_id: String,
    /// `direct`, `exchange` or `service`.
    pub identity: String,
    /// The caller's subject, when known.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub subject: Option<String>,
    /// Every table the executed plan scanned.
    pub tables: Vec<TableRead>,
    /// Rows returned.
    pub rows: u64,
    /// Whether the row limit cut the result.
    pub truncated: bool,
    /// The row limit in force.
    pub row_limit: u64,
    /// Wall-clock time.
    pub elapsed_ms: u64,
}

impl Provenance {
    /// Data files read across all scans.
    pub fn files(&self) -> u64 {
        self.tables.iter().map(|t| t.files).sum()
    }

    /// Bytes read across all scans.
    pub fn bytes(&self) -> u64 {
        self.tables.iter().map(|t| t.bytes).sum()
    }

    /// Fails if what was read under the name `table` is not the table with `uuid`: it was dropped
    /// and created again since that one was loaded.
    pub(crate) fn same_table(&self, table: &str, uuid: Option<&str>) -> Result<(), Error> {
        let other = |t: &TableRead| t.table == table && t.table_uuid.as_deref() != uuid;
        if self.tables.iter().any(other) {
            return Err(Error::replaced(table));
        }
        Ok(())
    }

    /// Whether any scanned table was restricted.
    pub fn restricted(&self) -> bool {
        self.tables
            .iter()
            .any(|t| t.restrictions.row_filter || !t.restrictions.masks.is_empty())
    }
}

/// Serialise a 64-bit id as a JSON string: snapshot ids exceed 2^53, and a JSON number would be
/// rounded by every JavaScript client.
pub fn id_as_string<S: serde::Serializer>(v: &Option<i64>, s: S) -> Result<S::Ok, S::Error> {
    match v {
        Some(id) => s.serialize_str(&id.to_string()),
        None => s.serialize_none(),
    }
}

/// A 64-bit id as a JSON string, both ways (see [`id_as_string`]).
pub(crate) mod required_id {
    pub(crate) fn serialize<S: serde::Serializer>(v: &i64, s: S) -> Result<S::Ok, S::Error> {
        s.collect_str(v)
    }

    pub(crate) fn deserialize<'de, D: serde::Deserializer<'de>>(d: D) -> Result<i64, D::Error> {
        let text: String = serde::Deserialize::deserialize(d)?;
        text.parse().map_err(serde::de::Error::custom)
    }
}

/// An optional 64-bit id as a JSON string, both ways (see [`id_as_string`]).
pub(crate) mod id {
    pub(crate) use super::id_as_string as serialize;

    pub(crate) fn deserialize<'de, D: serde::Deserializer<'de>>(
        d: D,
    ) -> Result<Option<i64>, D::Error> {
        let text: Option<String> = serde::Deserialize::deserialize(d)?;
        text.map(|t| t.parse().map_err(serde::de::Error::custom))
            .transpose()
    }
}
