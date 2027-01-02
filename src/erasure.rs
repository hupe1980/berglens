//! Is a subject's data gone? An erasure check counts the rows matching a predicate at `main` and in
//! every retained snapshot, and says what keeps each snapshot that still has them — a tag or branch,
//! or the table's expiry settings — and from when it can expire.
//!
//! Counts only, under the caller's identity. `erased` is claimed only when every retained snapshot
//! was scanned, none matched, none has delete files (they hide rows the data files still hold), and
//! the caller's view is unrestricted: anything less is no proof.

use std::time::Instant;

use serde::Serialize;

use crate::error::{Error, Result};
use crate::identity::CatalogCredential;
use crate::semantic::expr;
use crate::session::Lens;
use crate::trace::Correlation;

/// Snapshots scanned at most.
pub const MAX_SNAPSHOTS: usize = 50;
const DAY_MS: i64 = 86_400_000;

/// The check's result.
#[derive(Debug, Clone, Serialize)]
pub struct Erasure {
    /// `namespace.table`.
    pub table: String,
    /// The table's Iceberg UUID: the answer is about this table, not a later one of its name.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub table_uuid: Option<String>,
    /// The predicate as it ran.
    pub predicate: String,
    /// No retained snapshot holds a matching row or has delete files, all were scanned, the view was
    /// unrestricted.
    pub erased: bool,
    /// Why `erased` is false although no scanned snapshot matched (restricted view, unscanned,
    /// delete files).
    #[serde(skip_serializing_if = "Option::is_none")]
    pub caveat: Option<String>,
    /// Rows matching at `main` now; `None` when main's snapshot was not counted.
    pub main_rows: Option<u64>,
    /// Every retained snapshot that still holds matching rows, newest first.
    pub present_in: Vec<Holding>,
    /// Snapshots scanned / retained.
    pub scanned: usize,
    /// Snapshots the table retains.
    pub retained: usize,
    /// Whether the counts cover a restricted view.
    pub restricted: bool,
}

/// One snapshot still holding matching rows.
#[derive(Debug, Clone, Serialize)]
pub struct Holding {
    /// Snapshot (a string in JSON).
    #[serde(serialize_with = "id_str")]
    pub snapshot_id: i64,
    /// When it was committed.
    pub committed_at: String,
    /// Matching rows in it.
    pub rows: u64,
    /// The branches and tags pointing at it.
    pub refs: Vec<String>,
    /// What keeps it: `main` (its current snapshot), `branch`/`tag` name, or `expiry`.
    pub held_by: String,
    /// Earliest time it can be expired (an estimate: only if an expiry job runs); none while a
    /// ref without an age limit holds it.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub expires_after: Option<String>,
}

fn id_str<S: serde::Serializer>(v: &i64, s: S) -> std::result::Result<S::Ok, S::Error> {
    s.serialize_str(&v.to_string())
}

/// The predicate: one expression on the table's columns — no subquery, aggregate or window.
pub fn predicate(sql: &str) -> Result<String> {
    let e = expr::parse(sql).map_err(|m| Error::Sql(format!("the predicate: {m}")))?;
    if expr::has_subquery(&e) || expr::has_aggregate(&e) || expr::has_window(&e) {
        return Err(Error::Sql(
            "the predicate is a condition on this table's columns: no subquery, aggregate or window"
                .into(),
        ));
    }
    Ok(e.to_string())
}

/// A ref and its retention, read from the metadata's `refs`.
struct Ref {
    name: String,
    kind: String,
    snapshot_id: i64,
    max_ref_age_ms: Option<i64>,
    max_snapshot_age_ms: Option<i64>,
    min_snapshots_to_keep: Option<usize>,
}

impl Lens {
    /// Count rows matching `where_sql` at `main` and in each retained snapshot (newest first, at most
    /// [`MAX_SNAPSHOTS`], within the time budget) and say what keeps those that still have them.
    pub async fn erasure(
        &self,
        table: &str,
        where_sql: &str,
        credential: CatalogCredential,
        corr: Correlation,
    ) -> Result<Erasure> {
        let predicate = predicate(where_sql)?;
        let (ns, name) = table
            .rsplit_once('.')
            .ok_or_else(|| Error::Config(format!("{table}: use namespace.table")))?;
        let nsv: Vec<String> = ns.split('.').map(str::to_string).collect();
        let t = self
            .load_table(credential.clone(), corr.clone(), &nsv, name)
            .await?;
        let md = &t.metadata;
        let props = md.properties();
        let prop = |k: &str| props.get(k).and_then(|v| v.parse::<i64>().ok());
        let max_age = prop("history.expire.max-snapshot-age-ms").unwrap_or(5 * DAY_MS);
        let min_keep = prop("history.expire.min-snapshots-to-keep")
            .unwrap_or(1)
            .max(1) as usize;
        let table_ref_age = prop("history.expire.max-ref-age-ms");
        let refs: Vec<Ref> = serde_json::to_value(md.as_ref())
            .ok()
            .and_then(|j| j.get("refs").and_then(|r| r.as_object()).cloned())
            .unwrap_or_default()
            .into_iter()
            .filter_map(|(name, r)| {
                Some(Ref {
                    name,
                    kind: r["type"].as_str().unwrap_or("branch").to_string(),
                    snapshot_id: r["snapshot-id"].as_i64()?,
                    max_ref_age_ms: r["max-ref-age-ms"].as_i64(),
                    max_snapshot_age_ms: r["max-snapshot-age-ms"].as_i64(),
                    min_snapshots_to_keep: r["min-snapshots-to-keep"].as_u64().map(|v| v as usize),
                })
            })
            .collect();
        // Each branch keeps the newest `min-snapshots-to-keep` of its history whatever their age,
        // and the rest until `max-snapshot-age-ms` — its own settings, else the table's.
        // (snapshot → (branch, position from its head)) for every branch's history.
        let mut in_branch: std::collections::HashMap<i64, Vec<(usize, usize)>> = Default::default();
        for (bi, r) in refs.iter().enumerate().filter(|(_, r)| r.kind == "branch") {
            let mut next = md.snapshot_by_id(r.snapshot_id).cloned();
            let mut pos = 0;
            while let Some(s) = next {
                in_branch
                    .entry(s.snapshot_id())
                    .or_default()
                    .push((bi, pos));
                pos += 1;
                next = s
                    .parent_snapshot_id()
                    .and_then(|p| md.snapshot_by_id(p))
                    .cloned();
            }
        }
        let missing: Vec<&str> = refs
            .iter()
            .filter(|r| md.snapshot_by_id(r.snapshot_id).is_none())
            .map(|r| r.name.as_str())
            .collect();
        let current = md.current_snapshot().map(|s| s.snapshot_id());

        let mut snaps: Vec<_> = md.snapshots().cloned().collect();
        snaps.sort_by_key(|s| std::cmp::Reverse(s.timestamp_ms()));
        let retained = snaps.len();
        let deadline = Instant::now() + self.timeout();
        let mut out = Erasure {
            table: table.to_string(),
            table_uuid: t.uuid(),
            predicate: predicate.clone(),
            erased: false,
            caveat: None,
            main_rows: None,
            present_in: vec![],
            scanned: 0,
            retained,
            restricted: !t.restrictions.is_empty(),
        };
        let now = jiff::Timestamp::now().as_millisecond();
        let mut unreadable = 0usize;
        let mut with_deletes = 0usize;
        for s in snaps.iter().take(MAX_SNAPSHOTS) {
            if Instant::now() >= deadline {
                break;
            }
            let sql = format!(
                "SELECT COUNT(*) FROM {} WHERE {predicate}",
                crate::quality::pinned(&nsv, name, Some(s.snapshot_id()))
            );
            // A snapshot that cannot be read (e.g. it lacks a column of the predicate) is not
            // scanned, so it can never count as erased.
            let o = match tokio::time::timeout_at(
                deadline.into(),
                self.query(credential.clone(), corr.clone(), &sql),
            )
            .await
            {
                Err(_) => break, // the whole check keeps to one time budget
                Ok(Ok(o)) => o,
                Ok(Err(_)) => {
                    unreadable += 1;
                    continue;
                }
            };
            o.provenance.same_table(table, out.table_uuid.as_deref())?;
            let rows = o
                .batches
                .iter()
                .find(|b| b.num_rows() > 0)
                .and_then(|b| {
                    arrow::compute::cast(b.column(0), &arrow::datatypes::DataType::UInt64).ok()
                })
                .map(|a| {
                    use arrow::array::AsArray;
                    a.as_primitive::<arrow::datatypes::UInt64Type>().value(0)
                });
            // No count is no proof.
            let Some(rows) = rows else {
                unreadable += 1;
                continue;
            };
            // A policy may have changed since the table was loaded.
            out.restricted |= o.provenance.restricted();
            out.scanned += 1;
            with_deletes += usize::from(!crate::quality::no_delete_files(s));
            if Some(s.snapshot_id()) == current {
                out.main_rows = Some(rows);
            }
            if rows == 0 {
                continue;
            }
            let at = |ms: i64| {
                jiff::Timestamp::from_millisecond(ms)
                    .map(|t| t.to_string())
                    .unwrap_or_default()
            };
            let pointing: Vec<&Ref> = refs
                .iter()
                .filter(|r| r.snapshot_id == s.snapshot_id())
                .collect();
            // What visibly keeps it: main's head, a ref pointing at it, or only expiry settings.
            let held_by = if Some(s.snapshot_id()) == current {
                "main".to_string()
            } else if let Some(r) = pointing.iter().find(|r| r.name != "main") {
                format!("{} {}", r.kind, r.name)
            } else {
                "expiry".to_string()
            };
            // When can it go? Each keeper says until when (None: not yet foreseeable); the
            // snapshot goes once the last keeper lets it.
            let ts = s.timestamp_ms();
            let mut until: Vec<Option<i64>> = Vec::new();
            for &(bi, pos) in in_branch.get(&s.snapshot_id()).into_iter().flatten() {
                let b = &refs[bi];
                if pos < b.min_snapshots_to_keep.unwrap_or(min_keep) {
                    until.push(None);
                } else {
                    until.push(Some(
                        ts.saturating_add(b.max_snapshot_age_ms.unwrap_or(max_age)),
                    ));
                }
            }
            for t in pointing.iter().filter(|r| r.kind == "tag") {
                until.push(
                    t.max_ref_age_ms
                        .or(table_ref_age)
                        .map(|l| ts.saturating_add(l)),
                );
            }
            if until.is_empty() {
                until.push(Some(ts.saturating_add(max_age))); // in no branch, no tag: next expiry
            }
            let expires_after = if until.contains(&None) {
                None
            } else {
                until.into_iter().flatten().max().map(|t| at(t.max(now)))
            };
            out.present_in.push(Holding {
                snapshot_id: s.snapshot_id(),
                committed_at: at(s.timestamp_ms()),
                rows,
                refs: pointing.iter().map(|r| r.name.clone()).collect(),
                held_by,
                expires_after,
            });
        }
        let unscanned = retained - out.scanned;
        out.caveat = if !missing.is_empty() {
            Some(format!(
                "refs {} point at snapshots missing from the metadata",
                missing.join(", ")
            ))
        } else if out.restricted {
            Some("counted over your restricted view: not a proof for the whole table".into())
        } else if unreadable > 0 {
            Some(format!("{unreadable} snapshots could not be read"))
        } else if unscanned > 0 {
            Some(format!(
                "{unscanned} older snapshots were not scanned (limit {MAX_SNAPSHOTS} or time budget)"
            ))
        } else if with_deletes > 0 {
            Some(format!(
                "{with_deletes} snapshots have delete files, or do not say whether they do: deleted rows stay in the data files until those are rewritten"
            ))
        } else {
            None
        };
        out.erased = out.present_in.is_empty() && out.caveat.is_none();
        Ok(out)
    }
}

#[cfg(test)]
mod tests {
    use super::predicate;

    #[test]
    fn one_condition_on_the_table() {
        assert_eq!(
            predicate("customer_id = 'C1'").unwrap(),
            "customer_id = 'C1'"
        );
        for bad in [
            "id = 1; drop table t",
            "id in (select id from shop.orders)",
            "exists (select 1)",
            "count(*) > 0",
            "row_number() over () = 1",
        ] {
            assert!(predicate(bad).is_err(), "{bad}");
        }
    }
}
