//! Positive evidence: proof that named rules ran and passed, for a consumer who needs more than "no
//! blocking rule failed".
//!
//! A [`Requirement`] says what one use of a table needs. [`Requirement::verify`] compares it with a
//! report — fresh from [`Lens::check`](crate::session::Lens::check), or read from the JSON of a
//! server — and returns [`Evidence`], or every [`Gap`].
//!
//! ```
//! use berglens::evidence::Requirement;
//! # use berglens::quality::TableReport;
//! # fn decide(report: &TableReport, snapshot: i64) {
//! let daily_sales = Requirement {
//!     table: "marts.revenue_by_day".into(),
//!     table_uuid: None, // or the UUID of earlier evidence: a recreated table does not inherit it
//!     contract: "daily-gross-sales".into(),
//!     contract_version: "1.0.0".into(),
//!     snapshot_id: snapshot,
//!     rules: vec!["daily.grain".into(), "revenue_by_day.shop.required".into()],
//! };
//! match daily_sales.verify(report) {
//!     Ok(evidence) => println!("{} rules passed on {}", evidence.rules.len(), evidence.table_uuid),
//!     Err(gaps) => gaps.iter().for_each(|g| println!("{g}")),
//! }
//! # }
//! ```
//!
//! Evidence is a checked statement, not a signature: a report is as trustworthy as whoever sent it.

use std::collections::BTreeSet;
use std::fmt;

use serde::{Deserialize, Serialize};

use crate::quality::{Coverage, RuleResult, Status, TableReport};

/// What a consumer needs proven before using a table.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct Requirement {
    /// `namespace.table`.
    pub table: String,
    /// The Iceberg table UUID, when known.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub table_uuid: Option<String>,
    /// Contract id.
    pub contract: String,
    /// Contract version, exactly as written.
    pub contract_version: String,
    /// The snapshot that will be read (a string in JSON).
    #[serde(with = "crate::provenance::required_id")]
    pub snapshot_id: i64,
    /// Ids of the rules that must have passed; at least one.
    pub rules: Vec<String>,
}

/// Proof that every required rule passed on the whole of one snapshot.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct Evidence {
    /// `namespace.table`.
    pub table: String,
    /// The Iceberg table UUID.
    pub table_uuid: String,
    /// Contract id.
    pub contract: String,
    /// Contract version.
    pub contract_version: String,
    /// The snapshot (a string in JSON).
    #[serde(with = "crate::provenance::required_id")]
    pub snapshot_id: i64,
    /// The check run.
    pub run_id: String,
    /// When it finished (RFC 3339). Freshness was true then.
    pub finished_at: String,
    /// The required rules' results.
    pub rules: Vec<RuleResult>,
}

/// Why a report is no evidence.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(tag = "gap", rename_all = "kebab-case")]
pub enum Gap {
    /// The report is about something else, or does not say (`found` is absent).
    Mismatch {
        /// `table`, `table_uuid`, `contract`, `contract_version` or `snapshot_id`.
        field: String,
        /// What the requirement names; absent when any value would do.
        #[serde(default, skip_serializing_if = "Option::is_none")]
        expected: Option<String>,
        /// What the report names.
        #[serde(default, skip_serializing_if = "Option::is_none")]
        found: Option<String>,
    },
    /// The report does not cover the whole table.
    Coverage {
        /// What it covers.
        found: Coverage,
    },
    /// The requirement names no rules, so nothing could be proven.
    NoRules,
    /// The report has no such rule.
    Missing {
        /// Rule id.
        rule: String,
    },
    /// Several results share the id. Give each rule its own `id` in the contract.
    Duplicate {
        /// Rule id.
        rule: String,
    },
    /// The rule did not pass: it failed, could not run, or was skipped.
    NotPassed {
        /// The rule's result.
        #[serde(flatten)]
        result: Box<RuleResult>,
    },
}

impl fmt::Display for Gap {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Gap::Mismatch {
                field,
                expected,
                found,
            } => {
                let found = found.as_deref().unwrap_or("not in the report");
                match expected {
                    Some(e) => write!(f, "{field}: {found}, not {e}"),
                    None => write!(f, "{field}: {found}"),
                }
            }
            Gap::Coverage {
                found: Coverage::None,
            } => write!(f, "the table could not be loaded"),
            Gap::Coverage { .. } => write!(f, "checked over a restricted view, not the table"),
            Gap::NoRules => write!(f, "no rules are required, so nothing is proven"),
            Gap::Missing { rule } => write!(f, "{rule}: not in the report"),
            Gap::Duplicate { rule } => write!(f, "{rule}: several rules have this id"),
            Gap::NotPassed { result: r } => {
                write!(f, "{}: ", r.rule)?;
                match (r.status, &r.message, r.actual) {
                    (Status::Skipped, Some(m), _) => write!(f, "skipped: {m}"),
                    (_, Some(m), _) => write!(f, "{m}"),
                    (_, None, Some(v)) => write!(f, "{v} (expected {})", r.expected),
                    (_, None, None) => write!(f, "did not pass"),
                }
            }
        }
    }
}

impl Requirement {
    /// Evidence, if `report` covers the whole table this requirement names, at its contract version
    /// and snapshot, and every required rule passed exactly once; otherwise every gap.
    ///
    /// Other rules do not matter here, even failed ones: ask `report.publishable` for those.
    pub fn verify(&self, report: &TableReport) -> Result<Evidence, Vec<Gap>> {
        let mut gaps = Vec::new();
        let snapshot = report.snapshot_id.map(|s| s.to_string());
        for (field, expected, found) in [
            ("table", Some(&self.table), Some(&report.table)),
            (
                "table_uuid",
                self.table_uuid.as_ref(),
                report.table_uuid.as_ref(),
            ),
            ("contract", Some(&self.contract), Some(&report.contract)),
            (
                "contract_version",
                Some(&self.contract_version),
                Some(&report.contract_version),
            ),
            (
                "snapshot_id",
                Some(&self.snapshot_id.to_string()),
                snapshot.as_ref(),
            ),
        ] {
            if found.is_none() || expected.is_some_and(|e| Some(e) != found) {
                gaps.push(Gap::Mismatch {
                    field: field.into(),
                    expected: expected.cloned(),
                    found: found.cloned(),
                });
            }
        }
        if report.coverage != Coverage::Table {
            gaps.push(Gap::Coverage {
                found: report.coverage,
            });
        }
        if self.rules.is_empty() {
            gaps.push(Gap::NoRules);
        }
        let mut rules = Vec::new();
        for rule in self.rules.iter().collect::<BTreeSet<_>>() {
            let mut results = report.results.iter().filter(|r| r.rule == *rule);
            match (results.next(), results.next()) {
                (None, _) => gaps.push(Gap::Missing { rule: rule.clone() }),
                (_, Some(_)) => gaps.push(Gap::Duplicate { rule: rule.clone() }),
                (Some(r), None) if r.status == Status::Passed => rules.push(r.clone()),
                (Some(r), None) => gaps.push(Gap::NotPassed {
                    result: Box::new(r.clone()),
                }),
            }
        }
        match (&report.table_uuid, gaps.is_empty()) {
            (Some(uuid), true) => Ok(Evidence {
                table: report.table.clone(),
                table_uuid: uuid.clone(),
                contract: report.contract.clone(),
                contract_version: report.contract_version.clone(),
                snapshot_id: self.snapshot_id,
                run_id: report.run_id.clone(),
                finished_at: report.finished_at.clone(),
                rules,
            }),
            _ => Err(gaps),
        }
    }
}
