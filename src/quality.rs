//! Data-contract quality checks (ODCS 3.x) run against the lake under the caller's identity.
//!
//! Each rule becomes one SQL query built from quoted identifiers and printed literals, executed
//! through [`Lens::query`] — so restrictions, read-only planning and budgets apply. `rowCount` is
//! answered from the snapshot summary when that is exact (no delete files, no restrictions on the
//! caller); every other rule scans. A rule that cannot be evaluated is an error, never a pass.

use std::collections::HashMap;
use std::path::{Path, PathBuf};
use std::time::Instant;

use arrow::array::{Array, AsArray};
use arrow::datatypes::DataType;
use serde::{Deserialize, Serialize};
use serde_json::Value;

use iceberg::spec::SnapshotRef;

use crate::catalog::{LoadedTable, Planning};
use crate::error::{Error, Result};
use crate::identity::CatalogCredential;
use crate::semantic::expr::{quoted, string_literal};
use crate::session::{CATALOG_NAME, Lens};
use crate::trace::Correlation;

/// An ODCS data contract: only the parts berglens executes.
#[derive(Debug, Clone, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct Contract {
    /// `v3.x`.
    #[serde(default)]
    pub api_version: Option<String>,
    /// `DataContract`.
    #[serde(default)]
    pub kind: Option<String>,
    /// Contract id.
    #[serde(default)]
    pub id: Option<String>,
    /// Contract name.
    #[serde(default)]
    pub name: Option<String>,
    /// Contract version.
    #[serde(default)]
    pub version: Option<String>,
    /// Servers.
    #[serde(default)]
    pub servers: Vec<Server>,
    /// Schema objects (tables).
    #[serde(default)]
    pub schema: Vec<SchemaObject>,
    /// Service-level agreements; `latency`, `frequency` and `retention` are checked.
    #[serde(default)]
    pub sla_properties: Vec<Sla>,
}

/// An ODCS `slaProperties` entry.
#[derive(Debug, Clone, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct Sla {
    /// Stable id.
    #[serde(default)]
    pub id: Option<String>,
    /// `latency`, `frequency`, `retention`, … (case-insensitive, with ODCS abbreviations).
    pub property: String,
    /// The agreed value (a number of `unit`s).
    #[serde(default)]
    pub value: Option<Value>,
    /// `d`, `h`, `y`, …
    #[serde(default)]
    pub unit: Option<String>,
    /// `object.column` (or `column` in a one-object contract).
    #[serde(default)]
    pub element: Option<String>,
}

/// The SLA properties berglens can measure on a table.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Timeliness {
    /// Age of the newest data (or of the last commit without an element).
    Latency,
    /// Time since the last commit.
    Frequency,
    /// Age of the oldest data.
    Retention,
}

impl Timeliness {
    fn parse(property: &str) -> Option<Self> {
        Some(match property.to_ascii_lowercase().as_str() {
            "latency" | "ly" | "freshness" => Self::Latency,
            "frequency" | "fy" => Self::Frequency,
            "retention" | "re" => Self::Retention,
            _ => return None,
        })
    }

    fn name(self) -> &'static str {
        match self {
            Self::Latency => "latency",
            Self::Frequency => "frequency",
            Self::Retention => "retention",
        }
    }
}

/// An age for people: `42 s`, `12 min`, `3.5 h`, `323 d`.
pub fn human_age(secs: f64) -> String {
    match secs.abs() {
        s if s < 60.0 => format!("{secs:.0} s"),
        s if s < 3_600.0 => format!("{:.0} min", secs / 60.0),
        s if s < 86_400.0 => format!("{:.1} h", secs / 3_600.0),
        _ => format!("{:.1} d", secs / 86_400.0),
    }
}

/// Seconds in one `unit` (ISO-style abbreviations; a month is 30 days, a year 365).
pub fn unit_seconds(unit: &str) -> Option<f64> {
    const D: f64 = 86_400.0;
    Some(match unit.to_ascii_lowercase().as_str() {
        "s" | "sec" | "second" | "seconds" => 1.0,
        "min" | "minute" | "minutes" => 60.0,
        "h" | "hr" | "hour" | "hours" => 3_600.0,
        "d" | "day" | "days" => D,
        "w" | "wk" | "week" | "weeks" => 7.0 * D,
        "mo" | "month" | "months" => 30.0 * D,
        "y" | "yr" | "year" | "years" => 365.0 * D,
        _ => return None,
    })
}

impl Contract {
    /// Whether an SLA applies to `o`, and on which column: `None` when it names another object.
    fn sla_target(
        &self,
        o: &SchemaObject,
        sla: &Sla,
    ) -> Option<std::result::Result<Option<String>, String>> {
        let Some(e) = sla.element.as_deref().map(str::trim) else {
            return Some(Ok(None));
        };
        let column = |name: &str| {
            o.properties
                .iter()
                .find(|p| p.name == name)
                .map_or(name, Property::column)
                .to_string()
        };
        match e.split_once('.') {
            Some((obj, col)) => {
                let is = |x: &SchemaObject| {
                    x.name == obj
                        || x.physical_name
                            .as_deref()
                            .is_some_and(|p| p.rsplit('.').next() == Some(obj))
                };
                if is(o) {
                    Some(Ok(Some(column(col))))
                } else if self.schema.iter().any(is) {
                    None
                } else {
                    Some(Err(format!("element {e} names no object of this contract")))
                }
            }
            None if self.schema.len() == 1 => Some(Ok(Some(column(e)))),
            None => Some(Err(format!(
                "element {e} must be object.column: the contract has several objects"
            ))),
        }
    }

    /// How many SLAs berglens checks on `o`.
    pub fn checked_slas(&self, o: &SchemaObject) -> usize {
        self.sla_properties
            .iter()
            .filter(|s| Timeliness::parse(&s.property).is_some() && self.sla_target(o, s).is_some())
            .count()
    }

    /// Whether any timeliness SLA applies to `o` (the scheduler re-checks those every interval).
    pub fn has_timeliness(&self, o: &SchemaObject) -> bool {
        self.sla_properties.iter().any(|s| {
            Timeliness::parse(&s.property).is_some_and(|k| k != Timeliness::Retention)
                && self.sla_target(o, s).is_some()
        })
    }
}

/// A server entry.
#[derive(Debug, Clone, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct Server {
    /// `iceberg`, `postgres`, …
    #[serde(rename = "type", default)]
    pub kind: Option<String>,
    /// Iceberg namespace (dotted levels).
    #[serde(default)]
    pub namespace: Option<String>,
    /// Some contracts use `schema` for the namespace.
    #[serde(default)]
    pub schema: Option<String>,
}

/// A schema object (a table).
#[derive(Debug, Clone, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct SchemaObject {
    /// Logical name.
    pub name: String,
    /// Physical name (`table` or `namespace.table`).
    #[serde(default)]
    pub physical_name: Option<String>,
    /// Properties (columns).
    #[serde(default)]
    pub properties: Vec<Property>,
    /// Table-level rules.
    #[serde(default)]
    pub quality: Vec<Rule>,
}

/// A property (a column).
#[derive(Debug, Clone, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct Property {
    /// Logical name.
    pub name: String,
    /// Physical column name.
    #[serde(default)]
    pub physical_name: Option<String>,
    /// Not null.
    #[serde(default)]
    pub required: bool,
    /// Unique.
    #[serde(default)]
    pub unique: bool,
    /// Column-level rules.
    #[serde(default)]
    pub quality: Vec<Rule>,
}

impl Property {
    fn column(&self) -> &str {
        self.physical_name.as_deref().unwrap_or(&self.name)
    }
}

/// A quality rule (ODCS `quality[]` entry).
#[derive(Debug, Clone, Default, Deserialize, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct Rule {
    /// Rule id.
    #[serde(default)]
    pub id: Option<String>,
    /// Display name.
    #[serde(default)]
    pub name: Option<String>,
    /// `library` (default with `metric`), `sql`, `text`, `custom`.
    #[serde(rename = "type", default)]
    pub kind: Option<String>,
    /// Library metric.
    #[serde(default, alias = "rule")]
    pub metric: Option<String>,
    /// Metric arguments.
    #[serde(default)]
    pub arguments: HashMap<String, Value>,
    /// SQL query (`type: sql`).
    #[serde(default)]
    pub query: Option<String>,
    /// `rows` or `percent`.
    #[serde(default)]
    pub unit: Option<String>,
    /// Quality dimension.
    #[serde(default)]
    pub dimension: Option<String>,
    /// Severity (free text).
    #[serde(default)]
    pub severity: Option<String>,
    /// Description.
    #[serde(default)]
    pub description: Option<String>,
    /// For `type: custom`: the engine that runs it (`berglens` for berglens's own rules).
    #[serde(default)]
    pub engine: Option<String>,
    /// For `type: custom`: what to run (`rowCountChange`).
    #[serde(default)]
    pub implementation: Option<Value>,
    #[serde(default)]
    must_be: Option<Value>,
    #[serde(default)]
    must_not_be: Option<Value>,
    #[serde(default)]
    must_be_greater_than: Option<f64>,
    #[serde(default, alias = "mustBeGreaterThanOrEqualTo")]
    must_be_greater_or_equal_to: Option<f64>,
    #[serde(default)]
    must_be_less_than: Option<f64>,
    #[serde(default, alias = "mustBeLessThanOrEqualTo")]
    must_be_less_or_equal_to: Option<f64>,
    #[serde(default)]
    must_be_between: Option<[f64; 2]>,
    #[serde(default)]
    must_not_be_between: Option<[f64; 2]>,
}

/// Outcome of one rule.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize)]
#[serde(rename_all = "lowercase")]
pub enum Status {
    /// Met.
    Passed,
    /// Not met.
    Failed,
    /// Could not be evaluated.
    Error,
    /// Not executable (`text`, `custom`).
    Skipped,
}

/// The result of one rule.
#[derive(Debug, Clone, Serialize)]
pub struct RuleResult {
    /// Stable id: the rule's `id`, or `object.property.metric`.
    pub rule: String,
    /// Column, when column-level.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub property: Option<String>,
    /// Metric or `sql`.
    pub metric: String,
    /// Quality dimension.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub dimension: Option<String>,
    /// Severity as written.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub severity: Option<String>,
    /// Whether a failure blocks a verdict.
    pub blocking: bool,
    /// Outcome.
    pub status: Status,
    /// Measured value.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub actual: Option<f64>,
    /// The expectation, e.g. `= 0`, `between 100 and 120`.
    pub expected: String,
    /// `metadata` or `scan`.
    pub source: &'static str,
    /// Unit of `actual` and `expected`: `percent`, `rows`, or an SLA's time unit.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub unit: Option<String>,
    /// Why it errored or was skipped.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub message: Option<String>,
}

/// The checks of one contract object on one table.
#[derive(Debug, Clone, Serialize)]
pub struct TableReport {
    /// Contract id (or name).
    pub contract: String,
    /// Contract version.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub contract_version: Option<String>,
    /// `namespace.table`.
    pub table: String,
    /// The branch or tag checked, when one was asked for (write-audit-publish).
    #[serde(rename = "ref", skip_serializing_if = "Option::is_none")]
    pub reference: Option<String>,
    /// Snapshot checked (a string in JSON). Every rule reads exactly this snapshot.
    #[serde(serialize_with = "crate::provenance::id_as_string")]
    pub snapshot_id: Option<i64>,
    /// Rules.
    pub results: Vec<RuleResult>,
    /// No blocking failure or error.
    pub publishable: bool,
    /// Run id (also the OpenLineage runId).
    pub run_id: String,
    /// When the run finished (RFC 3339).
    pub finished_at: String,
    /// Wall-clock time.
    pub elapsed_ms: u64,
    /// Whether the caller's view was restricted.
    pub restricted: bool,
    /// Whether the report describes the table itself: it loaded, without restrictions. Only such
    /// reports notify owners or set the publishable gauge.
    #[serde(skip)]
    pub describes_table: bool,
}

/// The newest snapshot of `main` that passed its contracts.
#[derive(Debug, Clone, Serialize)]
pub struct LastPublishable {
    /// `namespace.table`.
    pub table: String,
    /// The snapshot, or `None` when none of the checked ones passed (a string in JSON).
    #[serde(serialize_with = "crate::provenance::id_as_string")]
    pub snapshot_id: Option<i64>,
    /// When it was committed (RFC 3339).
    #[serde(skip_serializing_if = "Option::is_none")]
    pub committed_at: Option<String>,
    /// Newer snapshots of `main` that are not publishable.
    pub behind: usize,
    /// Snapshots checked.
    pub checked: usize,
    /// Whether the checks ran over a restricted view.
    pub restricted: bool,
}

/// Loaded contracts.
#[derive(Debug, Clone, Default)]
pub struct Contracts {
    contracts: Vec<Contract>,
}

impl Contracts {
    /// Load ODCS files: each file path as given, and `*.odcs.{yaml,yml}` under directories.
    pub fn load(paths: &[PathBuf]) -> Result<Self> {
        let mut files = Vec::new();
        for p in paths {
            collect(p, &mut files)?;
        }
        files.sort();
        let mut contracts = Vec::new();
        for f in files {
            let text = std::fs::read_to_string(&f)
                .map_err(|e| Error::Config(format!("{}: {e}", f.display())))?;
            let c: Contract = serde_saphyr::from_str(&text)
                .map_err(|e| Error::Config(format!("{}: {e}", f.display())))?;
            if c.kind.as_deref().is_some_and(|k| k != "DataContract") {
                continue;
            }
            if let Some(v) = &c.api_version
                && !v.starts_with("v3")
            {
                return Err(Error::Config(format!(
                    "{}: ODCS {v} is not supported (v3.x)",
                    f.display()
                )));
            }
            contracts.push(c);
        }
        Ok(Self { contracts })
    }

    /// From parsed contracts.
    pub fn from_contracts(contracts: Vec<Contract>) -> Self {
        Self { contracts }
    }

    /// All contracts.
    pub fn all(&self) -> &[Contract] {
        &self.contracts
    }

    /// Whether none are loaded.
    pub fn is_empty(&self) -> bool {
        self.contracts.is_empty()
    }

    /// `(contract, object, ns levels, table)` for every schema object, optionally filtered.
    pub fn targets(
        &self,
        contract: Option<&str>,
        table: Option<&str>,
    ) -> Vec<(&Contract, &SchemaObject, Vec<String>, String)> {
        let mut out = Vec::new();
        for c in &self.contracts {
            if contract.is_some_and(|x| Some(x) != c.id.as_deref() && Some(x) != c.name.as_deref())
            {
                continue;
            }
            let ns = c
                .servers
                .iter()
                .find(|s| s.kind.as_deref() == Some("iceberg"))
                .or_else(|| c.servers.first())
                .and_then(|s| s.namespace.clone().or_else(|| s.schema.clone()));
            for o in &c.schema {
                let physical = o.physical_name.clone().unwrap_or_else(|| o.name.clone());
                let full = match (&ns, physical.contains('.')) {
                    (_, true) | (None, _) => physical.clone(),
                    (Some(n), false) => format!("{n}.{physical}"),
                };
                let mut parts: Vec<String> = full.split('.').map(str::to_string).collect();
                let tbl = parts.pop().unwrap_or_default();
                if table.is_some_and(|t| t != full) {
                    continue;
                }
                out.push((c, o, parts, tbl));
            }
        }
        out
    }
}

fn collect(p: &Path, out: &mut Vec<PathBuf>) -> Result<()> {
    let meta = std::fs::metadata(p)
        .map_err(|e| Error::Config(format!("contract path {}: {e}", p.display())))?;
    if meta.is_dir() {
        for e in std::fs::read_dir(p)
            .map_err(|e| Error::Config(format!("{}: {e}", p.display())))?
            .flatten()
        {
            let path = e.path();
            let name = path
                .file_name()
                .and_then(|n| n.to_str())
                .unwrap_or_default()
                .to_ascii_lowercase();
            if path.is_dir() {
                collect(&path, out)?;
            } else if name.ends_with(".odcs.yaml") || name.ends_with(".odcs.yml") {
                out.push(path);
            }
        }
    } else {
        out.push(p.to_path_buf());
    }
    Ok(())
}

fn blocking(sev: Option<&str>) -> bool {
    !matches!(
        sev.map(str::to_ascii_lowercase).as_deref(),
        Some("warning" | "warn" | "info" | "low" | "minor")
    )
}

fn num(v: &Value) -> Option<f64> {
    match v {
        Value::Number(n) => n.as_f64(),
        Value::Bool(b) => Some(f64::from(u8::from(*b))),
        _ => None,
    }
}

/// A comparison against the measured value.
type Check = Box<dyn Fn(f64) -> bool + Send>;

impl Rule {
    fn has_expectation(&self) -> bool {
        self.must_be.is_some()
            || self.must_not_be.is_some()
            || self.must_be_between.is_some()
            || self.must_not_be_between.is_some()
            || self.must_be_greater_than.is_some()
            || self.must_be_greater_or_equal_to.is_some()
            || self.must_be_less_than.is_some()
            || self.must_be_less_or_equal_to.is_some()
    }

    /// `(expectation text, check)`. Library metrics default to `= 0`, rowCount to `> 0`.
    fn expectation(&self, default_zero: bool) -> (String, Check) {
        if let Some(v) = self.must_be.as_ref().and_then(num) {
            return (format!("= {v}"), Box::new(move |a| (a - v).abs() < 1e-9));
        }
        if let Some(v) = self.must_not_be.as_ref().and_then(num) {
            return (format!("≠ {v}"), Box::new(move |a| (a - v).abs() >= 1e-9));
        }
        if let Some([lo, hi]) = self.must_be_between {
            return (
                format!("between {lo} and {hi}"),
                Box::new(move |a| a >= lo && a <= hi),
            );
        }
        if let Some([lo, hi]) = self.must_not_be_between {
            return (
                format!("not between {lo} and {hi}"),
                Box::new(move |a| a < lo || a > hi),
            );
        }
        let mut parts: Vec<(String, Check)> = Vec::new();
        if let Some(v) = self.must_be_greater_than {
            parts.push((format!("> {v}"), Box::new(move |a| a > v)));
        }
        if let Some(v) = self.must_be_greater_or_equal_to {
            parts.push((format!("≥ {v}"), Box::new(move |a| a >= v)));
        }
        if let Some(v) = self.must_be_less_than {
            parts.push((format!("< {v}"), Box::new(move |a| a < v)));
        }
        if let Some(v) = self.must_be_less_or_equal_to {
            parts.push((format!("≤ {v}"), Box::new(move |a| a <= v)));
        }
        if parts.is_empty() {
            return if default_zero {
                ("= 0".into(), Box::new(|a| a == 0.0))
            } else {
                ("> 0".into(), Box::new(|a| a > 0.0))
            };
        }
        let text = parts
            .iter()
            .map(|p| p.0.clone())
            .collect::<Vec<_>>()
            .join(" and ");
        let checks: Vec<Check> = parts.into_iter().map(|p| p.1).collect();
        (text, Box::new(move |a| checks.iter().all(|c| c(a))))
    }
}

/// A compiled check: SQL returning `(bad, total)` or one value.
enum Plan {
    /// `SELECT bad, total`; actual = bad (rows) or bad/total*100 (percent).
    Ratio(String),
    /// `SELECT value`.
    Value(String),
    /// rowCount: metadata when exact, else this SQL.
    RowCount(String),
    /// Row-count change from the parent snapshot (`custom`, engine `berglens`).
    RowCountChange,
    /// Not executable.
    Skip(String),
    /// Invalid rule.
    Invalid(String),
}

fn literal(v: &Value) -> Option<String> {
    match v {
        Value::String(s) => Some(string_literal(s).to_string()),
        Value::Number(n) => Some(n.to_string()),
        Value::Bool(b) => Some(b.to_string()),
        _ => None,
    }
}

fn compile(
    rule: &Rule,
    table: &str,
    column: Option<&str>,
    object: &SchemaObject,
    on_ref: bool,
) -> Plan {
    let col = column.map(|c| quoted(c).to_string());
    let kind = rule.kind.as_deref().unwrap_or(if rule.metric.is_some() {
        "library"
    } else if rule.query.is_some() {
        "sql"
    } else {
        "text"
    });
    match kind {
        "custom"
            if rule.engine.as_deref() == Some("berglens")
                && rule.implementation.as_ref().and_then(Value::as_str)
                    == Some("rowCountChange") =>
        {
            return if rule.has_expectation() {
                Plan::RowCountChange
            } else {
                Plan::Invalid("rowCountChange needs a comparison (mustBeBetween, …)".into())
            };
        }
        "custom" if rule.engine.as_deref() == Some("berglens") => {
            return Plan::Invalid(format!(
                "unknown berglens rule {}; berglens implements rowCountChange",
                rule.implementation
                    .as_ref()
                    .map(Value::to_string)
                    .unwrap_or_default()
            ));
        }
        "text" | "custom" => {
            return Plan::Skip(format!("{kind} rules are not executable by berglens"));
        }
        "sql" => {
            let Some(q) = &rule.query else {
                return Plan::Invalid("sql rule without query".into());
            };
            // On a ref, a query that names the table itself would read main and report it as the
            // ref: only the placeholder reaches the checked snapshot.
            if on_ref && !q.contains("{object}") && !q.contains("{table}") {
                return Plan::Invalid(
                    "on a ref, a sql rule must name its table as {object} so it reads that snapshot"
                        .into(),
                );
            }
            let mut sql = q.replace("{object}", table).replace("{table}", table);
            if let Some(c) = &col {
                sql = sql.replace("{property}", c).replace("{column}", c);
            }
            return Plan::Value(sql);
        }
        "library" => {}
        other => return Plan::Invalid(format!("unknown rule type {other}")),
    }
    let Some(metric) = rule.metric.as_deref() else {
        return Plan::Invalid("library rule without metric".into());
    };
    match (metric, &col) {
        ("rowCount", _) => Plan::RowCount(format!("SELECT COUNT(*) FROM {table}")),
        ("nullValues", Some(c)) => Plan::Ratio(format!(
            "SELECT COUNT(*) FILTER (WHERE {c} IS NULL), COUNT(*) FROM {table}"
        )),
        ("missingValues", Some(c)) => {
            let list: Vec<String> = rule
                .arguments
                .get("missingValues")
                .and_then(Value::as_array)
                .map(|a| a.iter().filter_map(literal).collect())
                .unwrap_or_default();
            let cond = if list.is_empty() {
                format!("{c} IS NULL")
            } else {
                format!(
                    "{c} IS NULL OR CAST({c} AS VARCHAR) IN ({})",
                    list.join(", ")
                )
            };
            Plan::Ratio(format!(
                "SELECT COUNT(*) FILTER (WHERE {cond}), COUNT(*) FROM {table}"
            ))
        }
        ("invalidValues", Some(c)) => {
            if let Some(list) = rule.arguments.get("validValues").and_then(Value::as_array) {
                let vals: Vec<String> = list.iter().filter_map(literal).collect();
                let null_ok = list.iter().any(Value::is_null);
                let cond = format!(
                    "({c} IS NULL AND NOT {null_ok}) OR ({c} IS NOT NULL AND CAST({c} AS VARCHAR) NOT IN ({}))",
                    if vals.is_empty() {
                        "NULL".to_string()
                    } else {
                        vals.join(", ")
                    }
                );
                Plan::Ratio(format!(
                    "SELECT COUNT(*) FILTER (WHERE {cond}), COUNT(*) FROM {table}"
                ))
            } else if let Some(p) = rule.arguments.get("pattern").and_then(Value::as_str) {
                Plan::Ratio(format!(
                    "SELECT COUNT(*) FILTER (WHERE {c} IS NOT NULL AND NOT regexp_like(CAST({c} AS VARCHAR), {})), COUNT(*) FROM {table}",
                    string_literal(p)
                ))
            } else {
                Plan::Invalid(
                    "invalidValues needs arguments.validValues or arguments.pattern".into(),
                )
            }
        }
        ("duplicateValues", Some(c)) => Plan::Ratio(format!(
            "SELECT COUNT({c}) - COUNT(DISTINCT {c}), COUNT(*) FROM {table}"
        )),
        ("duplicateValues", None) => {
            let props: Vec<String> = rule
                .arguments
                .get("properties")
                .and_then(Value::as_array)
                .map(|a| {
                    a.iter()
                        .filter_map(Value::as_str)
                        .map(|p| {
                            object
                                .properties
                                .iter()
                                .find(|x| x.name == p)
                                .map(|x| x.column().to_string())
                                .unwrap_or_else(|| p.to_string())
                        })
                        .map(|p| quoted(&p).to_string())
                        .collect()
                })
                .unwrap_or_default();
            if props.is_empty() {
                return Plan::Invalid(
                    "table-level duplicateValues needs arguments.properties".into(),
                );
            }
            let cols = props.join(", ");
            Plan::Ratio(format!(
                "SELECT (SELECT COUNT(*) FROM {table}) - (SELECT COUNT(*) FROM (SELECT DISTINCT {cols} FROM {table})), (SELECT COUNT(*) FROM {table})"
            ))
        }
        (m, None) if m != "rowCount" => Plan::Invalid(format!("{m} applies to a property")),
        (m, _) => Plan::Invalid(format!("unknown metric {m}")),
    }
}

/// Null counts of one snapshot from its manifests: per field id, the sum over live data files and
/// how many files recorded one.
#[derive(Debug, Default)]
struct NullStats {
    files: usize,
    rows: u64,
    nulls: HashMap<i32, (u64, usize)>,
}

impl NullStats {
    /// `nulls` or `nulls / rows · 100` for a field — only when every file counted it.
    fn measure(&self, field: i32, percent: bool) -> Option<f64> {
        let &(n, files) =
            self.nulls
                .get(&field)
                .or(if self.files == 0 { Some(&(0, 0)) } else { None })?;
        if files != self.files {
            return None;
        }
        Some(if !percent {
            n as f64
        } else if self.rows == 0 {
            0.0
        } else {
            n as f64 * 100.0 / self.rows as f64
        })
    }
}

/// When data last arrived: the newest `append` or `overwrite` in the snapshot's ancestry, so a
/// compaction or a delete does not make a stale table look fresh. Milliseconds since the epoch.
fn last_data_commit(t: &LoadedTable, s: &SnapshotRef) -> std::result::Result<i64, String> {
    use iceberg::spec::Operation;
    let mut cur = s.clone();
    loop {
        if matches!(
            cur.summary().operation,
            Operation::Append | Operation::Overwrite
        ) {
            return Ok(cur.timestamp_ms());
        }
        cur = cur
            .parent_snapshot_id()
            .and_then(|p| t.metadata.snapshot_by_id(p))
            .cloned()
            .ok_or("no commit that added data is left in the table's history")?;
    }
}

/// `"iceberg"."ns"."table"`, or `"…"."table@snapshot-id=<id>"` pinned to a snapshot (never a ref
/// or a table that happens to be named like one).
pub(crate) fn pinned(ns: &[String], tbl: &str, snapshot: Option<i64>) -> String {
    let name = match snapshot {
        Some(id) => format!("{tbl}@snapshot-id={id}"),
        None => tbl.to_string(),
    };
    format!(
        "{}.{}.{}",
        quoted(CATALOG_NAME),
        quoted(&ns.join(".")),
        quoted(&name)
    )
}

/// The snapshot's row count from its summary, when that is exact for this caller: no
/// restrictions (a restricted caller counts only their rows) and no delete files.
fn metadata_count(t: &LoadedTable, s: &SnapshotRef) -> Option<f64> {
    let summary = &s.summary().additional_properties;
    let no_deletes = summary.get("total-delete-files").is_none_or(|v| v == "0");
    if !t.restrictions.is_empty() || !no_deletes {
        return None;
    }
    summary.get("total-records")?.parse().ok()
}

fn first_number(out: &crate::session::QueryOutput, col: usize) -> std::result::Result<f64, String> {
    opt_number(out, col)?.ok_or_else(|| "the query returned NULL".into())
}

/// The first row's value in `col`; `None` for NULL.
fn opt_number(
    out: &crate::session::QueryOutput,
    col: usize,
) -> std::result::Result<Option<f64>, String> {
    let b = out
        .batches
        .iter()
        .find(|b| b.num_rows() > 0)
        .ok_or("the query returned no row")?;
    if b.num_columns() <= col {
        return Err("the query returned too few columns".into());
    }
    let a = b.column(col);
    if a.is_null(0) {
        return Ok(None);
    }
    let f = match a.data_type() {
        DataType::Boolean => f64::from(u8::from(a.as_boolean().value(0))),
        t if t.is_numeric() => {
            let c = arrow::compute::cast(a, &DataType::Float64).map_err(|e| e.to_string())?;
            c.as_primitive::<arrow::datatypes::Float64Type>().value(0)
        }
        t => return Err(format!("the query returned {t}, not a number")),
    };
    Ok(Some(f))
}

impl Lens {
    /// Walk `main` back from its current snapshot and return the newest one every matching contract
    /// passes: at most `depth` (≤ 50) snapshots, within the request's time budget overall. The
    /// checks are not reported anywhere — they describe history.
    pub async fn last_publishable(
        &self,
        contracts: &Contracts,
        table: &str,
        depth: usize,
        credential: CatalogCredential,
        corr: Correlation,
    ) -> Result<LastPublishable> {
        if contracts.targets(None, Some(table)).is_empty() {
            return Err(Error::Config(format!(
                "no data contract covers {table}: there is nothing to pass"
            )));
        }
        let (ns, name) = table
            .rsplit_once('.')
            .ok_or_else(|| Error::Config(format!("{table}: use namespace.table")))?;
        let ns: Vec<String> = ns.split('.').map(str::to_string).collect();
        let loaded = self
            .load_table(credential.clone(), corr.clone(), &ns, name)
            .await?;
        let deadline = Instant::now() + self.timeout();
        let mut out = LastPublishable {
            table: table.to_string(),
            snapshot_id: None,
            committed_at: None,
            behind: 0,
            checked: 0,
            restricted: !loaded.restrictions.is_empty(),
        };
        let mut next = loaded.metadata.current_snapshot().cloned();
        while let Some(snap) = next {
            if out.checked >= depth.clamp(1, 50) || Instant::now() >= deadline {
                break;
            }
            let at = format!("snapshot-id={}", snap.snapshot_id());
            // The walk as a whole keeps to one time budget, not one per check.
            let Ok(reports) = tokio::time::timeout_at(
                deadline.into(),
                self.check(
                    contracts,
                    None,
                    Some(table),
                    Some(&at),
                    credential.clone(),
                    corr.clone(),
                ),
            )
            .await
            else {
                break;
            };
            let reports = reports?;
            out.checked += 1;
            if reports.iter().all(|r| r.publishable) {
                out.snapshot_id = Some(snap.snapshot_id());
                out.committed_at = jiff::Timestamp::from_millisecond(snap.timestamp_ms())
                    .ok()
                    .map(|t| t.to_string());
                return Ok(out);
            }
            out.behind += 1;
            next = snap
                .parent_snapshot_id()
                .and_then(|p| loaded.metadata.snapshot_by_id(p))
                .cloned();
        }
        Ok(out)
    }

    /// Run the checks of the matching contract objects under `credential`, at the table's current
    /// snapshot or at `reference` (a branch, tag or snapshot id).
    pub async fn check(
        &self,
        contracts: &Contracts,
        contract: Option<&str>,
        table: Option<&str>,
        reference: Option<&str>,
        credential: CatalogCredential,
        corr: Correlation,
    ) -> Result<Vec<TableReport>> {
        let targets = contracts.targets(contract, table);
        if targets.is_empty() {
            return Err(Error::Config(match (contract, table) {
                (None, None) => {
                    "no data contracts loaded (set quality.contracts or BERGLENS_CONTRACTS)".into()
                }
                _ => "no contract object matches".into(),
            }));
        }
        // Four objects at a time: a whole-lake check stays bounded, and the order is kept.
        let mut reports = Vec::with_capacity(targets.len());
        for chunk in targets.chunks(4) {
            reports.extend(
                futures::future::join_all(chunk.iter().map(|(c, o, ns, tbl)| {
                    self.check_object(c, o, (ns, tbl), reference, credential.clone(), corr.clone())
                }))
                .await,
            );
        }
        Ok(reports)
    }

    async fn check_object(
        &self,
        c: &Contract,
        o: &SchemaObject,
        (ns, tbl): (&[String], &str),
        reference: Option<&str>,
        cred: CatalogCredential,
        corr: Correlation,
    ) -> TableReport {
        let started = Instant::now();
        let display = format!("{}.{tbl}", ns.join("."));
        let mut results = Vec::new();
        let loaded = self
            .load_table(cred.clone(), corr.clone(), ns, tbl)
            .await
            .and_then(|t| {
                // The snapshot to check: the ref's, or the current one. A ref that does not
                // resolve is an error, never a fallback to main.
                let snap = match reference {
                    None => t.metadata.current_snapshot().cloned(),
                    Some(r) => Some(
                        match r.strip_prefix("snapshot-id=") {
                            // An explicit snapshot id is never a ref.
                            Some(id) => {
                                id.parse().ok().and_then(|id| t.metadata.snapshot_by_id(id))
                            }
                            None => t.metadata.snapshot_for_ref(r).or_else(|| {
                                r.parse().ok().and_then(|id| t.metadata.snapshot_by_id(id))
                            }),
                        }
                        .cloned()
                        .ok_or_else(|| {
                            Error::Sql(format!("{display} has no branch, tag or snapshot '{r}'"))
                        })?,
                    ),
                };
                Ok((t, snap))
            });
        // Every rule reads the snapshot the report names, even if the branch moves meanwhile.
        let table_ref = pinned(
            ns,
            tbl,
            loaded
                .as_ref()
                .ok()
                .and_then(|(_, s)| s.as_ref())
                .map(|s| s.snapshot_id()),
        );
        let (snapshot_id, exact_count, restricted) = match &loaded {
            Ok((t, snap)) => (
                snap.as_ref().map(|s| s.snapshot_id()),
                match snap {
                    None if t.restrictions.is_empty() => Some(0.0),
                    None => None,
                    Some(s) => metadata_count(t, s),
                },
                !t.restrictions.is_empty(),
            ),
            Err(_) => (None, None, false),
        };
        // (rule, column, display property)
        let mut rules: Vec<(Rule, Option<String>, Option<String>)> =
            o.quality.iter().map(|r| (r.clone(), None, None)).collect();
        for p in &o.properties {
            if p.required {
                rules.push((
                    Rule {
                        id: Some(format!("{}.{}.required", o.name, p.name)),
                        metric: Some("nullValues".into()),
                        dimension: Some("completeness".into()),
                        ..Default::default()
                    },
                    Some(p.column().to_string()),
                    Some(p.name.clone()),
                ));
            }
            if p.unique {
                rules.push((
                    Rule {
                        id: Some(format!("{}.{}.unique", o.name, p.name)),
                        metric: Some("duplicateValues".into()),
                        dimension: Some("uniqueness".into()),
                        ..Default::default()
                    },
                    Some(p.column().to_string()),
                    Some(p.name.clone()),
                ));
            }
            for r in &p.quality {
                rules.push((
                    r.clone(),
                    Some(p.column().to_string()),
                    Some(p.name.clone()),
                ));
            }
        }
        // Manifest null counts, read at most once per report.
        let mut nulls: Option<Option<NullStats>> = None;
        for (rule, column, prop) in rules {
            // berglens's own custom rules are named by what they measure (`rowCountChange`).
            let own = (rule.engine.as_deref() == Some("berglens"))
                .then(|| {
                    rule.implementation
                        .as_ref()
                        .and_then(Value::as_str)
                        .map(String::from)
                })
                .flatten();
            let metric = rule
                .metric
                .clone()
                .or(own)
                .unwrap_or_else(|| rule.kind.clone().unwrap_or_else(|| "sql".into()));
            let id = rule.id.clone().unwrap_or_else(|| match &prop {
                Some(p) => format!("{}.{p}.{metric}", o.name),
                None => format!("{}.{metric}", o.name),
            });
            let library =
                rule.metric.is_some() && rule.kind.as_deref().unwrap_or("library") == "library";
            let (expected, ok) = rule.expectation(library && metric != "rowCount");
            let mut res = RuleResult {
                rule: id,
                property: prop.clone(),
                metric: metric.clone(),
                dimension: rule.dimension.clone(),
                severity: rule.severity.clone(),
                blocking: blocking(rule.severity.as_deref()),
                status: Status::Error,
                actual: None,
                expected,
                source: "scan",
                message: None,
                unit: rule.unit.clone(),
            };
            if let Err(e) = &loaded {
                res.message = Some(e.to_string());
                results.push(res);
                continue;
            }
            let percent = rule.unit.as_deref() == Some("percent");
            // nullValues on a top-level primitive column: from manifest statistics when exact.
            if library
                && metric == "nullValues"
                && let (Some(col), Ok((t, Some(snap)))) = (&column, &loaded)
                && let Some(field) = snap.schema(&t.metadata).ok().and_then(|sc| {
                    sc.field_by_name(col)
                        .filter(|f| f.field_type.is_primitive())
                        .map(|f| f.id)
                })
            {
                if nulls.is_none() {
                    nulls = Some(self.null_stats(t, snap).await);
                }
                if let Some(v) = nulls
                    .as_ref()
                    .and_then(|n| n.as_ref()?.measure(field, percent))
                {
                    res.source = "metadata";
                    res.actual = Some(v);
                    res.status = if ok(v) {
                        Status::Passed
                    } else {
                        Status::Failed
                    };
                    results.push(res);
                    continue;
                }
            }
            let measured: std::result::Result<f64, String> =
                match compile(&rule, &table_ref, column.as_deref(), o, reference.is_some()) {
                    Plan::Skip(m) => {
                        res.status = Status::Skipped;
                        res.blocking = false;
                        res.message = Some(m);
                        results.push(res);
                        continue;
                    }
                    Plan::Invalid(m) => Err(m),
                    Plan::RowCountChange => {
                        let (t, snap) = loaded.as_ref().expect("checked above");
                        match self
                            .row_count_change(t, snap.as_ref(), (ns, tbl), percent, &cred, &corr)
                            .await
                        {
                            Ok(None) => {
                                res.status = Status::Skipped;
                                res.blocking = false;
                                res.message =
                                    Some("the first snapshot has no parent to compare with".into());
                                results.push(res);
                                continue;
                            }
                            Ok(Some((v, src))) => {
                                res.source = src;
                                Ok(v)
                            }
                            Err(m) => Err(m),
                        }
                    }
                    Plan::RowCount(sql) => match exact_count {
                        Some(n) => {
                            res.source = "metadata";
                            Ok(n)
                        }
                        None => self
                            .query(cred.clone(), corr.clone(), &sql)
                            .await
                            .map_err(|e| e.to_string())
                            .and_then(|o| first_number(&o, 0)),
                    },
                    Plan::Value(sql) => self
                        .query(cred.clone(), corr.clone(), &sql)
                        .await
                        .map_err(|e| e.to_string())
                        .and_then(|o| first_number(&o, 0)),
                    Plan::Ratio(sql) => self
                        .query(cred.clone(), corr.clone(), &sql)
                        .await
                        .map_err(|e| e.to_string())
                        .and_then(|o| {
                            let bad = first_number(&o, 0)?;
                            let total = first_number(&o, 1)?;
                            Ok(if percent {
                                if total == 0.0 {
                                    0.0
                                } else {
                                    bad * 100.0 / total
                                }
                            } else {
                                bad
                            })
                        }),
                };
            match measured {
                Ok(v) => {
                    res.actual = Some(v);
                    res.status = if ok(v) {
                        Status::Passed
                    } else {
                        Status::Failed
                    };
                }
                Err(m) => res.message = Some(m),
            }
            results.push(res);
        }
        for sla in &c.sla_properties {
            let Some(kind) = Timeliness::parse(&sla.property) else {
                continue;
            };
            let Some(target) = c.sla_target(o, sla) else {
                continue;
            };
            results.push(
                self.check_sla(kind, sla, o, target, &loaded, &table_ref, &cred, &corr)
                    .await,
            );
        }
        let publishable = !results
            .iter()
            .any(|r| r.blocking && matches!(r.status, Status::Failed | Status::Error));
        TableReport {
            contract: c
                .id
                .clone()
                .or_else(|| c.name.clone())
                .unwrap_or_else(|| "contract".into()),
            contract_version: c.version.clone(),
            table: display,
            reference: reference.map(String::from),
            snapshot_id,
            results,
            publishable,
            run_id: uuid::Uuid::now_v7().to_string(),
            finished_at: jiff::Timestamp::now().to_string(),
            elapsed_ms: started.elapsed().as_millis() as u64,
            restricted,
            describes_table: loaded.is_ok() && !restricted,
        }
    }

    /// One SLA (latency, frequency, retention) on the checked snapshot. Ages are compared in
    /// seconds and reported in the SLA's unit; anything unmeasurable is an error.
    #[allow(clippy::too_many_arguments)]
    async fn check_sla(
        &self,
        kind: Timeliness,
        sla: &Sla,
        o: &SchemaObject,
        target: std::result::Result<Option<String>, String>,
        loaded: &Result<(LoadedTable, Option<SnapshotRef>)>,
        table_ref: &str,
        cred: &CatalogCredential,
        corr: &Correlation,
    ) -> RuleResult {
        let value = sla
            .value
            .as_ref()
            .and_then(|v| num(v).or_else(|| v.as_str()?.trim().parse().ok()));
        let unit = sla.unit.as_deref().map(str::trim);
        let mut res = RuleResult {
            rule: sla
                .id
                .clone()
                .unwrap_or_else(|| format!("{}.{}", o.name, kind.name())),
            property: target.as_ref().ok().cloned().flatten(),
            metric: kind.name().into(),
            dimension: Some(
                if kind == Timeliness::Retention {
                    "retention"
                } else {
                    "timeliness"
                }
                .into(),
            ),
            severity: None,
            blocking: true,
            status: Status::Error,
            actual: None,
            expected: match (value, unit) {
                (Some(v), Some(u)) => format!("≤ {v} {u}"),
                (Some(v), None) => format!("≤ {v}"),
                _ => "a number of time units".into(),
            },
            source: "metadata",
            message: None,
            unit: unit.map(String::from),
        };
        let limit = (|| {
            let v = value.ok_or("the SLA has no numeric value")?;
            let u = unit.ok_or("the SLA has no unit")?;
            let per = unit_seconds(u)
                .ok_or_else(|| format!("unknown unit {u} (use s, min, h, d, w, mo or y)"))?;
            Ok::<_, String>((v * per, per))
        })();
        let ((max, per), (_, snap), column) = match (limit, loaded, target) {
            (Err(m), _, _) | (_, _, Err(m)) => {
                res.message = Some(m);
                return res;
            }
            (_, Err(e), _) => {
                res.message = Some(e.to_string());
                return res;
            }
            (Ok(l), Ok(t), Ok(c)) => (l, t, c),
        };
        let now = jiff::Timestamp::now().as_millisecond() as f64 / 1000.0;
        let age: std::result::Result<Option<f64>, String> = match (kind, column) {
            (Timeliness::Retention, None) => Err(
                "retention needs an element: the date or timestamp column whose oldest value is measured".into(),
            ),
            (Timeliness::Frequency, _) | (Timeliness::Latency, None) => match (loaded, snap) {
                (Ok((t, _)), Some(s)) => last_data_commit(t, s).map(|ms| Some(now - ms as f64 / 1000.0)),
                _ => Err("the table has no snapshot yet".into()),
            },
            (_, Some(col)) => {
                res.source = "scan";
                let masked = loaded.as_ref().ok().and_then(|(t, _)| {
                    t.restrictions.summary().masks.into_iter().find(|(c, _)| *c == col)
                });
                if let Some((_, action)) = masked {
                    res.message = Some(format!(
                        "{col} is masked for you ({action}): its age cannot be measured"
                    ));
                    return res;
                }
                let agg = if kind == Timeliness::Latency { "MAX" } else { "MIN" };
                let c = quoted(&col);
                let sql = format!(
                    "SELECT COUNT(*), COUNT({c}), CAST(to_unixtime({agg}({c})) AS DOUBLE) FROM {table_ref}"
                );
                self.query(cred.clone(), corr.clone(), &sql)
                    .await
                    .map_err(|e| e.to_string())
                    .and_then(|out| {
                        let rows = first_number(&out, 0)?;
                        let values = first_number(&out, 1)?;
                        match opt_number(&out, 2)? {
                            Some(t) if values > 0.0 => Ok(Some(now - t)),
                            _ if rows == 0.0 && kind == Timeliness::Retention => Ok(None),
                            _ if rows == 0.0 => Err("the table has no rows: no age to measure".into()),
                            _ => Err(format!("{col} is NULL in every row: no age to measure")),
                        }
                    })
            }
        };
        match age {
            Ok(Some(a)) => {
                res.actual = Some((a / per * 10_000.0).round() / 10_000.0);
                res.status = if a <= max {
                    Status::Passed
                } else {
                    Status::Failed
                };
            }
            Ok(None) => {
                res.status = Status::Passed;
                res.message = Some("no rows: nothing is too old".into());
            }
            Err(m) => res.message = Some(m),
        }
        res
    }

    /// Null counts from the snapshot's manifests, when they are exact for this caller: no
    /// restrictions, client planning (berglens may read the table's metadata files), no delete
    /// files. Any failure — unreadable or encrypted manifests, the time limit — means `None`, and
    /// the rule scans instead.
    async fn null_stats(&self, t: &LoadedTable, s: &SnapshotRef) -> Option<NullStats> {
        let deletes = s.summary().additional_properties.get("total-delete-files");
        if !t.restrictions.is_empty()
            || t.planning != Planning::Client
            || deletes.is_some_and(|v| v != "0")
        {
            return None;
        }
        use iceberg::spec::{DataContentType, Manifest, ManifestContentType, ManifestList};
        let io = self.file_io(t);
        let read = async {
            let bytes = io.new_input(s.manifest_list()).ok()?.read().await.ok()?;
            let list =
                ManifestList::parse_with_version(&bytes, t.metadata.format_version()).ok()?;
            let mut st = NullStats::default();
            for mf in list.entries() {
                if mf.content != ManifestContentType::Data {
                    continue;
                }
                let bytes = io.new_input(&mf.manifest_path).ok()?.read().await.ok()?;
                let m = Manifest::parse_avro(&bytes).ok()?;
                for e in m.entries() {
                    if !e.is_alive() || e.content_type() != DataContentType::Data {
                        continue;
                    }
                    let f = e.data_file();
                    st.files += 1;
                    st.rows += f.record_count();
                    for (id, n) in f.null_value_counts() {
                        let c = st.nulls.entry(*id).or_default();
                        c.0 += n;
                        c.1 += 1;
                    }
                }
            }
            Some(st)
        };
        tokio::time::timeout(self.timeout(), read)
            .await
            .ok()
            .flatten()
    }

    /// The row-count change from the snapshot's parent, or `None` for a first snapshot. Counts
    /// come from metadata only when exact for the caller; otherwise both snapshots are scanned.
    async fn row_count_change(
        &self,
        t: &LoadedTable,
        snap: Option<&SnapshotRef>,
        (ns, tbl): (&[String], &str),
        percent: bool,
        cred: &CatalogCredential,
        corr: &Correlation,
    ) -> std::result::Result<Option<(f64, &'static str)>, String> {
        let snap = snap.ok_or("the table has no snapshot yet")?;
        let Some(parent) = snap.parent_snapshot_id() else {
            return Ok(None);
        };
        let count = |id: i64| async move {
            if let Some(n) = t
                .metadata
                .snapshot_by_id(id)
                .and_then(|s| metadata_count(t, s))
            {
                return Ok((n, true));
            }
            let sql = format!("SELECT COUNT(*) FROM {}", pinned(ns, tbl, Some(id)));
            self.query(cred.clone(), corr.clone(), &sql)
                .await
                .map_err(|e| e.to_string())
                .and_then(|o| first_number(&o, 0))
                .map(|n| (n, false))
        };
        let (now, m1) = count(snap.snapshot_id()).await?;
        let (before, m2) = count(parent).await?;
        let change = if !percent {
            now - before
        } else if before == 0.0 {
            if now == 0.0 {
                0.0
            } else {
                return Err(
                    "the parent snapshot has no rows: a percent change is undefined".into(),
                );
            }
        } else {
            ((now - before) * 100.0 / before * 100.0).round() / 100.0
        };
        Ok(Some((change, if m1 && m2 { "metadata" } else { "scan" })))
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn expectations() {
        let r = Rule {
            must_be_between: Some([1.0, 3.0]),
            ..Default::default()
        };
        let (t, f) = r.expectation(true);
        assert_eq!(t, "between 1 and 3");
        assert!(f(2.0) && !f(4.0));
        let (t, f) = Rule::default().expectation(true);
        assert!(t == "= 0" && f(0.0) && !f(1.0));
        let (t, f) = Rule::default().expectation(false);
        assert!(t == "> 0" && f(5.0));
        assert!(!blocking(Some("Warning")) && blocking(Some("error")) && blocking(None));
    }

    #[test]
    fn manifest_null_counts_only_when_every_file_has_one() {
        let st = NullStats {
            files: 2,
            rows: 8,
            nulls: HashMap::from([(1, (2, 2)), (2, (1, 1))]),
        };
        assert_eq!(st.measure(1, false), Some(2.0));
        assert_eq!(st.measure(1, true), Some(25.0));
        assert_eq!(st.measure(2, false), None, "one file without a count: scan");
        assert_eq!(st.measure(3, false), None, "no counts at all: scan");
        assert_eq!(
            NullStats::default().measure(1, true),
            Some(0.0),
            "no files, no rows"
        );
    }

    #[test]
    fn time_units_and_ages() {
        assert_eq!(unit_seconds("D"), Some(86_400.0));
        assert_eq!(unit_seconds("mo"), Some(30.0 * 86_400.0));
        assert_eq!(unit_seconds("fortnight"), None);
        assert_eq!(human_age(42.0), "42 s");
        assert_eq!(human_age(720.0), "12 min");
        assert_eq!(human_age(5_400.0), "1.5 h");
        assert_eq!(human_age(3.0 * 86_400.0), "3.0 d");
    }
}
