//! Data-contract quality checks (ODCS 3.x) run against the lake under the caller's identity.
//!
//! Each rule becomes one SQL query built from quoted identifiers and printed literals, executed
//! through [`Lens::query`] — so restrictions, read-only planning and budgets apply. `rowCount` is
//! answered from the snapshot summary when that is exact (no delete files, no restrictions on the
//! caller); every other rule scans. A rule that cannot be read or evaluated is an error, never a
//! pass.

use std::collections::{BTreeMap, HashMap};
use std::path::PathBuf;
use std::sync::atomic::{AtomicBool, Ordering};
use std::time::Instant;

use arrow::array::{Array, AsArray};
use arrow::datatypes::DataType;
use serde::{Deserialize, Serialize};
use serde_json::Value;

use iceberg::spec::{Operation, PrimitiveType, SnapshotRef, Type};

use crate::catalog::{LoadedTable, Planning};
use crate::error::{BudgetExceeded, Error, Result};
use crate::identity::CatalogCredential;
use crate::semantic::expr::{quoted, string_literal};
use crate::session::{CATALOG_NAME, Lens, QueryOutput};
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
    pub id: String,
    /// Contract name.
    #[serde(default)]
    pub name: Option<String>,
    /// Contract version.
    pub version: String,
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
    /// Each schema object with its table (`ns.table`).
    pub fn tables(&self) -> impl Iterator<Item = (&SchemaObject, String)> {
        let ns = self
            .servers
            .iter()
            .find(|s| s.kind.as_deref() == Some("iceberg"))
            .or_else(|| self.servers.first())
            .and_then(|s| s.namespace.as_ref().or(s.schema.as_ref()));
        self.schema.iter().map(move |o| {
            let physical = o.physical_name.as_ref().unwrap_or(&o.name);
            let full = match ns {
                Some(n) if !physical.contains('.') => format!("{n}.{physical}"),
                _ => physical.clone(),
            };
            (o, full)
        })
    }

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
#[derive(Debug, Clone, Default, Deserialize)]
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
    /// Everything else: the comparisons (`mustBe…`), and keys berglens does not know.
    #[serde(flatten)]
    pub other: BTreeMap<String, Value>,
}

/// Where a measured value comes from.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "lowercase")]
pub enum Source {
    /// The table's own metadata: no data file was read.
    Metadata,
    /// A query.
    Scan,
}

/// What a report says something about.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Serialize, Deserialize)]
#[serde(rename_all = "lowercase")]
pub enum Coverage {
    /// Nothing: the table could not be loaded.
    None,
    /// The caller's view: the catalog restricted the table, or another table a rule read.
    Restricted,
    /// The whole table: nothing any rule read was restricted.
    Table,
}

/// Outcome of one rule.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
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
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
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
    /// Where the value comes from.
    pub source: Source,
    /// Unit of `actual` and `expected`: `percent`, `rows`, or an SLA's time unit.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub unit: Option<String>,
    /// Why it errored or was skipped.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub message: Option<String>,
    /// It errored for a reason that may pass (the catalog, storage, a time limit): the same check
    /// on the same snapshot can succeed later.
    #[serde(skip)]
    pub retry: bool,
}

/// Why a value could not be measured.
struct Unmeasured {
    message: String,
    /// See [`RuleResult::retry`].
    retry: bool,
}

impl From<String> for Unmeasured {
    fn from(message: String) -> Self {
        Self {
            message,
            retry: false,
        }
    }
}

impl From<&str> for Unmeasured {
    fn from(message: &str) -> Self {
        message.to_string().into()
    }
}

impl From<&Error> for Unmeasured {
    fn from(e: &Error) -> Self {
        Self {
            message: e.to_string(),
            // A storage failure during a scan arrives as an engine error.
            retry: matches!(
                e,
                Error::Upstream(_)
                    | Error::Engine(_)
                    | Error::Unauthorized(_)
                    | Error::Forbidden(_)
                    | Error::Budget(BudgetExceeded::Time(_))
            ),
        }
    }
}

impl From<Error> for Unmeasured {
    fn from(e: Error) -> Self {
        (&e).into()
    }
}

impl RuleResult {
    fn fail_to_run(&mut self, why: impl Into<Unmeasured>) {
        let why = why.into();
        self.status = Status::Error;
        self.retry = why.retry;
        self.message = Some(why.message);
    }
}

/// The checks of one contract object on one table.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct TableReport {
    /// Contract id.
    pub contract: String,
    /// Contract version.
    pub contract_version: String,
    /// `namespace.table`.
    pub table: String,
    /// The table's Iceberg UUID: another one under the same name is another table. Absent when the
    /// table could not be loaded or has none (format v1).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub table_uuid: Option<String>,
    /// The branch or tag checked, when one was asked for (write-audit-publish).
    #[serde(rename = "ref", skip_serializing_if = "Option::is_none")]
    pub reference: Option<String>,
    /// Snapshot checked (a string in JSON). Every rule reads exactly this snapshot.
    #[serde(with = "crate::provenance::id")]
    pub snapshot_id: Option<i64>,
    /// Rules.
    pub results: Vec<RuleResult>,
    /// What the results are about.
    pub coverage: Coverage,
    /// No blocking rule failed or errored. Skipped rules do not count: to require that certain rules
    /// passed, use [`Requirement`](crate::evidence::Requirement).
    pub publishable: bool,
    /// Run id (also the OpenLineage runId).
    pub run_id: String,
    /// When the run finished (RFC 3339).
    pub finished_at: String,
    /// Wall-clock time.
    pub elapsed_ms: u64,
    /// The catalog told this caller that the table does not exist or is not theirs. Never
    /// serialized: a surface that runs every contract for a caller leaves such reports out, so as
    /// not to name a table the catalog hides.
    #[serde(skip)]
    pub hidden: bool,
}

/// The newest snapshot of `main` whose data passed its contracts.
#[derive(Debug, Clone, Serialize)]
pub struct LastPublishable {
    /// `namespace.table`.
    pub table: String,
    /// The table's Iceberg UUID: `snapshot_id` means nothing in another table of this name.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub table_uuid: Option<String>,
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
        let files = crate::files::collect(paths, "contract", &[".odcs.yaml", ".odcs.yml"])?;
        let mut contracts: Vec<Contract> = Vec::new();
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
            if contracts
                .iter()
                .any(|x| x.id == c.id && x.version == c.version)
            {
                return Err(Error::Config(format!(
                    "{}: contract {} {} is defined twice",
                    f.display(),
                    c.id,
                    c.version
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

    /// `(contract, object, ns levels, table)` for every schema object, optionally only those of the
    /// contract with this id (every loaded version) or on this table.
    pub fn targets(
        &self,
        contract: Option<&str>,
        table: Option<&str>,
    ) -> Vec<(&Contract, &SchemaObject, Vec<String>, String)> {
        let mut out = Vec::new();
        for c in &self.contracts {
            if contract.is_some_and(|id| id != c.id) {
                continue;
            }
            for (o, full) in c.tables() {
                if table.is_some_and(|t| t != full) {
                    continue;
                }
                let mut parts: Vec<String> = full.split('.').map(str::to_string).collect();
                let tbl = parts.pop().unwrap_or_default();
                out.push((c, o, parts, tbl));
            }
        }
        out
    }
}

fn blocking(sev: Option<&str>) -> bool {
    !matches!(
        sev.map(str::to_ascii_lowercase).as_deref(),
        Some("warning" | "warn" | "info" | "low" | "minor")
    )
}

/// A number, written as one or as text (`"10"`); a boolean counts as 1 or 0.
fn num(v: &Value) -> Option<f64> {
    match v {
        Value::Number(n) => n.as_f64(),
        Value::Bool(b) => Some(f64::from(u8::from(*b))),
        Value::String(s) => s.trim().parse().ok().filter(|n: &f64| n.is_finite()),
        _ => None,
    }
}

/// A comparison against the measured value.
type Check = Box<dyn Fn(f64) -> bool + Send>;

/// One `mustBe…` entry: what it expects, as text and as a check.
fn comparison(key: &str, v: &Value) -> std::result::Result<(String, Check), String> {
    let one = || num(v).ok_or_else(|| format!("{key}: {v} is not a number"));
    let two = || {
        v.as_array()
            .and_then(|a| match a.as_slice() {
                [lo, hi] => Some((num(lo)?, num(hi)?)),
                _ => None,
            })
            .ok_or_else(|| format!("{key}: {v} is not a list of two numbers"))
    };
    Ok(match key {
        "mustBe" => {
            let v = one()?;
            (format!("= {v}"), Box::new(move |a| (a - v).abs() < 1e-9))
        }
        "mustNotBe" => {
            let v = one()?;
            (format!("≠ {v}"), Box::new(move |a| (a - v).abs() >= 1e-9))
        }
        "mustBeGreaterThan" => {
            let v = one()?;
            (format!("> {v}"), Box::new(move |a| a > v))
        }
        "mustBeGreaterOrEqualTo" | "mustBeGreaterThanOrEqualTo" => {
            let v = one()?;
            (format!("≥ {v}"), Box::new(move |a| a >= v))
        }
        "mustBeLessThan" => {
            let v = one()?;
            (format!("< {v}"), Box::new(move |a| a < v))
        }
        "mustBeLessOrEqualTo" | "mustBeLessThanOrEqualTo" => {
            let v = one()?;
            (format!("≤ {v}"), Box::new(move |a| a <= v))
        }
        "mustBeBetween" => {
            let (lo, hi) = two()?;
            (
                format!("between {lo} and {hi}"),
                Box::new(move |a| a >= lo && a <= hi),
            )
        }
        "mustNotBeBetween" => {
            let (lo, hi) = two()?;
            (
                format!("not between {lo} and {hi}"),
                Box::new(move |a| a < lo || a > hi),
            )
        }
        _ => return Err(format!("{key} is not a comparison berglens knows")),
    })
}

impl Rule {
    fn kind(&self) -> &str {
        self.kind.as_deref().unwrap_or(if self.metric.is_some() {
            "library"
        } else if self.query.is_some() {
            "sql"
        } else {
            "text"
        })
    }

    fn is_own(&self) -> bool {
        self.kind() == "custom" && self.engine.as_deref() == Some("berglens")
    }

    /// Prose, or another engine's rule: reported, not run.
    fn is_skipped(&self) -> bool {
        matches!(self.kind(), "text" | "custom") && !self.is_own()
    }

    /// `(expectation text, check)`: every comparison of the rule must hold. Without one, library
    /// metrics expect `= 0` and rowCount `> 0`; nothing else has an expectation of its own.
    fn expectation(&self) -> std::result::Result<(String, Check), String> {
        let mut parts = self
            .other
            .iter()
            .filter(|(k, _)| k.to_ascii_lowercase().starts_with("must"))
            .map(|(k, v)| comparison(k, v))
            .collect::<std::result::Result<Vec<_>, _>>()?;
        if parts.is_empty() {
            parts.push(match (self.kind(), self.metric.as_deref()) {
                ("library", Some("rowCount")) => ("> 0".into(), Box::new(|a| a > 0.0)),
                ("library", _) => ("= 0".into(), Box::new(|a| a == 0.0)),
                _ => return Err("the rule needs a comparison (mustBe, mustBeBetween, …)".into()),
            });
        }
        let (texts, checks): (Vec<String>, Vec<Check>) = parts.into_iter().unzip();
        Ok((
            texts.join(" and "),
            Box::new(move |a| checks.iter().all(|c| c(a))),
        ))
    }
}

impl Rule {
    /// The columns the rule names: the one it is written under, or `arguments.properties`. What a
    /// `sql` rule reads besides is its author's.
    fn columns(&self, column: Option<&str>, object: &SchemaObject) -> Vec<String> {
        if let Some(c) = column {
            return vec![c.to_string()];
        }
        let named = self.arguments.get("properties").and_then(Value::as_array);
        named
            .into_iter()
            .flatten()
            .filter_map(Value::as_str)
            .map(|p| {
                let property = object.properties.iter().find(|x| x.name == p);
                property.map_or(p, |x| x.column()).to_string()
            })
            .collect()
    }
}

/// Why `columns` cannot be judged: the caller sees one of them masked.
fn masked<'a>(t: &LoadedTable, columns: impl IntoIterator<Item = &'a String>) -> Option<String> {
    let masks = t.restrictions.summary().masks;
    columns.into_iter().find_map(|c| {
        let (_, action) = masks.iter().find(|(m, _)| m == c)?;
        Some(format!(
            "{c} is masked for you ({action}): a check would judge the mask, not the data"
        ))
    })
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
    /// Invalid rule.
    Invalid(String),
}

/// `v` as the SQL literals of an `IN` list a column of type `ty` is compared with, or `None` when no value of that type
/// equals it. Numbers are compared as numbers: `1` is `1.0`, `"1.50"` is `1.5`.
fn literal(v: &Value, ty: Option<&PrimitiveType>) -> Option<String> {
    let text = match v {
        Value::String(s) => s.trim().to_string(),
        other => other.to_string(),
    };
    let float = |sql: &str| {
        let f = text.parse::<f64>().ok()?;
        // Arrow tells the two zeros apart; people do not.
        if f == 0.0 {
            return Some(format!("CAST('0' AS {sql}), CAST('-0' AS {sql})"));
        }
        Some(format!("CAST('{f}' AS {sql})"))
    };
    match ty {
        Some(PrimitiveType::Double) => float("DOUBLE"),
        Some(PrimitiveType::Float) => float("REAL"),
        Some(PrimitiveType::Int | PrimitiveType::Long | PrimitiveType::Decimal { .. }) => {
            let text = match text.contains(['e', 'E']) {
                true => text.parse::<f64>().ok()?.to_string(),
                false => text,
            };
            let digits = text.trim_start_matches(['-', '+']);
            let (int, frac) = digits.split_once('.').unwrap_or((digits, ""));
            let (int, frac) = (int.trim_start_matches('0'), frac.trim_end_matches('0'));
            let precision = int.len() + frac.len();
            if digits.is_empty()
                || digits == "."
                || !digits.chars().all(|c| c.is_ascii_digit() || c == '.')
                || !frac.chars().all(|c| c.is_ascii_digit())
                || precision > 38
                || (!frac.is_empty() && !matches!(ty, Some(PrimitiveType::Decimal { .. })))
            {
                return None;
            }
            let sign = if text.starts_with('-') { "-" } else { "" };
            Some(format!(
                "CAST('{sign}{}{}{frac}' AS DECIMAL({}, {}))",
                if int.is_empty() { "0" } else { int },
                if frac.is_empty() { "" } else { "." },
                precision.max(1),
                frac.len()
            ))
        }
        Some(PrimitiveType::Boolean) => matches!(text.as_str(), "true" | "false").then_some(text),
        // Everything else as text, exactly as written.
        _ => Some(
            string_literal(match v {
                Value::String(s) => s,
                _ => &text,
            })
            .to_string(),
        ),
    }
}

/// SQL that is true where column `c` holds one of `list`, and whether the list holds NULL.
fn one_of(
    key: &str,
    list: &[Value],
    c: &str,
    ty: Option<&PrimitiveType>,
    strict: bool,
) -> std::result::Result<(String, bool), String> {
    let mut values = Vec::new();
    let mut null = false;
    for v in list {
        match v {
            Value::Null => null = true,
            Value::Array(_) | Value::Object(_) => {
                return Err(format!("{key}: {v} is not a single value"));
            }
            _ => match (literal(v, ty), ty) {
                (Some(l), _) => values.push(l),
                (None, Some(ty)) if strict => {
                    return Err(format!(
                        "{key}: {v} is not a value of a column of type {ty}"
                    ));
                }
                (None, _) => {}
            },
        }
    }
    let typed = matches!(
        ty,
        Some(
            PrimitiveType::Double
                | PrimitiveType::Float
                | PrimitiveType::Int
                | PrimitiveType::Long
                | PrimitiveType::Decimal { .. }
                | PrimitiveType::Boolean
        )
    );
    Ok((
        match (values.is_empty(), typed) {
            (true, _) => "false".into(),
            (_, true) => format!("{c} IN ({})", values.join(", ")),
            (_, false) => format!("CAST({c} AS VARCHAR) IN ({})", values.join(", ")),
        },
        null,
    ))
}

fn compile(
    rule: &Rule,
    table: &str,
    column: Option<&str>,
    ty: Option<&PrimitiveType>,
    object: &SchemaObject,
) -> Plan {
    let col = column.map(|c| quoted(c).to_string());
    match rule.kind() {
        "custom"
            if rule.implementation.as_ref().and_then(Value::as_str) == Some("rowCountChange") =>
        {
            return Plan::RowCountChange;
        }
        "custom" => {
            return Plan::Invalid(format!(
                "unknown berglens rule {}; berglens implements rowCountChange",
                rule.implementation
                    .as_ref()
                    .map(Value::to_string)
                    .unwrap_or_default()
            ));
        }
        "sql" => {
            let Some(q) = &rule.query else {
                return Plan::Invalid("sql rule without query".into());
            };
            // A query that names the table itself would read whatever is current and report it as
            // the checked snapshot. The `${…}` spelling is the one of ODCS's JSON schema.
            let mut sql = q.replace("${", "{");
            if !sql.contains("{object}") && !sql.contains("{table}") {
                return Plan::Invalid(
                    "a sql rule must name its table as {object}, so that it reads the checked snapshot"
                        .into(),
                );
            }
            sql = sql.replace("{object}", table).replace("{table}", table);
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
            let list = match rule.arguments.get("missingValues") {
                None => &[][..],
                Some(Value::Array(a)) => a,
                Some(v) => return Plan::Invalid(format!("missingValues: {v} is not a list")),
            };
            // A marker the column cannot hold ("n/a" in a number) is simply never there.
            let (marked, _) = match one_of("missingValues", list, c, ty, false) {
                Ok(x) => x,
                Err(m) => return Plan::Invalid(m),
            };
            Plan::Ratio(format!(
                "SELECT COUNT(*) FILTER (WHERE {c} IS NULL OR {marked}), COUNT(*) FROM {table}"
            ))
        }
        ("invalidValues", Some(c)) => {
            if let Some(list) = rule.arguments.get("validValues").and_then(Value::as_array) {
                if list.is_empty() {
                    return Plan::Invalid("validValues is empty: name the valid values".into());
                }
                let (valid, null_ok) = match one_of("validValues", list, c, ty, true) {
                    Ok(x) => x,
                    Err(m) => return Plan::Invalid(m),
                };
                let cond = if null_ok {
                    format!("{c} IS NOT NULL AND NOT ({valid})")
                } else {
                    format!("{c} IS NULL OR NOT ({valid})")
                };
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
                .columns(None, object)
                .iter()
                .map(|p| quoted(p).to_string())
                .collect();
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

/// Whether a snapshot says it has no delete files. A summary without the count says nothing.
pub(crate) fn no_delete_files(s: &SnapshotRef) -> bool {
    s.summary()
        .additional_properties
        .get("total-delete-files")
        .is_some_and(|v| v == "0")
}

/// The snapshot's row count from its summary, when that is exact for this caller: no
/// restrictions (a restricted caller counts only their rows) and no delete files.
fn metadata_count(t: &LoadedTable, s: &SnapshotRef) -> Option<f64> {
    if !t.restrictions.is_empty() || !no_delete_files(s) {
        return None;
    }
    s.summary()
        .additional_properties
        .get("total-records")?
        .parse()
        .ok()
}

fn first_number(out: &crate::session::QueryOutput, col: usize) -> std::result::Result<f64, String> {
    opt_number(out, col)?.ok_or_else(|| "the query returned NULL".into())
}

/// The first row's value in `col`; `None` for NULL.
fn opt_number(
    out: &crate::session::QueryOutput,
    col: usize,
) -> std::result::Result<Option<f64>, String> {
    let mut rows = out.batches.iter().filter(|b| b.num_rows() > 0);
    let b = rows.next().ok_or("the query returned no row")?;
    if b.num_rows() > 1 || rows.next().is_some() || out.provenance.truncated {
        return Err("the query returned several rows, not one number".into());
    }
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

/// One check run of one table: who asks, and whether anything read so far was restricted.
struct Run<'a> {
    lens: &'a Lens,
    cred: CatalogCredential,
    corr: Correlation,
    restricted: AtomicBool,
    /// The checked table and its UUID.
    table: String,
    uuid: Option<String>,
}

impl Run<'_> {
    /// Run a rule's query. What it read comes from the executed plan, so a restricted second table,
    /// or a policy set since the table was loaded, is seen here.
    async fn query(&self, sql: &str) -> Result<QueryOutput> {
        let out = self
            .lens
            .query(self.cred.clone(), self.corr.clone(), sql)
            .await?;
        // Rules load the table again, by name.
        out.provenance
            .same_table(&self.table, self.uuid.as_deref())?;
        if out.provenance.restricted() {
            self.restricted.store(true, Ordering::Relaxed);
        }
        Ok(out)
    }

    /// The single number a query returns.
    async fn measure(&self, sql: &str) -> std::result::Result<f64, Unmeasured> {
        let out = self.query(sql).await?;
        if out.schema.fields().len() != 1 {
            return Err("the query returned several columns, not one number".into());
        }
        Ok(first_number(&out, 0)?)
    }
}

impl Lens {
    /// Walk `main` back from its current snapshot and return the newest one every matching contract
    /// passes: at most `depth` (≤ 50) snapshots, within the request's time budget overall. Latency
    /// and frequency are left out: they measure now, not the snapshot. A blocking rule that cannot
    /// run is an error, because that snapshot was not judged. The checks are not reported anywhere
    /// — they describe history.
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
            table_uuid: loaded.uuid(),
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
                self.run_checks(
                    contracts,
                    None,
                    Some(table),
                    Some(&at),
                    false,
                    credential.clone(),
                    corr.clone(),
                ),
            )
            .await
            else {
                break;
            };
            let reports = reports?;
            if reports
                .iter()
                .any(|r| r.coverage != Coverage::None && r.table_uuid != out.table_uuid)
            {
                return Err(Error::replaced(table));
            }
            if let Some(x) = reports
                .iter()
                .flat_map(|r| &r.results)
                .find(|x| x.blocking && x.status == Status::Error)
            {
                let m = format!(
                    "rule {} could not be checked on snapshot {}: {}",
                    x.rule,
                    snap.snapshot_id(),
                    x.message.as_deref().unwrap_or("no reason given")
                );
                return Err(if x.retry {
                    Error::Upstream(m)
                } else {
                    Error::Config(m)
                });
            }
            out.checked += 1;
            out.restricted |= reports.iter().any(|r| r.coverage != Coverage::Table);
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
        self.run_checks(
            contracts, contract, table, reference, true, credential, corr,
        )
        .await
    }

    /// [`Lens::check`]; `timely` says whether latency and frequency are measured.
    #[allow(clippy::too_many_arguments)]
    async fn run_checks(
        &self,
        contracts: &Contracts,
        contract: Option<&str>,
        table: Option<&str>,
        reference: Option<&str>,
        timely: bool,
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
                    self.check_object(
                        c,
                        o,
                        (ns, tbl),
                        reference,
                        timely,
                        credential.clone(),
                        corr.clone(),
                    )
                }))
                .await,
            );
        }
        Ok(reports)
    }

    #[allow(clippy::too_many_arguments)]
    async fn check_object(
        &self,
        c: &Contract,
        o: &SchemaObject,
        (ns, tbl): (&[String], &str),
        reference: Option<&str>,
        timely: bool,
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
        let hidden = loaded.as_ref().is_err_and(Error::hides);
        let table_uuid = loaded.as_ref().ok().and_then(|(t, _)| t.uuid());
        let run = Run {
            table: display.clone(),
            uuid: table_uuid.clone(),
            lens: self,
            cred,
            corr,
            restricted: AtomicBool::new(
                loaded
                    .as_ref()
                    .is_ok_and(|(t, _)| !t.restrictions.is_empty()),
            ),
        };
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
        let (snapshot_id, exact_count) = match &loaded {
            Ok((t, snap)) => (
                snap.as_ref().map(|s| s.snapshot_id()),
                match snap {
                    None if t.restrictions.is_empty() => Some(0.0),
                    None => None,
                    Some(s) => metadata_count(t, s),
                },
            ),
            Err(_) => (None, None),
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
        // The schema the checked snapshot is read with.
        let schema = loaded.as_ref().ok().and_then(|(t, snap)| match snap {
            Some(s) => t.schema_at(s).ok(),
            None => Some(t.metadata.current_schema().clone()),
        });
        // Manifest null counts, read at most once per report.
        let mut nulls: Option<Option<NullStats>> = None;
        for (rule, column, prop) in rules {
            // berglens's own custom rules are named by what they measure (`rowCountChange`).
            let own = rule
                .implementation
                .as_ref()
                .filter(|_| rule.is_own())
                .and_then(Value::as_str)
                .map(String::from);
            let metric = rule
                .metric
                .clone()
                .or(own)
                .unwrap_or_else(|| rule.kind.clone().unwrap_or_else(|| "sql".into()));
            let id = rule.id.clone().unwrap_or_else(|| match &prop {
                Some(p) => format!("{}.{p}.{metric}", o.name),
                None => format!("{}.{metric}", o.name),
            });
            let mut res = RuleResult {
                rule: id,
                property: prop.clone(),
                metric: metric.clone(),
                dimension: rule.dimension.clone(),
                severity: rule.severity.clone(),
                blocking: blocking(rule.severity.as_deref()),
                status: Status::Error,
                actual: None,
                expected: "n/a".into(),
                source: Source::Scan,
                message: None,
                retry: false,
                unit: rule.unit.clone(),
            };
            if let Err(e) = &loaded {
                res.fail_to_run(e);
                results.push(res);
                continue;
            }
            if rule.is_skipped() {
                res.status = Status::Skipped;
                res.blocking = false;
                res.message = Some(format!(
                    "{} rules are not executable by berglens",
                    rule.kind()
                ));
                results.push(res);
                continue;
            }
            let reads = rule.columns(column.as_deref(), o);
            if let Some(m) = loaded.as_ref().ok().and_then(|(t, _)| masked(t, &reads)) {
                res.fail_to_run(m);
                results.push(res);
                continue;
            }
            let ok = match rule.expectation() {
                Ok((text, ok)) => {
                    res.expected = text;
                    ok
                }
                Err(m) => {
                    res.fail_to_run(m);
                    results.push(res);
                    continue;
                }
            };
            let percent = rule.unit.as_deref() == Some("percent");
            // nullValues on a top-level primitive column: from manifest statistics when exact.
            if rule.kind() == "library"
                && metric == "nullValues"
                && let (Some(col), Ok((t, Some(snap)))) = (&column, &loaded)
                && let Some(field) = t.schema_at(snap).ok().and_then(|sc| {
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
                    res.source = Source::Metadata;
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
            let measured: std::result::Result<f64, Unmeasured> = match compile(
                &rule,
                &table_ref,
                column.as_deref(),
                column
                    .as_ref()
                    .and_then(|c| schema.as_ref()?.field_by_name(c))
                    .and_then(|f| f.field_type.as_primitive_type()),
                o,
            ) {
                Plan::Invalid(m) => Err(m.into()),
                Plan::RowCountChange => {
                    let (t, snap) = loaded.as_ref().expect("checked above");
                    match self
                        .row_count_change(&run, t, snap.as_ref(), (ns, tbl), percent)
                        .await
                    {
                        Ok(None) => {
                            res.status = Status::Skipped;
                            res.blocking = false;
                            res.message =
                                Some("the table's first write has none to compare with".into());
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
                        res.source = Source::Metadata;
                        Ok(n)
                    }
                    None => run.measure(&sql).await,
                },
                Plan::Value(sql) => run.measure(&sql).await,
                Plan::Ratio(sql) => run
                    .query(&sql)
                    .await
                    .map_err(Unmeasured::from)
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
                Err(m) => res.fail_to_run(m),
            }
            results.push(res);
        }
        for sla in &c.sla_properties {
            let Some(kind) = Timeliness::parse(&sla.property) else {
                continue;
            };
            if !timely && kind != Timeliness::Retention {
                continue;
            }
            let Some(target) = c.sla_target(o, sla) else {
                continue;
            };
            results.push(check_sla(&run, kind, sla, o, target, &loaded, &table_ref).await);
        }
        let publishable = !results
            .iter()
            .any(|r| r.blocking && matches!(r.status, Status::Failed | Status::Error));
        TableReport {
            hidden,
            contract: c.id.clone(),
            contract_version: c.version.clone(),
            table: display,
            table_uuid,
            reference: reference.map(String::from),
            snapshot_id,
            results,
            publishable,
            run_id: uuid::Uuid::now_v7().to_string(),
            finished_at: jiff::Timestamp::now().to_string(),
            elapsed_ms: started.elapsed().as_millis() as u64,
            coverage: match &loaded {
                Err(_) => Coverage::None,
                Ok(_) if run.restricted.load(Ordering::Relaxed) => Coverage::Restricted,
                Ok(_) => Coverage::Table,
            },
        }
    }

    /// Null counts from the snapshot's manifests, when they are exact for this caller: no
    /// restrictions, client planning (berglens may read the table's metadata files), no delete
    /// files. Any failure — unreadable or encrypted manifests, the time limit — means `None`, and
    /// the rule scans instead.
    async fn null_stats(&self, t: &LoadedTable, s: &SnapshotRef) -> Option<NullStats> {
        if !t.restrictions.is_empty() || t.planning != Planning::Client || !no_delete_files(s) {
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

    /// The row-count change of the last write: from its parent snapshot, or `None` for the table's
    /// first. A `replace` snapshot (a compaction) rewrites files, not rows, so the write is the
    /// newest snapshot before those. Counts come from metadata only when exact for the caller;
    /// otherwise both snapshots are scanned.
    async fn row_count_change(
        &self,
        run: &Run<'_>,
        t: &LoadedTable,
        snap: Option<&SnapshotRef>,
        (ns, tbl): (&[String], &str),
        percent: bool,
    ) -> std::result::Result<Option<(f64, Source)>, Unmeasured> {
        let mut write = snap.ok_or("the table has no snapshot yet")?;
        let parent = loop {
            let Some(id) = write.parent_snapshot_id() else {
                return Ok(None);
            };
            let parent = t
                .metadata
                .snapshot_by_id(id)
                .ok_or("the snapshot before the last write has expired: nothing to compare with")?;
            if !matches!(write.summary().operation, Operation::Replace) {
                break parent;
            }
            write = parent;
        };
        let count = |s: SnapshotRef| async move {
            if let Some(n) = metadata_count(t, &s) {
                return Ok((n, true));
            }
            let sql = format!(
                "SELECT COUNT(*) FROM {}",
                pinned(ns, tbl, Some(s.snapshot_id()))
            );
            run.measure(&sql).await.map(|n| (n, false))
        };
        let (now, m1) = count(write.clone()).await?;
        let (before, m2) = count(parent.clone()).await?;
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
        Ok(Some((
            change,
            if m1 && m2 {
                Source::Metadata
            } else {
                Source::Scan
            },
        )))
    }
}

/// One SLA (latency, frequency, retention) on the checked snapshot. Ages are compared in
/// seconds and reported in the SLA's unit; anything unmeasurable is an error.
async fn check_sla(
    run: &Run<'_>,
    kind: Timeliness,
    sla: &Sla,
    o: &SchemaObject,
    target: std::result::Result<Option<String>, String>,
    loaded: &Result<(LoadedTable, Option<SnapshotRef>)>,
    table_ref: &str,
) -> RuleResult {
    let value = sla.value.as_ref().and_then(num);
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
        source: Source::Metadata,
        message: None,
        retry: false,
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
            res.fail_to_run(m);
            return res;
        }
        (_, Err(e), _) => {
            res.fail_to_run(e);
            return res;
        }
        (Ok(l), Ok(t), Ok(c)) => (l, t, c),
    };
    let now = jiff::Timestamp::now().as_millisecond() as f64 / 1000.0;
    // A clock may run a little ahead; a date or a timestamp without zone is written in local
    // time, up to 14 hours ahead of UTC.
    let mut ahead = 5.0 * 60.0;
    let mut newest = "the last commit".to_string();
    let age: std::result::Result<Option<f64>, Unmeasured> = match (kind, column) {
            (Timeliness::Retention, None) => Err(
                "retention needs an element: the date or timestamp column whose oldest value is measured".into(),
            ),
            (Timeliness::Frequency, _) | (Timeliness::Latency, None) => match (loaded, snap) {
                (Ok((t, _)), Some(s)) => last_data_commit(t, s)
                    .map(|ms| Some(now - ms as f64 / 1000.0))
                    .map_err(Unmeasured::from),
                _ => Err("the table has no snapshot yet".into()),
            },
            (_, Some(col)) => {
                res.source = Source::Scan;
                if let Some(m) = loaded.as_ref().ok().and_then(|(t, _)| masked(t, [&col])) {
                    res.fail_to_run(m);
                    return res;
                }
                newest = format!("the newest {col}");
                let zoned = loaded.as_ref().ok().and_then(|(t, s)| {
                    let schema = t.schema_at(s.as_ref()?).ok()?;
                    let f = schema.field_by_name(&col)?;
                    Some(matches!(
                        *f.field_type,
                        Type::Primitive(PrimitiveType::Timestamptz | PrimitiveType::TimestamptzNs)
                    ))
                });
                if zoned != Some(true) {
                    ahead = 14.0 * 3_600.0;
                }
                let agg = if kind == Timeliness::Latency { "MAX" } else { "MIN" };
                let c = quoted(&col);
                let sql = format!(
                    "SELECT COUNT(*), COUNT({c}), CAST(to_unixtime({agg}({c})) AS DOUBLE) FROM {table_ref}"
                );
                run.query(&sql)
                    .await
                    .map_err(Unmeasured::from)
                    .and_then(|out| {
                        let rows = first_number(&out, 0)?;
                        let values = first_number(&out, 1)?;
                        match opt_number(&out, 2)? {
                            Some(t) if values > 0.0 => Ok(Some(now - t)),
                            _ if rows == 0.0 && kind == Timeliness::Retention => Ok(None),
                            _ if rows == 0.0 => Err("the table has no rows: no age to measure".into()),
                            _ => Err(format!("{col} is NULL in every row: no age to measure").into()),
                        }
                    })
            }
        };
    match age {
        Ok(Some(a)) if kind != Timeliness::Retention && a < -ahead => res.fail_to_run(format!(
            "{newest} is {} in the future: no age to measure",
            human_age(-a)
        )),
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
        Err(m) => res.fail_to_run(m),
    }
    res
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn expectations() {
        let of = |yaml: &str| serde_saphyr::from_str::<Rule>(yaml).unwrap().expectation();
        let (t, f) = of("{metric: nullValues, mustBeBetween: [1, '3']}")
            .ok()
            .unwrap();
        assert_eq!(t, "between 1 and 3");
        assert!(f(2.0) && !f(4.0));
        let (t, f) = of("{metric: nullValues}").ok().unwrap();
        assert!(t == "= 0" && f(0.0) && !f(1.0));
        let (t, f) = of("{metric: rowCount}").ok().unwrap();
        assert!(t == "> 0" && f(5.0) && !f(0.0));
        let (t, f) = of("{metric: rowCount, mustNotBe: 3, mustBeLessThanOrEqualTo: 4}")
            .ok()
            .unwrap();
        assert_eq!(t, "≤ 4 and ≠ 3");
        assert!(f(4.0) && !f(3.0) && !f(5.0));
        for bad in [
            "{metric: rowCount, mustBeBetween: [1]}",
            "{metric: rowCount, mustBeBetween: 1}",
            "{metric: rowCount, mustBeLessThan: [1]}",
            "{metric: rowCount, mustBe: NaN}",
            "{metric: rowCount, mustbe: 1}",
            "{type: sql, query: SELECT 1}",
        ] {
            assert!(of(bad).is_err(), "{bad}");
        }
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
