//! Apache Ossie semantic models: loading and validation.
//!
//! The format is Ossie's core specification (draft `0.3.0.dev0`, with the `0.1`/`0.2` shapes that
//! did not change). Unknown keys are ignored when loading a model, as Ossie documents may carry
//! `nonportable_extensions` and fields from newer drafts; everything berglens relies on is
//! validated.

use std::collections::{HashMap, HashSet};
use std::path::PathBuf;

use serde::{Deserialize, Serialize};

use super::expr;
use crate::error::{Error, Result};

/// An expression object: the portable `sql`, or an `OSSIE_SQL_2026` dialect entry.
#[derive(Debug, Clone, Deserialize)]
pub struct Expression {
    /// Portable form.
    #[serde(default)]
    pub sql: Option<String>,
    /// Dialect variants (0.3: `nonportable_dialects`; 0.1/0.2: `dialects`).
    #[serde(default, alias = "dialects")]
    pub nonportable_dialects: Vec<DialectExpression>,
}

/// One dialect variant.
#[derive(Debug, Clone, Deserialize)]
pub struct DialectExpression {
    /// Dialect name.
    pub dialect: String,
    /// Expression text.
    pub expression: String,
}

impl Expression {
    /// The `OSSIE_SQL_2026` text: top-level `sql` is authoritative.
    pub fn portable(&self) -> Option<&str> {
        self.sql.as_deref().or_else(|| {
            self.nonportable_dialects
                .iter()
                .find(|d| {
                    d.dialect.eq_ignore_ascii_case("OSSIE_SQL_2026")
                        || d.dialect.eq_ignore_ascii_case("ANSI_SQL")
                })
                .map(|d| d.expression.as_str())
        })
    }
}

/// `ai_context`: a string, or an object with instructions, synonyms and examples.
#[derive(Debug, Clone, Default, Deserialize)]
#[serde(untagged)]
pub enum AiContext {
    /// Free text.
    Text(String),
    /// Structured.
    Object {
        /// Instructions for an AI.
        #[serde(default)]
        instructions: Option<String>,
        /// Other names.
        #[serde(default)]
        synonyms: Vec<String>,
        /// Example questions or queries.
        #[serde(default)]
        examples: Vec<serde_json::Value>,
        /// Questions with the query an owner checked answers them (model level).
        #[serde(default)]
        verified_queries: Vec<VerifiedQuery>,
    },
    /// Absent.
    #[default]
    None,
}

/// A question and the query an owner checked answers it — Snowflake's verified-query fields, with
/// an Ossie Layer 3 query in place of SQL.
#[derive(Debug, Clone, Deserialize, Serialize)]
pub struct VerifiedQuery {
    /// Short name.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub name: Option<String>,
    /// The question, as people ask it.
    pub question: String,
    /// A Layer 3 query: `{metrics, dimensions, filter}`.
    pub query: serde_json::Value,
    /// Who checked it.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub verified_by: Option<String>,
    /// When: an ISO 8601 date or time, or epoch seconds (as Snowflake writes it).
    #[serde(
        default,
        deserialize_with = "when",
        skip_serializing_if = "Option::is_none"
    )]
    pub verified_at: Option<String>,
    /// Offer it as a starting question.
    #[serde(default, skip_serializing_if = "std::ops::Not::not")]
    pub use_as_onboarding_question: bool,
}

/// Epoch seconds become an RFC 3339 time; text is kept as written.
fn when<'de, D: serde::Deserializer<'de>>(d: D) -> std::result::Result<Option<String>, D::Error> {
    use serde::de::Error as _;
    Ok(match Option::<serde_json::Value>::deserialize(d)? {
        None | Some(serde_json::Value::Null) => None,
        Some(serde_json::Value::String(s)) => Some(s),
        Some(serde_json::Value::Number(n)) => {
            let secs = n
                .as_i64()
                .ok_or_else(|| D::Error::custom("verified_at: whole seconds"))?;
            Some(
                jiff::Timestamp::from_second(secs)
                    .map_err(D::Error::custom)?
                    .to_string(),
            )
        }
        Some(other) => {
            return Err(D::Error::custom(format!(
                "verified_at: {other} is neither a date nor epoch seconds"
            )));
        }
    })
}

impl AiContext {
    /// Verified queries.
    pub fn verified_queries(&self) -> &[VerifiedQuery] {
        match self {
            Self::Object {
                verified_queries, ..
            } => verified_queries,
            _ => &[],
        }
    }

    /// Synonyms.
    pub fn synonyms(&self) -> &[String] {
        match self {
            Self::Object { synonyms, .. } => synonyms,
            _ => &[],
        }
    }

    /// All text, for search.
    pub fn text(&self) -> String {
        match self {
            Self::Text(t) => t.clone(),
            Self::Object {
                instructions,
                synonyms,
                examples,
                ..
            } => {
                let mut s = instructions.clone().unwrap_or_default();
                for x in synonyms {
                    s.push(' ');
                    s.push_str(x);
                }
                for e in examples {
                    s.push(' ');
                    s.push_str(&match e {
                        serde_json::Value::String(t) => t.clone(),
                        other => other.to_string(),
                    });
                }
                s
            }
            Self::None => String::new(),
        }
    }
}

/// A field.
#[derive(Debug, Clone, Deserialize)]
pub struct Field {
    /// Name.
    pub name: String,
    /// Expression over the dataset's source columns.
    pub expression: Expression,
    /// Logical type.
    #[serde(default)]
    pub datatype: Option<String>,
    /// Dimension metadata.
    #[serde(default)]
    pub dimension: Option<DimensionMeta>,
    /// Description.
    #[serde(default)]
    pub description: Option<String>,
    /// AI context.
    #[serde(default)]
    pub ai_context: AiContext,
}

/// Dimension metadata.
#[derive(Debug, Clone, Deserialize)]
pub struct DimensionMeta {
    /// Time role.
    #[serde(default)]
    pub is_time: Option<bool>,
}

impl Field {
    /// Whether this is a time dimension (explicit flag, or a temporal datatype).
    pub fn is_time(&self) -> bool {
        self.dimension
            .as_ref()
            .and_then(|d| d.is_time)
            .unwrap_or(matches!(
                self.datatype.as_deref(),
                Some("Date" | "Time" | "DateTime" | "DateTimeTz")
            ))
    }

    /// Whether values are strings (for value search).
    pub fn is_string(&self) -> bool {
        matches!(self.datatype.as_deref(), Some("String") | None)
    }
}

/// A metric.
#[derive(Debug, Clone, Deserialize)]
pub struct Metric {
    /// Name.
    pub name: String,
    /// Aggregate expression.
    pub expression: Expression,
    /// Logical type.
    #[serde(default)]
    pub datatype: Option<String>,
    /// Description.
    #[serde(default)]
    pub description: Option<String>,
    /// AI context.
    #[serde(default)]
    pub ai_context: AiContext,
}

/// A dataset.
#[derive(Debug, Clone, Deserialize)]
pub struct Dataset {
    /// Name.
    pub name: String,
    /// Source table, `namespace.table` in the catalog.
    pub source: String,
    /// The primary key: names of its fields.
    #[serde(default)]
    pub primary_key: Vec<String>,
    /// Fields.
    #[serde(default)]
    pub fields: Vec<Field>,
    /// Dataset-scoped metrics.
    #[serde(default)]
    pub metrics: Vec<Metric>,
    /// Description.
    #[serde(default)]
    pub description: Option<String>,
    /// AI context.
    #[serde(default)]
    pub ai_context: AiContext,
    /// Predicates on its fields (by field name) that restrict its source rows: set for a view of
    /// a dataset (a CTE that filters it), never read from a model file.
    #[serde(skip)]
    pub row_filter: Vec<String>,
}

impl Dataset {
    /// A field by normalised name.
    pub fn field(&self, name: &str) -> Option<&Field> {
        self.fields.iter().find(|f| norm(&f.name) == norm(name))
    }

    /// A metric by normalised name.
    pub fn metric(&self, name: &str) -> Option<&Metric> {
        self.metrics.iter().find(|m| norm(&m.name) == norm(name))
    }

    /// `(namespace levels, table)` of the source.
    pub fn source_parts(&self) -> (Vec<String>, String) {
        let mut parts: Vec<String> = self.source.split('.').map(str::to_string).collect();
        let table = parts.pop().unwrap_or_default();
        (parts, table)
    }
}

/// Declared cardinality.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Deserialize, Default)]
pub enum Cardinality {
    /// Many `from` rows per `to` row (default).
    #[default]
    ManyToOne,
    /// One `from` row per many `to` rows.
    OneToMany,
    /// One to one.
    OneToOne,
}

/// A relationship.
#[derive(Debug, Clone, Deserialize)]
pub struct Relationship {
    /// Name.
    pub name: String,
    /// From dataset.
    pub from: String,
    /// To dataset.
    pub to: String,
    /// Fields of `from`.
    pub from_columns: Vec<String>,
    /// Fields of `to`, in the order of `from_columns`.
    pub to_columns: Vec<String>,
    /// Cardinality.
    #[serde(default)]
    pub cardinality: Cardinality,
}

/// A semantic model.
#[derive(Debug, Clone, Deserialize)]
pub struct Model {
    /// Format version.
    #[serde(default)]
    pub version: Option<String>,
    /// Name.
    pub name: String,
    /// Description.
    #[serde(default)]
    pub description: Option<String>,
    /// AI context.
    #[serde(default)]
    pub ai_context: AiContext,
    /// Datasets.
    #[serde(default)]
    pub datasets: Vec<Dataset>,
    /// Relationships.
    #[serde(default)]
    pub relationships: Vec<Relationship>,
    /// Model-scoped metrics.
    #[serde(default)]
    pub metrics: Vec<Metric>,
}

/// Ossie identifier normalisation: unquoted identifiers compare case-insensitively.
pub fn norm(s: &str) -> String {
    s.to_lowercase()
}

impl Model {
    /// A dataset by normalised name.
    pub fn dataset(&self, name: &str) -> Option<&Dataset> {
        self.datasets.iter().find(|d| norm(&d.name) == norm(name))
    }

    /// A model-scoped metric.
    pub fn metric(&self, name: &str) -> Option<&Metric> {
        self.metrics.iter().find(|m| norm(&m.name) == norm(name))
    }

    /// Parse YAML or JSON text.
    pub fn parse(text: &str, origin: &str) -> Result<Self> {
        let m: Model = if text.trim_start().starts_with('{') {
            serde_json::from_str(text).map_err(|e| Error::Config(format!("{origin}: {e}")))?
        } else {
            serde_saphyr::from_str(text).map_err(|e| Error::Config(format!("{origin}: {e}")))?
        };
        m.validate()
            .map_err(|e| Error::Config(format!("{origin}: {e}")))?;
        m.validate_verified()
            .map_err(|e| Error::Config(format!("{origin}: {e}")))?;
        Ok(m)
    }

    /// Every verified query must compile against this model, and questions must be unique: a
    /// stale verified query must not keep its mark.
    pub fn validate_verified(&self) -> std::result::Result<(), String> {
        let mut seen = HashSet::new();
        for v in self.ai_context.verified_queries() {
            if !seen.insert(v.question.trim().to_lowercase()) {
                return Err(format!("verified question {:?} appears twice", v.question));
            }
            let q = super::lower::MetricQuery::from_json(&v.query).map_err(|e| {
                format!(
                    "verified question {:?}: {}: {}",
                    v.question, e.code, e.message
                )
            })?;
            super::lower::lower(self, &q, crate::session::CATALOG_NAME).map_err(|e| {
                format!(
                    "verified question {:?}: {}: {}",
                    v.question, e.code, e.message
                )
            })?;
        }
        Ok(())
    }

    /// Check what the compiler relies on.
    pub fn validate(&self) -> std::result::Result<(), String> {
        if let Some(v) = &self.version {
            let supported = ["0.1", "0.2", "0.3"].iter().any(|p| v.starts_with(p));
            if !supported {
                return Err(format!("Ossie version {v} is not supported (0.1–0.3)"));
            }
        }
        let mut ds_names = HashSet::new();
        for d in &self.datasets {
            if !ds_names.insert(norm(&d.name)) {
                return Err(format!("dataset {} is defined twice", d.name));
            }
            if d.source.split('.').count() < 2 {
                return Err(format!(
                    "dataset {}: source {:?} must be namespace.table",
                    d.name, d.source
                ));
            }
            let mut names = HashSet::new();
            for f in &d.fields {
                if !names.insert(norm(&f.name)) {
                    return Err(format!(
                        "dataset {}: name {} is defined twice",
                        d.name, f.name
                    ));
                }
                let sql = f.expression.portable().ok_or_else(|| {
                    format!(
                        "field {}.{} has no OSSIE_SQL_2026 expression",
                        d.name, f.name
                    )
                })?;
                expr::parse(sql).map_err(|e| format!("field {}.{}: {e}", d.name, f.name))?;
            }
            if let Some(k) = d.primary_key.iter().find(|k| d.field(k).is_none()) {
                return Err(format!(
                    "dataset {}: primary_key names {k}, which is not a field; add it to fields",
                    d.name
                ));
            }
            for m in &d.metrics {
                if !names.insert(norm(&m.name)) {
                    return Err(format!(
                        "dataset {}: name {} is defined twice",
                        d.name, m.name
                    ));
                }
                let sql = m.expression.portable().ok_or_else(|| {
                    format!(
                        "metric {}.{} has no OSSIE_SQL_2026 expression",
                        d.name, m.name
                    )
                })?;
                let e =
                    expr::parse(sql).map_err(|e| format!("metric {}.{}: {e}", d.name, m.name))?;
                if expr::has_unaggregated_reference(&e) || expr::has_window(&e) {
                    return Err(format!(
                        "metric {}.{}: {sql} is not one value per group: aggregate every column, without OVER",
                        d.name, m.name
                    ));
                }
            }
        }
        let mut model_names = HashSet::new();
        for m in &self.metrics {
            if !model_names.insert(norm(&m.name)) {
                return Err(format!("model metric {} is defined twice", m.name));
            }
            let sql = m
                .expression
                .portable()
                .ok_or_else(|| format!("metric {} has no OSSIE_SQL_2026 expression", m.name))?;
            expr::parse(sql).map_err(|e| format!("metric {}: {e}", m.name))?;
        }
        for r in &self.relationships {
            for (d, columns) in [(&r.from, &r.from_columns), (&r.to, &r.to_columns)] {
                let Some(ds) = self.dataset(d) else {
                    return Err(format!("relationship {} names unknown dataset {d}", r.name));
                };
                if let Some(c) = columns.iter().find(|c| ds.field(c).is_none()) {
                    return Err(format!(
                        "relationship {}: {d}.{c} is not a field; add it to the fields of {d}",
                        r.name
                    ));
                }
            }
            if r.from_columns.len() != r.to_columns.len() || r.from_columns.is_empty() {
                return Err(format!(
                    "relationship {}: from_columns and to_columns must be non-empty and equally long",
                    r.name
                ));
            }
        }
        Ok(())
    }
}

/// Every loaded model.
#[derive(Debug, Clone, Default)]
pub struct Models {
    models: Vec<Model>,
}

impl Models {
    /// Load models: each file path as given, and every `*.ossie.{yaml,yml,json}` under a directory.
    pub fn load(paths: &[PathBuf]) -> Result<Self> {
        // Directories hold data contracts too: only `*.ossie.{yaml,yml,json}` are models.
        let files = crate::files::collect(
            paths,
            "metrics model",
            &[".ossie.yaml", ".ossie.yml", ".ossie.json"],
        )?;
        let mut models = Vec::new();
        let mut seen = HashMap::new();
        for f in files {
            let text = std::fs::read_to_string(&f)
                .map_err(|e| Error::Config(format!("{}: {e}", f.display())))?;
            let m = Model::parse(&text, &f.display().to_string())?;
            if let Some(prev) = seen.insert(norm(&m.name), f.clone()) {
                return Err(Error::Config(format!(
                    "model {} is defined in {} and {}",
                    m.name,
                    prev.display(),
                    f.display()
                )));
            }
            models.push(m);
        }
        Ok(Self { models })
    }

    /// From already-parsed models.
    pub fn from_models(models: Vec<Model>) -> Self {
        Self { models }
    }

    /// Only the named models (all of them when `names` is empty).
    pub fn subset(&self, names: &[String]) -> Self {
        if names.is_empty() {
            return self.clone();
        }
        let wanted: HashSet<String> = names.iter().map(|n| norm(n)).collect();
        Self {
            models: self
                .models
                .iter()
                .filter(|m| wanted.contains(&norm(&m.name)))
                .cloned()
                .collect(),
        }
    }

    /// All models.
    pub fn all(&self) -> &[Model] {
        &self.models
    }

    /// A model by name; with one model loaded, `None` selects it.
    pub fn get(&self, name: Option<&str>) -> std::result::Result<&Model, String> {
        match name {
            Some(n) => self
                .models
                .iter()
                .find(|m| norm(&m.name) == norm(n))
                .ok_or_else(|| format!("no model named {n}")),
            None if self.models.len() == 1 => Ok(&self.models[0]),
            None if self.models.is_empty() => {
                Err("no Ossie models are loaded (set metrics.models)".into())
            }
            None => Err(format!(
                "several models are loaded ({}); name one",
                self.models
                    .iter()
                    .map(|m| m.name.as_str())
                    .collect::<Vec<_>>()
                    .join(", ")
            )),
        }
    }

    /// Whether any model is loaded.
    pub fn is_empty(&self) -> bool {
        self.models.is_empty()
    }
}
