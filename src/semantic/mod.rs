//! Governed metrics: Apache Ossie models compiled onto the lake.
//!
//! [`model`] loads and validates models, [`expr`] parses and rewrites expressions, [`lower`]
//! implements Ossie's wide-table (Layer 3) queries, and [`search`] finds metrics, fields and
//! values. Every query runs through [`crate::session::Lens`], so the caller's identity, the
//! catalog's restrictions and the budgets apply exactly as for SQL.

pub mod expr;
pub mod lower;
pub mod model;
pub mod relational;
pub mod search;

use std::collections::HashMap;

use serde::Serialize;

pub use lower::{Lowered, MetricQuery, OssieError, RowKey};
pub use model::{Model, Models, VerifiedQuery};

use crate::error::{Error, Result};
use crate::identity::CatalogCredential;
use crate::session::{CATALOG_NAME, Lens, QueryOutput, Statement};
use crate::trace::Correlation;

/// A metric answer: rows, provenance, and the lowering that produced them.
#[derive(Debug)]
pub struct MetricAnswer {
    /// Rows and provenance.
    pub output: QueryOutput,
    /// The statement that ran.
    pub lowered: Lowered,
    /// Model name.
    pub model: String,
    /// Set when the query is one an owner verified.
    pub verified: Option<Verified>,
}

/// The answer to a SQL statement.
#[derive(Debug)]
pub struct SqlAnswer {
    /// Rows and provenance.
    pub output: QueryOutput,
    /// The statement that ran: as written, or with its measures expanded.
    pub sql: String,
}

/// The mark on an answer whose query an owner verified.
#[derive(Debug, Clone, Serialize, PartialEq, Eq)]
pub struct Verified {
    /// The verified question.
    pub question: String,
    /// Who checked it.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub verified_by: Option<String>,
    /// When.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub verified_at: Option<String>,
}

/// A verified query as listed: the model it belongs to, the question and the query.
#[derive(Debug, Clone, Serialize)]
pub struct VerifiedListing {
    /// Model name.
    pub model: String,
    /// The question and its query.
    #[serde(flatten)]
    pub query: model::VerifiedQuery,
}

/// What makes two queries the same question: references compared case-insensitively and in any
/// order (aliases ignored), the filter with its whitespace collapsed. Nothing looser: a mark on a
/// different query would lend it an owner's trust.
fn match_key(q: &MetricQuery) -> (Vec<String>, Vec<String>, Option<String>) {
    let refs = |v: &[lower::Entry]| {
        let mut r: Vec<String> = v.iter().map(|e| model::norm(&e.reference)).collect();
        r.sort();
        r
    };
    let filter = q.filter.as_deref().map(collapse).filter(|f| !f.is_empty());
    (refs(&q.metrics), refs(&q.dimensions), filter)
}

/// Runs of whitespace become one space — outside quotes only: `'SMB  Large'` is another value.
fn collapse(f: &str) -> String {
    let mut out = String::with_capacity(f.len());
    let mut quote: Option<char> = None;
    let mut space = false;
    for ch in f.trim().chars() {
        match quote {
            Some(q) => {
                out.push(ch);
                if ch == q {
                    quote = None;
                }
            }
            None if ch.is_whitespace() => space = true,
            None => {
                if space {
                    out.push(' ');
                    space = false;
                }
                if ch == '\'' || ch == '"' {
                    quote = Some(ch);
                }
                out.push(ch);
            }
        }
    }
    out
}

/// The verified query `q` equals, if any.
pub fn verified(models: &Models, model: Option<&str>, q: &MetricQuery) -> Option<Verified> {
    let m = models.get(model).ok()?;
    let key = match_key(q);
    m.ai_context
        .verified_queries()
        .iter()
        .find(|v| MetricQuery::from_json(&v.query).is_ok_and(|vq| match_key(&vq) == key))
        .map(|v| Verified {
            question: v.question.clone(),
            verified_by: v.verified_by.clone(),
            verified_at: v.verified_at.clone(),
        })
}

/// Every verified query of the loaded models (or of one).
pub fn verified_queries(models: &Models, only: Option<&str>) -> Vec<VerifiedListing> {
    models
        .all()
        .iter()
        .filter(|m| only.is_none_or(|o| model::norm(o) == model::norm(&m.name)))
        .flat_map(|m| {
            m.ai_context
                .verified_queries()
                .iter()
                .map(|v| VerifiedListing {
                    model: m.name.clone(),
                    query: v.clone(),
                })
        })
        .collect()
}

/// A metric as listed to people and agents.
#[derive(Debug, Clone, Serialize)]
pub struct MetricInfo {
    /// Reference to use in a query (`dataset.metric` or `metric`).
    pub name: String,
    /// Model.
    pub model: String,
    /// Description.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub description: Option<String>,
    /// Logical type.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub datatype: Option<String>,
    /// Synonyms.
    #[serde(skip_serializing_if = "Vec::is_empty")]
    pub synonyms: Vec<String>,
    /// Fields usable as dimensions with this metric (reachable without ambiguity).
    pub dimensions: Vec<String>,
}

/// Every metric of the loaded models that a wide-table query can answer, with the dimensions each
/// can be grouped by.
pub fn list(models: &Models, only: Option<&str>) -> Vec<MetricInfo> {
    let mut out = Vec::new();
    for m in models
        .all()
        .iter()
        .filter(|m| only.is_none_or(|o| model::norm(o) == model::norm(&m.name)))
    {
        // By home datasets: metrics that share them share their dimensions.
        let mut groupable: HashMap<Vec<String>, Vec<&model::Dataset>> = HashMap::new();
        let scoped = m.datasets.iter().flat_map(|d| {
            d.metrics
                .iter()
                .map(move |x| (format!("{}.{}", d.name, x.name), x))
        });
        for (name, x) in scoped.chain(m.metrics.iter().map(|x| (x.name.clone(), x))) {
            let alone = MetricQuery {
                metrics: vec![lower::Entry {
                    reference: name.clone(),
                    alias: None,
                }],
                ..Default::default()
            };
            let Ok(lowered) = lower::lower(m, &alone, CATALOG_NAME) else {
                continue; // deferred constructs (a windowed metric)
            };
            let dimensions = groupable
                .entry(lowered.branches)
                .or_insert_with_key(|homes| lower::groupable(m, homes))
                .iter()
                .flat_map(|d| d.fields.iter().map(move |f| (d, f)))
                // Asked for together, two columns of one name need an alias.
                .filter(|(_, f)| model::norm(&f.name) != model::norm(&x.name))
                .map(|(d, f)| format!("{}.{}", d.name, f.name))
                .collect();
            out.push(MetricInfo {
                dimensions,
                name,
                model: m.name.clone(),
                description: x.description.clone(),
                datatype: x.datatype.clone(),
                synonyms: x.ai_context.synonyms().to_vec(),
            });
        }
    }
    out
}

/// Lower a query against a model (no execution).
pub fn explain(models: &Models, model: Option<&str>, q: &MetricQuery) -> Result<(String, Lowered)> {
    let m = models.get(model).map_err(Error::Config)?;
    let lowered = lower::lower(m, q, CATALOG_NAME).map_err(Error::from)?;
    Ok((m.name.clone(), lowered))
}

impl Lens {
    /// Answer a metric query under the caller's identity.
    pub async fn metric(
        &self,
        models: &Models,
        model: Option<&str>,
        q: &MetricQuery,
        credential: CatalogCredential,
        corr: Correlation,
    ) -> Result<MetricAnswer> {
        let verified = verified(models, model, q);
        let (model, lowered) = explain(models, model, q)?;
        let output = self
            .query(credential.clone(), corr.clone(), &lowered.sql)
            .await?;
        self.require_row_identity(&lowered.row_keys, &output, credential, corr)
            .await?;
        Ok(MetricAnswer {
            output,
            lowered,
            model,
            verified,
        })
    }

    /// Run a statement under the caller's identity, with `AGG()` over the relations of `models`.
    /// This is what `berglens query`, `/v1/query` and the MCP tool run.
    pub async fn sql(
        &self,
        models: &Models,
        statement: impl Into<Statement>,
        credential: CatalogCredential,
        corr: Correlation,
    ) -> Result<SqlAnswer> {
        let mut statement = statement.into();
        let mut row_keys = Vec::new();
        if let Some(x) = relational::expand(models, &statement.sql, CATALOG_NAME)? {
            statement.sql = x.sql;
            row_keys = x.row_keys;
        }
        let sql = statement.sql.clone();
        let output = self
            .query(credential.clone(), corr.clone(), statement)
            .await?;
        self.require_row_identity(&row_keys, &output, credential, corr)
            .await?;
        Ok(SqlAnswer { output, sql })
    }

    /// Refuse an answer that counted rows by a key the caller sees masked, unless the mask keeps
    /// different values different. The masks are those the executed plan applied.
    async fn require_row_identity(
        &self,
        keys: &[RowKey],
        output: &QueryOutput,
        credential: CatalogCredential,
        corr: Correlation,
    ) -> Result<()> {
        for k in keys {
            // A source may name a branch or tag (`orders@audit`): the table's masks apply.
            let table = k.table.split('@').next().unwrap_or(&k.table);
            let name = format!("{}.{table}", k.namespace.join("."));
            let masks = output
                .provenance
                .tables
                .iter()
                .filter(|t| t.table == name)
                .flat_map(|t| &t.restrictions.masks);
            for (column, action) in masks {
                let covers = |c: &String| {
                    column == c
                        || column
                            .strip_prefix(c.as_str())
                            .is_some_and(|rest| rest.starts_with('.'))
                };
                if !k.columns.iter().any(covers) {
                    continue;
                }
                if action.starts_with("sha-256-")
                    && self
                        .load_table(credential.clone(), corr.clone(), &k.namespace, table)
                        .await?
                        .metadata
                        .current_schema()
                        .field_by_name(column)
                        .is_some_and(|f| hash_is_distinct(&f.field_type))
                {
                    continue;
                }
                return Err(Error::Metric {
                    code: "E_NO_ROW_IDENTITY",
                    message: format!(
                        "{} counts each row once by its primary key, but {name}.{column} is masked for you ({action}): different rows can look the same",
                        k.dataset
                    ),
                });
            }
        }
        Ok(())
    }
}

/// Whether the SHA-256 masks keep different values of a type different: text and binary hold the
/// whole hash and a long eight bytes of it, but an int only four, too few for a large table.
fn hash_is_distinct(t: &iceberg::spec::Type) -> bool {
    use iceberg::spec::{PrimitiveType as P, Type};
    matches!(t, Type::Primitive(P::String | P::Binary | P::Long))
}

impl From<OssieError> for Error {
    fn from(e: OssieError) -> Self {
        Error::Metric {
            code: e.code,
            message: e.message,
        }
    }
}

#[cfg(test)]
mod collapse_tests {
    #[test]
    fn whitespace_inside_quotes_counts() {
        assert_eq!(super::collapse("  a   =  'x  y' "), "a = 'x  y'");
        assert_ne!(super::collapse("a = 'x  y'"), super::collapse("a = 'x y'"));
        assert_eq!(
            super::collapse("a = \"Q  R\"   and b"),
            "a = \"Q  R\" and b"
        );
    }
}
