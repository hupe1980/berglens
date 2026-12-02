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

use serde::Serialize;

pub use lower::{Lowered, MetricQuery, OssieError};
pub use model::{Model, Models, VerifiedQuery};

use crate::error::{Error, Result};
use crate::identity::CatalogCredential;
use crate::session::{CATALOG_NAME, Lens, QueryOutput};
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

/// Every metric of the loaded models, with the dimensions each can be grouped by.
pub fn list(models: &Models, only: Option<&str>) -> Vec<MetricInfo> {
    let mut out = Vec::new();
    for m in models
        .all()
        .iter()
        .filter(|m| only.is_none_or(|o| model::norm(o) == model::norm(&m.name)))
    {
        let dims_for = |metric: &str| -> Vec<String> {
            let mut v = Vec::new();
            for d in &m.datasets {
                for f in &d.fields {
                    let reference = format!("{}.{}", d.name, f.name);
                    let q = MetricQuery {
                        dimensions: vec![lower::Entry {
                            reference: reference.clone(),
                            alias: None,
                        }],
                        metrics: vec![lower::Entry {
                            reference: metric.to_string(),
                            alias: None,
                        }],
                        filter: None,
                    };
                    if lower::lower(m, &q, CATALOG_NAME).is_ok() {
                        v.push(reference);
                    }
                }
            }
            v
        };
        for d in &m.datasets {
            for x in &d.metrics {
                let name = format!("{}.{}", d.name, x.name);
                out.push(MetricInfo {
                    dimensions: dims_for(&name),
                    name,
                    model: m.name.clone(),
                    description: x.description.clone(),
                    datatype: x.datatype.clone(),
                    synonyms: x.ai_context.synonyms().to_vec(),
                });
            }
        }
        for x in &m.metrics {
            if lower::lower(
                m,
                &MetricQuery {
                    metrics: vec![lower::Entry {
                        reference: x.name.clone(),
                        alias: None,
                    }],
                    ..Default::default()
                },
                CATALOG_NAME,
            )
            .is_err()
            {
                continue; // not answerable under Layer 3 (deferred constructs)
            }
            out.push(MetricInfo {
                dimensions: dims_for(&x.name),
                name: x.name.clone(),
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
        let output = self.query(credential, corr, &lowered.sql).await?;
        Ok(MetricAnswer {
            output,
            lowered,
            model,
            verified,
        })
    }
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
