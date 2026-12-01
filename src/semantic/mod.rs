//! Governed metrics: Apache Ossie models compiled onto the lake.
//!
//! [`model`] loads and validates models, [`expr`] parses and rewrites expressions, [`lower`]
//! implements Ossie's wide-table (Layer 3) queries, and [`search`] finds metrics, fields and
//! values. Every query runs through [`crate::session::Lens`], so the caller's identity, the
//! catalog's restrictions and the budgets apply exactly as for SQL.

pub mod expr;
pub mod lower;
pub mod model;
pub mod search;

use serde::Serialize;

pub use lower::{Lowered, MetricQuery, OssieError};
pub use model::{Model, Models};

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
        let (model, lowered) = explain(models, model, q)?;
        let output = self.query(credential, corr, &lowered.sql).await?;
        Ok(MetricAnswer {
            output,
            lowered,
            model,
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
