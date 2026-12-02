//! Find metrics and fields by what people call them, and dimension values by what they contain.
//!
//! Names, descriptions, synonyms and examples are scored in memory. Values are found with small
//! queries — `SELECT DISTINCT <field> … WHERE strpos(lower(<field>), lower('<term>')) > 0 LIMIT 5`
//! built from the AST — each run through [`Lens::query`], so the caller's identity and the
//! catalog's restrictions apply: a masked column is searched in its masked form only.

use futures::StreamExt;
use serde::Serialize;

use super::expr::{self, column, quoted};
use super::model::{Dataset, Field, Models, norm};
use crate::error::Result;
use crate::identity::CatalogCredential;
use crate::session::{CATALOG_NAME, Lens};
use crate::trace::Correlation;

/// Most string fields probed for values per search.
const VALUE_FIELDS: usize = 12;
/// Values returned per field.
const VALUES_PER_FIELD: usize = 5;

/// One search result.
#[derive(Debug, Clone, Serialize)]
pub struct Match {
    /// `verified`, `metric`, `field` or `value`.
    pub kind: &'static str,
    /// Reference to use in a query.
    pub name: String,
    /// Model.
    pub model: String,
    /// Why it matched.
    pub why: String,
    /// Matching values (kind `value`).
    #[serde(skip_serializing_if = "Vec::is_empty")]
    pub values: Vec<String>,
    /// The query that answers a verified question (kind `verified`): run it with `query_metric`.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub query: Option<serde_json::Value>,
    #[serde(skip)]
    score: u32,
}

fn score(words: &[String], name: &str, synonyms: &[String], text: &str) -> (u32, String) {
    let name_l = name.to_lowercase().replace('_', " ");
    let text_l = text.to_lowercase();
    let mut s = 0;
    let mut why = Vec::new();
    for w in words {
        if name_l.contains(w.as_str()) {
            s += 3;
            why.push(format!("name contains “{w}”"));
        } else if let Some(syn) = synonyms
            .iter()
            .find(|x| x.to_lowercase().contains(w.as_str()))
        {
            s += 3;
            why.push(format!("synonym “{syn}”"));
        } else if text_l.contains(w.as_str()) {
            s += 1;
            why.push(format!("description mentions “{w}”"));
        }
    }
    (s, why.join(", "))
}

/// Search the loaded models and, under the caller's identity, dimension values.
pub async fn search(
    lens: &Lens,
    models: &Models,
    query: &str,
    limit: usize,
    credential: CatalogCredential,
    corr: Correlation,
) -> Result<Vec<Match>> {
    let term: String = query.trim().chars().take(100).collect();
    let words: Vec<String> = term
        .to_lowercase()
        .split_whitespace()
        .filter(|w| w.len() > 1)
        .map(str::to_string)
        .collect();
    let mut out: Vec<Match> = Vec::new();
    let mut probes: Vec<(String, &Dataset, &Field, u32)> = Vec::new();
    for m in models.all() {
        // Questions an owner verified rank first: their answer is the checked one.
        for v in m.ai_context.verified_queries() {
            let (s, why) = score(&words, &v.question, &[], "");
            if s > 0 {
                out.push(Match {
                    kind: "verified",
                    name: v.question.clone(),
                    model: m.name.clone(),
                    why: format!("verified question: {why}"),
                    values: vec![],
                    query: Some(v.query.clone()),
                    score: s + 4,
                });
            }
        }
        for d in &m.datasets {
            for x in &d.metrics {
                let (s, why) = score(
                    &words,
                    &x.name,
                    x.ai_context.synonyms(),
                    &format!(
                        "{} {}",
                        x.description.clone().unwrap_or_default(),
                        x.ai_context.text()
                    ),
                );
                if s > 0 {
                    out.push(Match {
                        kind: "metric",
                        name: format!("{}.{}", d.name, x.name),
                        model: m.name.clone(),
                        why,
                        values: vec![],
                        query: None,
                        score: s + 1,
                    });
                }
            }
            for f in &d.fields {
                let (s, why) = score(
                    &words,
                    &f.name,
                    f.ai_context.synonyms(),
                    &format!(
                        "{} {}",
                        f.description.clone().unwrap_or_default(),
                        f.ai_context.text()
                    ),
                );
                if s > 0 {
                    out.push(Match {
                        kind: "field",
                        name: format!("{}.{}", d.name, f.name),
                        model: m.name.clone(),
                        why,
                        values: vec![],
                        query: None,
                        score: s,
                    });
                }
                if f.is_string() {
                    probes.push((m.name.clone(), d, f, s));
                }
            }
        }
        for x in &m.metrics {
            let (s, why) = score(
                &words,
                &x.name,
                x.ai_context.synonyms(),
                &format!(
                    "{} {}",
                    x.description.clone().unwrap_or_default(),
                    x.ai_context.text()
                ),
            );
            if s > 0 {
                out.push(Match {
                    kind: "metric",
                    name: x.name.clone(),
                    model: m.name.clone(),
                    why,
                    values: vec![],
                    query: None,
                    score: s + 1,
                });
            }
        }
    }
    if !term.is_empty() {
        probes.sort_by_key(|p| std::cmp::Reverse(p.3));
        probes.truncate(VALUE_FIELDS);
        let jobs: Vec<(String, String, String)> = probes
            .into_iter()
            .filter_map(|(model, d, f, _)| {
                Some((
                    model,
                    format!("{}.{}", d.name, f.name),
                    value_sql(d, f, &term).ok()?,
                ))
            })
            .collect();
        let found: Vec<Option<Match>> = futures::stream::iter(jobs)
            .map(|(model, name, sql)| {
                let cred = credential.clone();
                let corr = corr.clone();
                let term = term.clone();
                async move {
                    let out = lens.query(cred, corr, &sql).await.ok()?;
                    let values: Vec<String> = out
                        .batches
                        .iter()
                        .flat_map(|b| {
                            let c = arrow::compute::cast(
                                b.column(0),
                                &arrow::datatypes::DataType::Utf8,
                            )
                            .ok();
                            c.map(|c| {
                                use arrow::array::AsArray;
                                c.as_string::<i32>()
                                    .iter()
                                    .flatten()
                                    .map(str::to_string)
                                    .collect::<Vec<_>>()
                            })
                            .unwrap_or_default()
                        })
                        .collect();
                    (!values.is_empty()).then(|| Match {
                        kind: "value",
                        name,
                        model,
                        why: format!("values contain “{term}”"),
                        values,
                        query: None,
                        score: 4,
                    })
                }
            })
            .buffer_unordered(4)
            .collect()
            .await;
        out.extend(found.into_iter().flatten());
    }
    out.sort_by(|a, b| b.score.cmp(&a.score).then_with(|| a.name.cmp(&b.name)));
    out.truncate(limit.clamp(1, 50));
    Ok(out)
}

/// `SELECT DISTINCT f AS v FROM t AS d WHERE strpos(lower(CAST(f AS VARCHAR)), lower('<term>')) > 0 LIMIT 5`, with
/// the term as a printed (escaped) string literal.
fn value_sql(d: &Dataset, f: &Field, term: &str) -> std::result::Result<String, String> {
    let mut fe = expr::parse(f.expression.portable().unwrap_or_default())?;
    let alias = norm(&d.name);
    expr::rewrite_references(&mut fe, &mut |p| {
        Ok(column(
            &alias,
            p.last().map(String::as_str).unwrap_or_default(),
        ))
    })?;
    let lit = expr::string_literal(term);
    let (ns, table) = d.source_parts();
    Ok(format!(
        "SELECT DISTINCT {fe} AS v FROM {}.{}.{} AS {} WHERE strpos(lower(CAST({fe} AS VARCHAR)), lower({lit})) > 0 LIMIT {VALUES_PER_FIELD}",
        quoted(CATALOG_NAME),
        quoted(&ns.join(".")),
        quoted(&table),
        quoted(&alias)
    ))
}
