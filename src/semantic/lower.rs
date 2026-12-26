//! Ossie Layer 3 (wide-table) queries: binding, validation in the specification's error order,
//! and lowering to one SQL statement.
//!
//! The lowering follows `wide_table_semantics.md` §5: metric components, reachability over
//! many-to-one and one-to-one steps, one branch per home dataset with `LEFT JOIN`s and the filter,
//! stitching on NULL-equal keys with empty-input values, and anchors for dimension-only queries.
//! When a branch joins other datasets and its home dataset declares a primary key, it aggregates
//! over the distinct dimensions, key and columns its metrics read, so each home row counts once per
//! group (Layer 2). Such a key must tell rows apart in what the caller sees: see [`RowKey`].

use std::collections::{BTreeSet, HashMap};

use serde_json::Value;
use sqlparser::ast::Expr;

use super::expr::{self, column, nested, quoted};
use super::model::{Cardinality, Dataset, Field, Metric, Model, norm};

/// An Ossie error: a code from the specification's table and a message for the caller.
#[derive(Debug, Clone, PartialEq, Eq, serde::Serialize)]
pub struct OssieError {
    /// `E_…` code.
    pub code: &'static str,
    /// What is wrong and how to fix it.
    pub message: String,
}

impl std::fmt::Display for OssieError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "{}: {}", self.code, self.message)
    }
}

fn err(code: &'static str, message: impl Into<String>) -> OssieError {
    OssieError {
        code,
        message: message.into(),
    }
}

/// One query entry: a reference and an optional alias.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Entry {
    /// `dataset.field`, `dataset.metric` or `metric`.
    pub reference: String,
    /// Output alias.
    pub alias: Option<String>,
}

/// A Layer 3 query (JSON binding, `wide_table_semantics.md` §3.7).
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct MetricQuery {
    /// Grouping fields.
    pub dimensions: Vec<Entry>,
    /// Metrics.
    pub metrics: Vec<Entry>,
    /// Row predicate.
    pub filter: Option<String>,
}

impl MetricQuery {
    /// Parse the JSON binding; anything malformed or unknown is `E_INVALID_QUERY`.
    pub fn from_json(v: &Value) -> Result<Self, OssieError> {
        let o = v
            .as_object()
            .ok_or_else(|| err("E_INVALID_QUERY", "a query is a JSON object"))?;
        for k in o.keys() {
            if !matches!(k.as_str(), "dimensions" | "metrics" | "filter") {
                return Err(err(
                    "E_INVALID_QUERY",
                    format!("unknown query part {k:?}; use dimensions, metrics and filter"),
                ));
            }
        }
        let entries = |key: &str, inner: &str| -> Result<Vec<Entry>, OssieError> {
            match o.get(key) {
                None => Ok(vec![]),
                Some(Value::Array(a)) => a
                    .iter()
                    .map(|x| match x {
                        Value::String(s) => Ok(Entry {
                            reference: s.clone(),
                            alias: None,
                        }),
                        Value::Object(e) => {
                            for k in e.keys() {
                                if k != inner && k != "alias" {
                                    return Err(err(
                                        "E_INVALID_QUERY",
                                        format!("unknown property {k:?} in a {key} entry"),
                                    ));
                                }
                            }
                            let reference =
                                e.get(inner).and_then(Value::as_str).ok_or_else(|| {
                                    err(
                                        "E_INVALID_QUERY",
                                        format!("a {key} object needs a string {inner:?}"),
                                    )
                                })?;
                            let alias = match e.get("alias") {
                                None => None,
                                Some(Value::String(a)) => Some(a.clone()),
                                Some(_) => {
                                    return Err(err("E_INVALID_QUERY", "alias must be a string"));
                                }
                            };
                            Ok(Entry {
                                reference: reference.to_string(),
                                alias,
                            })
                        }
                        _ => Err(err(
                            "E_INVALID_QUERY",
                            format!("{key} entries are strings or objects"),
                        )),
                    })
                    .collect(),
                Some(_) => Err(err("E_INVALID_QUERY", format!("{key} must be a list"))),
            }
        };
        let filter = match o.get("filter") {
            None => None,
            Some(Value::String(s)) => Some(s.clone()),
            Some(_) => {
                return Err(err(
                    "E_INVALID_QUERY",
                    "filter must be an expression string",
                ));
            }
        };
        Ok(Self {
            dimensions: entries("dimensions", "field")?,
            metrics: entries("metrics", "metric")?,
            filter,
        })
    }
}

/// The result of lowering.
#[derive(Debug, Clone, serde::Serialize)]
pub struct Lowered {
    /// The statement to run.
    pub sql: String,
    /// Output column names, in order.
    pub columns: Vec<String>,
    /// Home datasets of the branches.
    pub branches: Vec<String>,
    /// Assumptions the lowering made.
    pub notes: Vec<String>,
    /// The keys the statement counts rows by.
    #[serde(skip)]
    pub row_keys: Vec<RowKey>,
}

/// A primary key a statement counts rows by. The answer is right only when a caller's column masks
/// keep different key values different.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct RowKey {
    /// Dataset, for messages.
    pub dataset: String,
    /// Namespace levels of its source table.
    pub namespace: Vec<String>,
    /// Its source table.
    pub table: String,
    /// The source columns the key's fields read.
    pub columns: Vec<String>,
}

impl RowKey {
    /// The primary key of `ds`.
    pub(crate) fn of(ds: &Dataset) -> Result<Self, OssieError> {
        let (namespace, table) = ds.source_parts();
        let mut columns = Vec::new();
        for k in &ds.primary_key {
            for r in expr::references(&key_field(ds, k)?) {
                columns.extend(r.last().cloned());
            }
        }
        columns.sort();
        columns.dedup();
        Ok(Self {
            dataset: ds.name.clone(),
            namespace,
            table,
            columns,
        })
    }
}

/// The expression of a field named by a primary key or a relationship.
fn key_field(ds: &Dataset, name: &str) -> Result<Expr, OssieError> {
    let f = ds.field(name).ok_or_else(|| {
        err(
            "E_NAME_NOT_FOUND",
            format!("{}.{name} is not a field", ds.name),
        )
    })?;
    field_expr(ds, f)
}

#[derive(Debug, Clone)]
enum Resolved<'m> {
    Field(&'m Dataset, &'m Field),
    DsMetric(&'m Dataset, &'m Metric),
    ModelMetric(&'m Metric),
    NotFound,
}

fn resolve<'m>(model: &'m Model, reference: &str) -> Resolved<'m> {
    let parts: Vec<&str> = reference.split('.').collect();
    match parts.as_slice() {
        [name] => model
            .metric(name)
            .map(Resolved::ModelMetric)
            .unwrap_or(Resolved::NotFound),
        [ds, name] => match model.dataset(ds) {
            Some(d) => match (d.field(name), d.metric(name)) {
                (Some(f), _) => Resolved::Field(d, f),
                (_, Some(m)) => Resolved::DsMetric(d, m),
                _ => Resolved::NotFound,
            },
            None => Resolved::NotFound,
        },
        _ => Resolved::NotFound,
    }
}

/// A component: one aggregate expression over one home dataset.
#[derive(Debug, Clone)]
struct Component {
    home: String,
    expr: Expr,
}

/// A metric as components plus the expression combining them (`None`: the single component).
#[derive(Debug, Clone)]
struct MetricPlan {
    components: Vec<usize>,
    combine: Option<Expr>,
    homes: BTreeSet<String>,
}

/// A step across a relationship: from dataset, to dataset, pairs of fields to join on.
#[derive(Debug, Clone)]
struct Step {
    from: String,
    to: String,
    pairs: Vec<(String, String)>,
}

fn steps(model: &Model) -> Vec<Step> {
    let mut out = Vec::new();
    for r in &model.relationships {
        let fwd = Step {
            from: norm(&r.from),
            to: norm(&r.to),
            pairs: r
                .from_columns
                .iter()
                .cloned()
                .zip(r.to_columns.iter().cloned())
                .collect(),
        };
        let back = Step {
            from: norm(&r.to),
            to: norm(&r.from),
            pairs: r
                .to_columns
                .iter()
                .cloned()
                .zip(r.from_columns.iter().cloned())
                .collect(),
        };
        match r.cardinality {
            Cardinality::ManyToOne => out.push(fwd),
            Cardinality::OneToMany => out.push(back),
            Cardinality::OneToOne => {
                out.push(fwd);
                out.push(back);
            }
        }
    }
    out
}

/// Every simple path from `x` to `y` (the empty path when equal), capped.
fn paths(steps: &[Step], x: &str, y: &str) -> Vec<Vec<Step>> {
    let mut out = Vec::new();
    let mut stack = vec![(x.to_string(), Vec::<Step>::new(), vec![x.to_string()])];
    while let Some((at, path, seen)) = stack.pop() {
        if at == y {
            out.push(path);
            if out.len() > 4 {
                break;
            }
            continue;
        }
        for s in steps
            .iter()
            .filter(|s| s.from == at && !seen.contains(&s.to))
        {
            let mut p = path.clone();
            p.push(s.clone());
            let mut sn = seen.clone();
            sn.push(s.to.clone());
            stack.push((s.to.clone(), p, sn));
        }
    }
    out
}

/// `"catalog"."ns"."table" AS "dataset"`: a dataset's source, aliased as its fields expect.
pub(crate) fn table_ref(ds: &Dataset, catalog: &str) -> String {
    let (ns, table) = ds.source_parts();
    format!(
        "{}.{}.{} AS {}",
        quoted(catalog),
        quoted(&ns.join(".")),
        quoted(&table),
        quoted(&norm(&ds.name))
    )
}

/// Every dataset whose fields can group a metric with these home datasets: each home reaches it,
/// by one path.
pub(crate) fn groupable<'m>(model: &'m Model, homes: &[String]) -> Vec<&'m Dataset> {
    let st = steps(model);
    model
        .datasets
        .iter()
        .filter(|d| {
            homes
                .iter()
                .all(|h| paths(&st, h, &norm(&d.name)).len() == 1)
        })
        .collect()
}

/// A field's expression with its source columns qualified by the dataset alias.
pub(crate) fn field_expr(ds: &Dataset, f: &Field) -> Result<Expr, OssieError> {
    let sql = f.expression.portable().unwrap_or_default();
    let mut e = expr::parse(sql).map_err(|m| {
        err(
            "E_INVALID_QUERY",
            format!("field {}.{}: {m}", ds.name, f.name),
        )
    })?;
    expr::true_division(&mut e);
    let alias = norm(&ds.name);
    expr::rewrite_references(&mut e, &mut |p| match p {
        [col] => Ok(column(&alias, col)),
        _ => Err(format!(
            "field {}.{} must reference its own columns only",
            ds.name, f.name
        )),
    })
    .map_err(|m| err("E_INVALID_QUERY", m))?;
    Ok(nested(e))
}

/// Rewrite a dataset-scoped metric: bare names are fields (or columns) of `ds`.
fn ds_metric_expr(ds: &Dataset, m: &Metric) -> Result<Expr, OssieError> {
    let mut e = expr::parse(m.expression.portable().unwrap_or_default()).map_err(|x| {
        err(
            "E_INVALID_QUERY",
            format!("metric {}.{}: {x}", ds.name, m.name),
        )
    })?;
    expr::true_division(&mut e);
    let alias = norm(&ds.name);
    expr::rewrite_references(&mut e, &mut |p| {
        let name = p.last().cloned().unwrap_or_default();
        if p.len() == 2 && p[0] != alias {
            return Err(format!(
                "metric {}.{} reads dataset {}",
                ds.name, m.name, p[0]
            ));
        }
        match ds.field(&name) {
            Some(f) => field_expr(ds, f).map_err(|e| e.message),
            None => Ok(column(&alias, &name)),
        }
    })
    .map_err(|x| err("E_NAME_NOT_FOUND", x))?;
    Ok(e)
}

/// Rewrite `dataset.field` references (filters, model metrics).
fn qualified_expr(model: &Model, mut e: Expr) -> Result<Expr, OssieError> {
    expr::true_division(&mut e);
    expr::rewrite_references(&mut e, &mut |p| match p {
        [d, f] => match model
            .dataset(d)
            .and_then(|ds| ds.field(f).map(|fl| (ds, fl)))
        {
            Some((ds, fl)) => field_expr(ds, fl).map_err(|x| x.message),
            None => Err(format!("{d}.{f} is not a field of the model")),
        },
        other => Err(format!("{} must be written dataset.field", other.join("."))),
    })
    .map_err(|m| err("E_NAME_NOT_FOUND", m))?;
    Ok(e)
}

/// The fields and metrics whose own name is that of `reference`, written the way a query names
/// them: `total_revenue` → `orders.total_revenue`.
fn did_you_mean(model: &Model, reference: &str) -> String {
    let wanted = reference.rsplit('.').next().unwrap_or(reference);
    let mut names: Vec<String> = model
        .datasets
        .iter()
        .flat_map(|d| {
            let fields = d.fields.iter().map(|f| &f.name);
            let metrics = d.metrics.iter().map(|m| &m.name);
            fields
                .chain(metrics)
                .filter(|n| n.eq_ignore_ascii_case(wanted))
                .map(|n| format!("{}.{n}", d.name))
        })
        .collect();
    names.extend(
        model
            .metrics
            .iter()
            .map(|m| m.name.clone())
            .filter(|n| n.eq_ignore_ascii_case(wanted)),
    );
    match names.is_empty() {
        true => String::new(),
        false => format!("; did you mean {}?", names.join(" or ")),
    }
}

/// Datasets an expression reads (`dataset.field` references).
fn datasets_of(refs: &[Vec<String>]) -> BTreeSet<String> {
    refs.iter()
        .filter(|p| p.len() == 2)
        .map(|p| p[0].clone())
        .collect()
}

fn aggregate_datasets(call: &Expr) -> (BTreeSet<String>, BTreeSet<String>) {
    // (datasets its arguments read, datasets its FILTER reads)
    let Expr::Function(f) = call else {
        return Default::default();
    };
    let mut args = f.clone();
    let filter = args.filter.take();
    let arg_refs = expr::references(&Expr::Function(args));
    let filter_refs = filter.map(|x| expr::references(&x)).unwrap_or_default();
    (datasets_of(&arg_refs), datasets_of(&filter_refs))
}

/// Validate and lower a query against a model. `catalog` is the SQL catalog name.
pub fn lower(model: &Model, q: &MetricQuery, catalog: &str) -> Result<Lowered, OssieError> {
    // 1. Malformed parts: the filter must be one expression with no subquery.
    let filter = match &q.filter {
        None => None,
        Some(text) => {
            let e = expr::parse(text).map_err(|m| {
                err(
                    "E_INVALID_QUERY",
                    format!("filter is not an expression: {m}"),
                )
            })?;
            if expr::has_subquery(&e) {
                return Err(err("E_INVALID_QUERY", "filter must not contain a subquery"));
            }
            Some(e)
        }
    };
    // 2.
    if q.dimensions.is_empty() && q.metrics.is_empty() {
        return Err(err(
            "E_EMPTY_AGGREGATION_QUERY",
            "name at least one dimension or metric",
        ));
    }
    // 3–5. Resolution.
    let dims: Vec<Resolved> = q
        .dimensions
        .iter()
        .map(|e| resolve(model, &e.reference))
        .collect();
    let mets: Vec<Resolved> = q
        .metrics
        .iter()
        .map(|e| resolve(model, &e.reference))
        .collect();
    let filter_refs = filter.as_ref().map(expr::references).unwrap_or_default();
    for (e, r) in q
        .dimensions
        .iter()
        .zip(&dims)
        .chain(q.metrics.iter().zip(&mets))
    {
        if matches!(r, Resolved::NotFound) {
            return Err(err(
                "E_NAME_NOT_FOUND",
                format!(
                    "{} is not a field or metric of model {}{}",
                    e.reference,
                    model.name,
                    did_you_mean(model, &e.reference)
                ),
            ));
        }
    }
    for p in &filter_refs {
        let reference = p.join(".");
        if matches!(resolve(model, &reference), Resolved::NotFound) {
            return Err(err(
                "E_NAME_NOT_FOUND",
                format!("filter reference {reference} does not resolve; write dataset.field"),
            ));
        }
    }
    for (e, r) in q.dimensions.iter().zip(&dims) {
        if matches!(r, Resolved::DsMetric(..) | Resolved::ModelMetric(_)) {
            return Err(err(
                "E_METRIC_IN_DIMENSIONS",
                format!("{} is a metric; move it to metrics", e.reference),
            ));
        }
    }
    for (e, r) in q.metrics.iter().zip(&mets) {
        if matches!(r, Resolved::Field(..)) {
            return Err(err(
                "E_FIELD_IN_METRICS",
                format!("{} is a field; move it to dimensions", e.reference),
            ));
        }
    }
    // 6–8. Filter rules.
    let mut filter_dataset = None;
    if let Some(f) = &filter {
        let metric_ref = filter_refs.iter().any(|p| {
            matches!(
                resolve(model, &p.join(".")),
                Resolved::DsMetric(..) | Resolved::ModelMetric(_)
            )
        });
        if expr::has_aggregate(f) || metric_ref {
            return Err(err(
                "E_AGGREGATE_IN_WHERE",
                "the filter applies before aggregation: no aggregates or metrics",
            ));
        }
        if expr::has_window(f) {
            return Err(err(
                "E_WINDOW_IN_WHERE",
                "the filter must not contain a window function",
            ));
        }
        let ds = datasets_of(&filter_refs);
        if ds.len() > 1 {
            return Err(err(
                "E_CROSS_DATASET_FILTER",
                format!(
                    "the filter reads {}; it may read one dataset",
                    ds.into_iter().collect::<Vec<_>>().join(" and ")
                ),
            ));
        }
        filter_dataset = ds.into_iter().next();
    }
    // 9. Output names.
    let out_names: Vec<String> = q
        .dimensions
        .iter()
        .chain(&q.metrics)
        .map(|e| {
            e.alias.clone().unwrap_or_else(|| {
                e.reference
                    .rsplit('.')
                    .next()
                    .unwrap_or_default()
                    .to_string()
            })
        })
        .collect();
    let mut seen = HashMap::new();
    for n in &out_names {
        if let Some(prev) = seen.insert(norm(n), n.clone()) {
            return Err(err(
                "E_NAME_COLLISION",
                format!("two entries are named {prev}; give one an alias"),
            ));
        }
    }
    // 10–12. Model-scoped metrics; build components.
    let mut components: Vec<Component> = Vec::new();
    let mut plans: Vec<MetricPlan> = Vec::new();
    for (e, r) in q.metrics.iter().zip(&mets) {
        match r {
            Resolved::DsMetric(ds, m) => {
                let home = norm(&ds.name);
                components.push(Component {
                    home: home.clone(),
                    expr: ds_metric_expr(ds, m)?,
                });
                plans.push(MetricPlan {
                    components: vec![components.len() - 1],
                    combine: None,
                    homes: [home].into(),
                });
            }
            Resolved::ModelMetric(m) => {
                let raw = expr::parse(m.expression.portable().unwrap_or_default())
                    .map_err(|x| err("E_INVALID_QUERY", x))?;
                if expr::has_unaggregated_reference(&raw) {
                    return Err(err(
                        "E_UNAGGREGATED_FINER_GRAIN_REFERENCE",
                        format!("metric {} has a field outside every aggregate", e.reference),
                    ));
                }
                if expr::has_window(&raw) {
                    return Err(err(
                        "E_DEFERRED_WINDOWED_METRIC",
                        format!(
                            "metric {} uses a window function (deferred by the specification)",
                            e.reference
                        ),
                    ));
                }
                let calls = expr::aggregate_calls(&raw);
                let mut ids = Vec::new();
                let mut homes = BTreeSet::new();
                for call in &calls {
                    let (args, filt) = aggregate_datasets(call);
                    if args.len() != 1 || filt.iter().any(|d| !args.contains(d)) {
                        return Err(err(
                            "E_AMBIGUOUS_MEASURE_GRAIN",
                            format!(
                                "metric {}: each aggregate must read exactly one dataset, and its FILTER the same one ({call})",
                                e.reference
                            ),
                        ));
                    }
                    let home = args.into_iter().next().unwrap();
                    homes.insert(home.clone());
                    components.push(Component {
                        home,
                        expr: qualified_expr(model, call.clone())?,
                    });
                    ids.push(components.len() - 1);
                }
                let mut combine = raw.clone();
                let base = ids.first().copied().unwrap_or(0);
                expr::replace_aggregates(&mut combine, &mut |i| {
                    Expr::Identifier(quoted(&format!("__c{}", base + i)))
                });
                expr::true_division(&mut combine);
                plans.push(MetricPlan {
                    components: ids,
                    combine: Some(combine),
                    homes,
                });
            }
            _ => unreachable!("checked above"),
        }
    }
    // 13–17. Paths.
    let st = steps(model);
    let dim_datasets: Vec<String> = dims
        .iter()
        .map(|r| match r {
            Resolved::Field(d, _) => norm(&d.name),
            _ => unreachable!(),
        })
        .collect();
    let reach = |from: &str, to: &str| paths(&st, from, to);
    let metric_reaches = |p: &MetricPlan, d: &str| p.homes.iter().all(|h| !reach(h, d).is_empty());
    let mut ambiguous: Option<String> = None;
    let mut branches: Vec<(String, Vec<usize>)> = Vec::new();
    if !plans.is_empty() {
        for (i, d) in dim_datasets.iter().enumerate() {
            if !plans.iter().any(|p| metric_reaches(p, d)) {
                return Err(err(
                    "E_NO_PATH",
                    format!(
                        "no metric reaches dimension {} (dataset {d}); query it with a metric of a dataset related to {d}, or use Layer 2",
                        q.dimensions[i].reference
                    ),
                ));
            }
        }
        for (i, d) in dim_datasets.iter().enumerate() {
            if let Some((j, _)) = plans
                .iter()
                .enumerate()
                .find(|(_, p)| !metric_reaches(p, d))
            {
                return Err(err(
                    "E_PARTIAL_DIMENSION_REACHABILITY",
                    format!(
                        "metric {} does not reach dimension {} (dataset {d}); query them separately",
                        q.metrics[j].reference, q.dimensions[i].reference
                    ),
                ));
            }
        }
        if let Some(fd) = &filter_dataset
            && let Some((j, _)) = plans
                .iter()
                .enumerate()
                .find(|(_, p)| !metric_reaches(p, fd))
        {
            return Err(err(
                "E_UNSUPPORTED_FILTER_PATH",
                format!(
                    "metric {} does not reach the filter's dataset {fd}",
                    q.metrics[j].reference
                ),
            ));
        }
        for (ci, c) in components.iter().enumerate() {
            match branches.iter_mut().find(|(h, _)| *h == c.home) {
                Some((_, v)) => v.push(ci),
                None => branches.push((c.home.clone(), vec![ci])),
            }
        }
    } else {
        let set: BTreeSet<&String> = dim_datasets.iter().collect();
        let anchors: Vec<&String> = set
            .iter()
            .copied()
            .filter(|a| set.iter().all(|d| !reach(a, d).is_empty()))
            .collect();
        if anchors.is_empty() {
            return Err(err(
                "E_NO_ANCHOR",
                "no dimension's dataset reaches all the others",
            ));
        }
        if let Some(fd) = &filter_dataset
            && anchors.len() == 1
            && reach(anchors[0], fd).is_empty()
        {
            return Err(err(
                "E_UNSUPPORTED_FILTER_PATH",
                format!(
                    "the anchor {} does not reach the filter's dataset {fd}",
                    anchors[0]
                ),
            ));
        }
        if anchors.len() > 1 {
            ambiguous = Some(format!(
                "several datasets qualify as the anchor: {}",
                anchors
                    .iter()
                    .map(|s| s.as_str())
                    .collect::<Vec<_>>()
                    .join(", ")
            ));
        }
        branches.push((anchors[0].clone(), vec![]));
    }
    // Join trees, checking for ambiguity (17).
    let mut targets: BTreeSet<String> = dim_datasets.iter().cloned().collect();
    if let Some(fd) = &filter_dataset {
        targets.insert(fd.clone());
    }
    let mut trees: Vec<Vec<Step>> = Vec::new();
    for (home, _) in &branches {
        let mut tree: Vec<Step> = Vec::new();
        for t in &targets {
            let ps = reach(home, t);
            if ps.len() > 1 && ambiguous.is_none() {
                let shown: Vec<String> = ps
                    .iter()
                    .map(|p| {
                        let mut s = home.clone();
                        for st in p {
                            s.push_str(" → ");
                            s.push_str(&st.to);
                        }
                        s
                    })
                    .collect();
                ambiguous = Some(format!(
                    "{} paths lead from {home} to {t}: {}",
                    ps.len(),
                    shown.join("; ")
                ));
            }
            if let Some(p) = ps.into_iter().next() {
                for s in p {
                    if !tree.iter().any(|x| x.to == s.to) {
                        tree.push(s);
                    }
                }
            }
        }
        trees.push(tree);
    }
    if let Some(m) = ambiguous {
        return Err(err(
            "E_AMBIGUOUS_PATH",
            format!("{m}; Layer 3 does not choose between paths"),
        ));
    }

    // Lowering.
    let mut notes = Vec::new();
    let dim_exprs: Vec<Expr> = dims
        .iter()
        .map(|r| match r {
            Resolved::Field(d, f) => field_expr(d, f),
            _ => unreachable!(),
        })
        .collect::<Result<_, _>>()?;
    let filter_sql = match filter {
        Some(f) => Some(qualified_expr(model, f)?.to_string()),
        None => None,
    };
    let mut ctes = Vec::new();
    let mut row_keys = Vec::new();
    for (bi, ((home, comps), tree)) in branches.iter().zip(&trees).enumerate() {
        let hds = model.dataset(home).expect("home dataset");
        let mut from = table_ref(hds, catalog);
        for s in tree {
            let to = model.dataset(&s.to).expect("dataset");
            let side = model.dataset(&s.from).expect("dataset");
            let on: Vec<String> = s
                .pairs
                .iter()
                .map(|(a, b)| Ok(format!("{} = {}", key_field(side, a)?, key_field(to, b)?)))
                .collect::<Result<_, OssieError>>()?;
            from.push_str(&format!(
                " LEFT JOIN {} ON {}",
                table_ref(to, catalog),
                on.join(" AND ")
            ));
        }
        let where_sql = filter_sql
            .as_ref()
            .map(|f| format!(" WHERE {f}"))
            .unwrap_or_default();
        let dedupe = !tree.is_empty() && !hds.primary_key.is_empty() && !comps.is_empty();
        if !tree.is_empty() && hds.primary_key.is_empty() && !comps.is_empty() {
            notes.push(format!("{home} declares no primary key: counts assume the declared cardinality of its relationships"));
        }
        let (source, dim_refs): (String, Vec<String>) = if dedupe {
            row_keys.push(RowKey::of(hds)?);
            let mut inner: Vec<String> = dim_exprs
                .iter()
                .enumerate()
                .map(|(i, d)| format!("{d} AS {}", quoted(&format!("__d{i}"))))
                .collect();
            for (i, k) in hds.primary_key.iter().enumerate() {
                inner.push(format!(
                    "{} AS {}",
                    key_field(hds, k)?,
                    quoted(&format!("__k{i}"))
                ));
            }
            let reads: BTreeSet<Vec<String>> = comps
                .iter()
                .flat_map(|ci| expr::references(&components[*ci].expr))
                .collect();
            // Under their own names: the metric expressions read them from the derived table.
            inner.extend(
                reads
                    .iter()
                    .filter_map(|r| r.last())
                    .map(|c| column(home, c).to_string()),
            );
            let alias = quoted(home);
            let sel = inner.join(", ");
            (
                format!("(SELECT DISTINCT {sel} FROM {from}{where_sql}) AS {alias}"),
                (0..dim_exprs.len())
                    .map(|i| column(home, &format!("__d{i}")).to_string())
                    .collect(),
            )
        } else {
            (
                format!("{from}{where_sql}"),
                dim_exprs.iter().map(|d| d.to_string()).collect(),
            )
        };
        let mut select: Vec<String> = dim_refs
            .iter()
            .enumerate()
            .map(|(i, d)| format!("{d} AS {}", quoted(&format!("__d{i}"))))
            .collect();
        for ci in comps {
            select.push(format!(
                "{} AS {}",
                components[*ci].expr,
                quoted(&format!("__c{ci}"))
            ));
        }
        select.push(format!("1 AS {}", quoted("__present")));
        let group = if dim_refs.is_empty() {
            String::new()
        } else {
            format!(" GROUP BY {}", dim_refs.join(", "))
        };
        ctes.push(format!(
            "{} AS (SELECT {} FROM {source}{group})",
            quoted(&format!("__b{bi}")),
            select.join(", ")
        ));
        if branches.len() > 1 {
            let empty: Vec<String> = comps
                .iter()
                .map(|ci| {
                    format!(
                        "{} AS {}",
                        components[*ci].expr,
                        quoted(&format!("__c{ci}"))
                    )
                })
                .collect();
            ctes.push(format!(
                "{} AS (SELECT {} FROM {} WHERE FALSE)",
                quoted(&format!("__e{bi}")),
                if empty.is_empty() {
                    "1 AS \"__none\"".to_string()
                } else {
                    empty.join(", ")
                },
                table_ref(hds, catalog)
            ));
        }
    }
    let ndims = dim_exprs.len();
    let comp_ref = |ci: usize| -> String {
        let bi = branches
            .iter()
            .position(|(_, c)| c.contains(&ci))
            .expect("component branch");
        let c = quoted(&format!("__c{ci}"));
        if branches.len() == 1 {
            format!("{}.{c}", quoted("__b0"))
        } else {
            format!(
                "CASE WHEN {b}.{p} IS NULL THEN {e}.{c} ELSE {b}.{c} END",
                b = quoted(&format!("__b{bi}")),
                e = quoted(&format!("__e{bi}")),
                p = quoted("__present")
            )
        }
    };
    let mut outs = Vec::new();
    let dim_src = if branches.len() == 1 {
        quoted("__b0").to_string()
    } else {
        quoted("__k").to_string()
    };
    for (i, name) in out_names.iter().take(ndims).enumerate() {
        outs.push(format!(
            "{dim_src}.{} AS {}",
            quoted(&format!("__d{i}")),
            quoted(name)
        ));
    }
    for (mi, p) in plans.iter().enumerate() {
        let sql = match &p.combine {
            None => comp_ref(p.components[0]),
            Some(c) => {
                let mut c = c.clone();
                let mut fail = None;
                let _ = expr::rewrite_references(&mut c, &mut |parts| {
                    let ci: usize = parts[0]
                        .trim_start_matches("__c")
                        .parse()
                        .map_err(|_| "component".to_string())?;
                    expr::parse(&comp_ref(ci))
                        .map(nested)
                        .inspect_err(|e| fail = Some(e.clone()))
                });
                if let Some(f) = fail {
                    return Err(err("E_INVALID_QUERY", f));
                }
                c.to_string()
            }
        };
        outs.push(format!("{sql} AS {}", quoted(&out_names[ndims + mi])));
    }
    let mut sql = format!("WITH {}", ctes.join(", "));
    if branches.len() == 1 {
        sql.push_str(&format!(
            " SELECT {} FROM {}",
            outs.join(", "),
            quoted("__b0")
        ));
    } else {
        let keys: Vec<String> = (0..branches.len())
            .map(|bi| {
                if ndims == 0 {
                    "SELECT 1 AS \"__one\"".to_string()
                } else {
                    let cols: Vec<String> = (0..ndims)
                        .map(|i| quoted(&format!("__d{i}")).to_string())
                        .collect();
                    format!(
                        "SELECT {} FROM {}",
                        cols.join(", "),
                        quoted(&format!("__b{bi}"))
                    )
                }
            })
            .collect();
        sql.push_str(&format!(
            ", {} AS ({})",
            quoted("__k"),
            keys.join(" UNION ")
        ));
        let mut from = quoted("__k").to_string();
        for bi in 0..branches.len() {
            let b = quoted(&format!("__b{bi}"));
            let on = if ndims == 0 {
                "TRUE".to_string()
            } else {
                (0..ndims)
                    .map(|i| {
                        let d = quoted(&format!("__d{i}"));
                        format!("{b}.{d} IS NOT DISTINCT FROM {}.{d}", quoted("__k"))
                    })
                    .collect::<Vec<_>>()
                    .join(" AND ")
            };
            from.push_str(&format!(
                " LEFT JOIN {b} ON {on} CROSS JOIN {}",
                quoted(&format!("__e{bi}"))
            ));
        }
        sql.push_str(&format!(" SELECT {} FROM {from}", outs.join(", ")));
    }
    Ok(Lowered {
        sql,
        columns: out_names,
        branches: branches.into_iter().map(|(h, _)| h).collect(),
        notes,
        row_keys,
    })
}

#[cfg(test)]
mod tests {
    use super::*;

    fn model() -> Model {
        Model::parse(include_str!("../../tests/support/shop.ossie.yaml"), "shop").unwrap()
    }

    fn q(v: Value) -> MetricQuery {
        MetricQuery::from_json(&v).unwrap()
    }

    fn code(v: Value) -> &'static str {
        match MetricQuery::from_json(&v) {
            Err(e) => e.code,
            Ok(q) => lower(&model(), &q, "iceberg")
                .err()
                .map(|e| e.code)
                .unwrap_or("OK"),
        }
    }

    #[test]
    fn error_codes_in_order() {
        use serde_json::json;
        assert_eq!(
            code(json!({"dimensions": ["customers.region"], "limit": 3})),
            "E_INVALID_QUERY"
        );
        assert_eq!(
            code(json!({"filter": "customers.region = 'X'"})),
            "E_EMPTY_AGGREGATION_QUERY"
        );
        assert_eq!(
            code(json!({"metrics": ["orders.nope"]})),
            "E_NAME_NOT_FOUND"
        );
        assert!(
            did_you_mean(&model(), "total_revenue").contains("orders.total_revenue"),
            "{}",
            did_you_mean(&model(), "total_revenue")
        );
        assert_eq!(
            code(json!({"dimensions": ["orders.total_revenue"]})),
            "E_METRIC_IN_DIMENSIONS"
        );
        assert_eq!(
            code(json!({"metrics": ["customers.region"]})),
            "E_FIELD_IN_METRICS"
        );
        assert_eq!(
            code(json!({"metrics": ["orders.total_revenue"], "filter": "SUM(orders.amount) > 1"})),
            "E_AGGREGATE_IN_WHERE"
        );
        assert_eq!(
            code(
                json!({"metrics": ["orders.total_revenue"], "filter": "ROW_NUMBER() OVER () = 1"})
            ),
            "E_WINDOW_IN_WHERE"
        );
        assert_eq!(
            code(
                json!({"metrics": ["orders.total_revenue"], "filter": "orders.status = 'x' AND customers.region = 'y'"})
            ),
            "E_CROSS_DATASET_FILTER"
        );
        assert_eq!(
            code(json!({"metrics": ["orders.total_amount", "returns.total_amount"]})),
            "E_NAME_COLLISION"
        );
        assert_eq!(
            code(json!({"metrics": ["unaggregated"]})),
            "E_UNAGGREGATED_FINER_GRAIN_REFERENCE"
        );
        assert_eq!(
            code(json!({"metrics": ["windowed"]})),
            "E_DEFERRED_WINDOWED_METRIC"
        );
        assert_eq!(
            code(json!({"metrics": ["cross_grain"]})),
            "E_AMBIGUOUS_MEASURE_GRAIN"
        );
        assert_eq!(
            code(json!({"dimensions": ["visits.channel"], "metrics": ["returns.total_returns"]})),
            "E_NO_PATH"
        );
        assert_eq!(
            code(
                json!({"dimensions": ["orders.status"], "metrics": ["orders.total_revenue", "returns.total_returns"]})
            ),
            "E_PARTIAL_DIMENSION_REACHABILITY"
        );
        assert_eq!(
            code(json!({"dimensions": ["visits.channel", "returns.reason"]})),
            "E_NO_ANCHOR"
        );
        assert_eq!(
            code(json!({"metrics": ["returns.total_returns"], "filter": "orders.status = 'open'"})),
            "E_UNSUPPORTED_FILTER_PATH"
        );
        assert_eq!(
            code(json!({"dimensions": ["dates.day"], "metrics": ["sales.total"]})),
            "E_AMBIGUOUS_PATH"
        );
        // Several violations: the first in table order wins.
        assert_eq!(
            code(json!({"dimensions": ["orders.total_revenue"], "metrics": ["orders.nope"]})),
            "E_NAME_NOT_FOUND"
        );
        assert_eq!(
            code(
                json!({"dimensions": ["dates.day"], "metrics": ["sales.total"], "filter": "SUM(sales.amount) > 0"})
            ),
            "E_AGGREGATE_IN_WHERE"
        );
    }

    #[test]
    fn injection_attempts_are_rejected_or_quoted() {
        use serde_json::json;
        for f in [
            "1=1; DROP TABLE x",
            "customers.region = 'x') UNION SELECT * FROM secrets --",
            "customers.region IN (SELECT 1)",
            "secrets.password = 'x'",
        ] {
            let c = code(json!({"metrics": ["orders.total_revenue"], "filter": f}));
            assert!(
                c == "E_INVALID_QUERY" || c == "E_NAME_NOT_FOUND",
                "{f}: {c}"
            );
        }
        let l = lower(&model(), &q(json!({"metrics": [{"metric": "orders.total_revenue", "alias": "a\"; DROP TABLE x; --"}]})), "iceberg").unwrap();
        assert!(
            l.sql.contains("AS \"a\"\"; DROP TABLE x; --\""),
            "{}",
            l.sql
        );
    }
}
