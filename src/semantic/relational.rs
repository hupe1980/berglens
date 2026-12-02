//! Ossie Layer 2: measures in SQL. A model's datasets are relations `<model>.<dataset>`, their
//! metrics are measure columns, and `AGG(m)` evaluates a measure over its own source rows — a join
//! never inflates it (G2), filters and grouping slice it (G1).
//!
//! A statement with `AGG()` is expanded by the specification's reference strategy (§9) into one SQL
//! statement, which then runs through [`crate::session::Lens::query`] like any other — identity,
//! restrictions, budgets and provenance unchanged:
//!
//! - each model relation becomes a CTE of its fields over its source table;
//! - `__joined`: the FROM with its joins and WHERE, the grouping expressions (`__g{i}`), each
//!   measure relation's row identity (`__k_*`: its primary key, else all its fields) and the fields
//!   its measures read;
//! - `__spine`: the distinct groups;
//! - per measure, `__m{k}`: the measure over one row per source-row identity per group, and
//!   `__e{k}`: its empty-input value;
//! - the final SELECT: the spine, each measure joined on the group with `IS NOT DISTINCT FROM`.
//!
//! Supported: one SELECT over model relations (and plain tables) with any joins, WHERE, GROUP BY
//! expressions, HAVING, ORDER BY and LIMIT, `AGG()` of dataset-scoped metrics in the select list,
//! HAVING and ORDER BY. Anything else with `AGG()` is refused, never answered with plain-SQL
//! semantics.

use std::collections::BTreeMap;
use std::ops::ControlFlow;

use sqlparser::ast::{
    Distinct, Expr, FunctionArg, FunctionArgExpr, FunctionArguments, GroupByExpr, ObjectNamePart,
    OrderByKind, Query, SelectItem, SetExpr, Statement, TableFactor, visit_expressions,
    visit_expressions_mut,
};
use sqlparser::dialect::GenericDialect;
use sqlparser::parser::Parser;

use super::expr::{self, quoted};
use super::model::{Dataset, Models, norm};
use crate::error::{Error, Result};

/// A statement with measures, expanded.
#[derive(Debug, Clone)]
pub struct Expanded {
    /// The SQL that runs.
    pub sql: String,
}

fn refuse(code: &'static str, message: impl Into<String>) -> Error {
    Error::Metric {
        code,
        message: message.into(),
    }
}

fn unsupported(what: &str) -> Error {
    refuse(
        "E_UNSUPPORTED",
        format!(
            "not supported with AGG() yet: {what}. Use one SELECT over model relations with joins, WHERE, GROUP BY (or GROUP BY ALL), HAVING, ORDER BY and LIMIT"
        ),
    )
}

/// The measure an `AGG(...)` call names, as written.
fn agg_arg(e: &Expr) -> Option<Option<&Expr>> {
    let Expr::Function(f) = e else { return None };
    let name = f.name.to_string();
    if !name.eq_ignore_ascii_case("agg") {
        return None;
    }
    let FunctionArguments::List(list) = &f.args else {
        return Some(None);
    };
    match list.args.as_slice() {
        [FunctionArg::Unnamed(FunctionArgExpr::Expr(a))] => Some(Some(a)),
        _ => Some(None),
    }
}

fn has_agg(e: &impl sqlparser::ast::Visit) -> bool {
    visit_expressions(e, |x| {
        if agg_arg(x).is_some() {
            ControlFlow::Break(())
        } else {
            ControlFlow::Continue(())
        }
    })
    .is_break()
}

/// A model relation in the FROM.
struct Rel<'m> {
    ds: &'m Dataset,
    /// The name references use (`alias`, else the dataset name), as SQL.
    alias: String,
    /// Normalised, for matching references.
    key: String,
}

/// `name AS alias` as a table factor (built by parsing, so the AST is whatever this sqlparser makes).
fn factor(name: &str, alias: &str) -> Result<TableFactor> {
    let sql = format!("SELECT 1 FROM {name} AS {alias}");
    let s = Parser::parse_sql(&GenericDialect {}, &sql).map_err(|e| Error::Sql(e.to_string()))?;
    let Some(Statement::Query(q)) = s.into_iter().next() else {
        return Err(Error::Sql("internal: table factor".into()));
    };
    let SetExpr::Select(sel) = *q.body else {
        return Err(Error::Sql("internal: table factor".into()));
    };
    sel.from
        .into_iter()
        .next()
        .map(|t| t.relation)
        .ok_or_else(|| Error::Sql("internal: table factor".into()))
}

fn ident_parts(e: &Expr) -> Option<Vec<String>> {
    match e {
        Expr::Identifier(i) => Some(vec![expr::norm_ident(i)]),
        Expr::CompoundIdentifier(p) => Some(p.iter().map(expr::norm_ident).collect()),
        _ => None,
    }
}

/// Expand `sql` if it evaluates measures; `None` when it has no `AGG()` (it runs as written).
pub fn expand(models: &Models, sql: &str, catalog: &str) -> Result<Option<Expanded>> {
    let Ok(mut statements) = Parser::parse_sql(&GenericDialect {}, sql) else {
        return Ok(None); // DataFusion reports the syntax error in its own words
    };
    if !statements.iter().any(has_agg) {
        return Ok(None);
    }
    if statements.len() != 1 {
        return Err(unsupported("more than one statement"));
    }
    let Statement::Query(mut query) = statements.remove(0) else {
        return Err(unsupported("a statement other than SELECT"));
    };
    if query.with.is_some() {
        return Err(unsupported("a WITH clause"));
    }
    let Query {
        body,
        order_by,
        limit_clause,
        ..
    } = &mut *query;
    let SetExpr::Select(select) = &mut **body else {
        return Err(unsupported("a set operation or a nested query"));
    };
    if matches!(select.distinct, Some(Distinct::Distinct | Distinct::On(_))) {
        return Err(unsupported("DISTINCT"));
    }
    if select.selection.as_ref().is_some_and(has_agg) {
        return Err(refuse(
            "E_AGG_IN_WHERE",
            "AGG() is an aggregate: it may appear in the select list, HAVING and ORDER BY, not in WHERE",
        ));
    }

    // Model relations in the FROM, replaced by CTEs of their fields.
    let mut rels: Vec<Rel> = Vec::new();
    let mut ctes: Vec<String> = Vec::new();
    let mut tables = Vec::new();
    for twj in &select.from {
        tables.push(&twj.relation);
        tables.extend(twj.joins.iter().map(|j| &j.relation));
    }
    let mut replace: Vec<(usize, TableFactor)> = Vec::new();
    for (i, t) in tables.iter().enumerate() {
        match t {
            TableFactor::Table {
                name, alias, args, ..
            } if args.is_none() => {
                let parts: Vec<String> = name
                    .0
                    .iter()
                    .map(|p| match p {
                        ObjectNamePart::Identifier(id) => expr::norm_ident(id),
                        other => other.to_string(),
                    })
                    .collect();
                let [m, d] = parts.as_slice() else { continue };
                let Some(model) = models.all().iter().find(|x| norm(&x.name) == *m) else {
                    continue;
                };
                let Some(ds) = model.dataset(d) else { continue };
                let alias_sql = match alias {
                    Some(a) => a.name.to_string(),
                    None => quoted(&norm(&ds.name)).to_string(),
                };
                let key = match alias {
                    Some(a) => expr::norm_ident(&a.name),
                    None => norm(&ds.name),
                };
                if rels.iter().any(|r| r.key == key) {
                    return Err(unsupported(
                        "the same relation name twice (give each an alias)",
                    ));
                }
                let cte = format!("__ds{}", rels.len());
                let fields: Vec<String> = ds
                    .fields
                    .iter()
                    .map(|f| {
                        super::lower::field_sql(ds, f)
                            .map(|e| format!("{e} AS {}", quoted(&norm(&f.name))))
                            .map_err(Error::from)
                    })
                    .collect::<Result<_>>()?;
                if fields.is_empty() {
                    return Err(refuse(
                        "E_INVALID_QUERY",
                        format!("dataset {}.{} has no fields", model.name, ds.name),
                    ));
                }
                ctes.push(format!(
                    "{} AS (SELECT {} FROM {})",
                    quoted(&cte),
                    fields.join(", "),
                    super::lower::source_sql(ds, catalog)
                ));
                replace.push((i, factor(&quoted(&cte).to_string(), &alias_sql)?));
                rels.push(Rel {
                    ds,
                    alias: alias_sql,
                    key,
                });
            }
            TableFactor::Table { .. } => {}
            _ => {
                if has_agg(*t) {
                    return Err(unsupported("AGG() inside a derived table"));
                }
                return Err(unsupported("a derived table or table function in the FROM"));
            }
        }
    }
    if rels.is_empty() {
        return Err(refuse(
            "E_NAME_NOT_FOUND",
            "AGG() evaluates measures of model relations: name one in the FROM as <model>.<dataset>",
        ));
    }
    // Put the CTE factors in place.
    {
        let mut slots: Vec<&mut TableFactor> = Vec::new();
        for twj in &mut select.from {
            slots.push(&mut twj.relation);
            for j in &mut twj.joins {
                slots.push(&mut j.relation);
            }
        }
        for (i, f) in replace {
            *slots[i] = f;
        }
    }

    // Grouping expressions (ordinals refer to select items).
    let groups: Vec<Expr> = match &select.group_by {
        // GROUP BY ALL groups by every select item that is not a measure (spec §7.4).
        GroupByExpr::All(mods) => {
            if !mods.is_empty() {
                return Err(unsupported("GROUP BY ALL with modifiers"));
            }
            select
                .projection
                .iter()
                .filter_map(|i| match i {
                    SelectItem::UnnamedExpr(e) | SelectItem::ExprWithAlias { expr: e, .. } => {
                        (!has_agg(e)).then(|| e.clone())
                    }
                    _ => None,
                })
                .collect()
        }
        GroupByExpr::Expressions(exprs, mods) => {
            if !mods.is_empty() {
                return Err(unsupported("GROUP BY modifiers (ROLLUP, CUBE)"));
            }
            exprs
                .iter()
                .map(|g| match g {
                    Expr::Value(v) => {
                        let n: usize = v
                            .to_string()
                            .parse()
                            .map_err(|_| unsupported("a constant in GROUP BY"))?;
                        match select.projection.get(n.wrapping_sub(1)) {
                            Some(
                                SelectItem::UnnamedExpr(e)
                                | SelectItem::ExprWithAlias { expr: e, .. },
                            ) => Ok(e.clone()),
                            _ => Err(refuse(
                                "E_INVALID_QUERY",
                                format!("GROUP BY {n}: no such select item"),
                            )),
                        }
                    }
                    e => Ok(e.clone()),
                })
                .collect::<Result<_>>()?
        }
    };
    if groups
        .iter()
        .any(|g| matches!(g, Expr::Rollup(_) | Expr::Cube(_) | Expr::GroupingSets(_)))
    {
        return Err(unsupported("ROLLUP, CUBE and GROUPING SETS"));
    }
    if groups.iter().any(has_agg) {
        return Err(refuse(
            "E_AGG_IN_GROUP_BY",
            "GROUP BY ranges over fields, not measures",
        ));
    }

    // Measures: every AGG(...) in the select list, HAVING and ORDER BY.
    let mut measures: Vec<(usize, String)> = Vec::new(); // (relation, metric)
    let mut find = |e: &Expr| -> Result<()> {
        let mut failure = None;
        let _ = visit_expressions(e, |x| {
            if let Some(arg) = agg_arg(x) {
                let r = (|| {
                    let parts = arg.and_then(ident_parts).ok_or_else(|| {
                        refuse(
                            "E_INVALID_QUERY",
                            "AGG() takes one measure: AGG(alias.metric)",
                        )
                    })?;
                    let (ri, metric) = match parts.as_slice() {
                        [m] if rels.len() == 1 => (0, m.clone()),
                        [m] => {
                            let owners: Vec<usize> = (0..rels.len())
                                .filter(|i| rels[*i].ds.metric(m).is_some())
                                .collect();
                            match owners.as_slice() {
                                [one] => (*one, m.clone()),
                                _ => {
                                    return Err(refuse(
                                        "E_AMBIGUOUS",
                                        format!("AGG({m}): write AGG(alias.{m})"),
                                    ));
                                }
                            }
                        }
                        [a, m] => match rels.iter().position(|r| r.key == *a) {
                            Some(i) => (i, m.clone()),
                            None => {
                                return Err(refuse(
                                    "E_NAME_NOT_FOUND",
                                    format!(
                                        "AGG({a}.{m}): {a} is not a model relation in the FROM"
                                    ),
                                ));
                            }
                        },
                        _ => return Err(refuse("E_INVALID_QUERY", "AGG() takes alias.metric")),
                    };
                    let ds = rels[ri].ds;
                    if ds.metric(&metric).is_none() {
                        let known: Vec<&str> = ds.metrics.iter().map(|m| m.name.as_str()).collect();
                        return Err(refuse(
                            "E_NAME_NOT_FOUND",
                            format!(
                                "{} has no measure {metric}; its measures: {}",
                                ds.name,
                                known.join(", ")
                            ),
                        ));
                    }
                    if !measures.contains(&(ri, metric.clone())) {
                        measures.push((ri, metric));
                    }
                    Ok(())
                })();
                if let Err(e) = r {
                    failure = Some(e);
                    return ControlFlow::Break(());
                }
            }
            ControlFlow::Continue(())
        });
        failure.map_or(Ok(()), Err)
    };
    for item in &select.projection {
        match item {
            SelectItem::UnnamedExpr(e) | SelectItem::ExprWithAlias { expr: e, .. } => find(e)?,
            _ => return Err(unsupported("* in the select list")),
        }
    }
    if let Some(h) = &select.having {
        find(h)?;
    }
    if let Some(ob) = order_by.as_ref()
        && let OrderByKind::Expressions(v) = &ob.kind
    {
        for o in v {
            find(&o.expr)?;
        }
    }

    // __joined: groups, identities and the fields measures read.
    let mut joined: Vec<String> = groups
        .iter()
        .enumerate()
        .map(|(i, g)| format!("{g} AS {}", quoted(&format!("__g{i}"))))
        .collect();
    let mut identity: BTreeMap<usize, Vec<String>> = BTreeMap::new(); // relation → key columns
    let mut fields_read: BTreeMap<usize, Vec<String>> = BTreeMap::new(); // relation → fields
    let mut metric_sql: Vec<String> = Vec::new();
    for (ri, metric) in &measures {
        let r = &rels[*ri];
        let keys: Vec<String> = if r.ds.primary_key.is_empty() {
            r.ds.fields.iter().map(|f| norm(&f.name)).collect()
        } else {
            r.ds.primary_key.iter().map(|k| norm(k)).collect()
        };
        identity.entry(*ri).or_insert(keys);
        let m = r.ds.metric(metric).expect("checked");
        let mut e = expr::parse(m.expression.portable().unwrap_or_default()).map_err(|x| {
            refuse(
                "E_INVALID_QUERY",
                format!("metric {}.{}: {x}", r.ds.name, m.name),
            )
        })?;
        let mut read = Vec::new();
        expr::rewrite_references(&mut e, &mut |p| {
            let name = p.last().cloned().unwrap_or_default();
            if p.len() > 1 && norm(&p[0]) != norm(&r.ds.name) {
                return Err(format!("metric {}.{} reads another dataset: model-scoped metrics are not supported with AGG() yet", r.ds.name, m.name));
            }
            if r.ds.field(&name).is_none() {
                return Err(format!("metric {}.{} reads {name}, which is not a field", r.ds.name, m.name));
            }
            read.push(norm(&name));
            Ok(expr::column("__x", &norm(&name)))
        })
        .map_err(|x| refuse("E_UNSUPPORTED", x))?;
        let f = fields_read.entry(*ri).or_default();
        for x in read {
            if !f.contains(&x) {
                f.push(x);
            }
        }
        metric_sql.push(e.to_string());
    }
    for (ri, keys) in &identity {
        for k in keys {
            joined.push(format!(
                "{}.{} AS {}",
                rels[*ri].alias,
                quoted(k),
                quoted(&format!("__k{ri}_{k}"))
            ));
        }
        for f in fields_read.get(ri).into_iter().flatten() {
            joined.push(format!(
                "{}.{} AS {}",
                rels[*ri].alias,
                quoted(f),
                quoted(&format!("__f{ri}_{f}"))
            ));
        }
    }
    let from: Vec<String> = select.from.iter().map(|t| t.to_string()).collect();
    let mut with = ctes;
    with.push(format!(
        "\"__joined\" AS (SELECT {} FROM {}{})",
        if joined.is_empty() {
            "1 AS \"__one\"".to_string()
        } else {
            joined.join(", ")
        },
        from.join(", "),
        select
            .selection
            .as_ref()
            .map(|w| format!(" WHERE {w}"))
            .unwrap_or_default()
    ));
    let gcols: Vec<String> = (0..groups.len())
        .map(|i| quoted(&format!("__g{i}")).to_string())
        .collect();
    with.push(if groups.is_empty() {
        "\"__spine\" AS (SELECT 1 AS \"__one\")".into()
    } else {
        format!(
            "\"__spine\" AS (SELECT DISTINCT {} FROM \"__joined\")",
            gcols.join(", ")
        )
    });
    for (k, (ri, _)) in measures.iter().enumerate() {
        let keys = &identity[ri];
        let key_cols: Vec<String> = keys
            .iter()
            .map(|c| format!("\"__joined\".{}", quoted(&format!("__k{ri}_{c}"))))
            .collect();
        let reads: Vec<String> = fields_read
            .get(ri)
            .into_iter()
            .flatten()
            .map(|f| {
                format!(
                    "FIRST_VALUE(\"__joined\".{}) AS {}",
                    quoted(&format!("__f{ri}_{f}")),
                    quoted(f)
                )
            })
            .collect();
        let mut inner_cols: Vec<String> =
            gcols.iter().map(|g| format!("\"__joined\".{g}")).collect();
        inner_cols.extend(reads);
        if inner_cols.is_empty() {
            inner_cols.push("1 AS \"__one\"".into());
        }
        let mut by: Vec<String> = gcols.iter().map(|g| format!("\"__joined\".{g}")).collect();
        by.extend(key_cols.iter().cloned());
        // One row per source-row identity per group; rows from no source row (NULL-padded) drop out.
        let dedup = format!(
            "SELECT {} FROM \"__joined\" WHERE {} IS NOT NULL GROUP BY {}",
            inner_cols.join(", "),
            key_cols[0],
            by.join(", ")
        );
        let value = &metric_sql[k];
        if groups.is_empty() {
            with.push(format!(
                "{} AS (SELECT {value} AS \"v\" FROM ({dedup}) AS \"__x\")",
                quoted(&format!("__m{k}"))
            ));
        } else {
            with.push(format!(
                "{} AS (SELECT {}, {value} AS \"v\" FROM ({dedup}) AS \"__x\" GROUP BY {})",
                quoted(&format!("__m{k}")),
                gcols
                    .iter()
                    .map(|g| format!("\"__x\".{g}"))
                    .collect::<Vec<_>>()
                    .join(", "),
                gcols
                    .iter()
                    .map(|g| format!("\"__x\".{g}"))
                    .collect::<Vec<_>>()
                    .join(", ")
            ));
            with.push(format!(
                "{} AS (SELECT {value} AS \"v\" FROM ({dedup}) AS \"__x\" WHERE FALSE)",
                quoted(&format!("__e{k}"))
            ));
        }
    }

    // Rewrite an expression of the final SELECT onto the spine and the measure values.
    let group_text: Vec<String> = groups.iter().map(canonical).collect();
    let rewrite = |e: &mut Expr| -> Result<()> {
        // A whole grouping expression.
        if let Some(i) = group_text.iter().position(|g| *g == canonical(e)) {
            *e = expr::column("__s", &format!("__g{i}"));
            return Ok(());
        }
        // AGG calls first (the visitor reaches an AGG's argument before the call itself).
        let mut failure = None;
        let _ = visit_expressions_mut(e, |x| {
            if let Some(arg) = agg_arg(x) {
                let parts = arg.and_then(ident_parts).unwrap_or_default();
                let k = measures
                    .iter()
                    .position(|(ri, m)| {
                        let r = &rels[*ri];
                        match parts.as_slice() {
                            [one] => one == m,
                            [a, one] => *a == r.key && one == m,
                            _ => false,
                        }
                    })
                    .expect("collected above");
                let v = if groups.is_empty() {
                    format!("\"__m{k}\".\"v\"")
                } else {
                    format!("COALESCE(\"__m{k}\".\"v\", \"__e{k}\".\"v\")")
                };
                *x = expr::parse(&v).expect("valid");
            }
            ControlFlow::<()>::Continue(())
        });
        // Then every remaining column: a grouping column, or an error.
        let _ = visit_expressions_mut(e, |x| {
            if let Some(p) = ident_parts(x) {
                if p.first().is_some_and(|s| s.starts_with("__")) {
                    return ControlFlow::Continue(());
                }
                if let Some(i) = group_text.iter().position(|g| *g == p.join(".")) {
                    *x = expr::column("__s", &format!("__g{i}"));
                    return ControlFlow::Continue(());
                }
                // A bare column matching exactly one grouping column by its last part.
                if p.len() == 1 {
                    let hits: Vec<usize> = group_text
                        .iter()
                        .enumerate()
                        .filter(|(_, g)| g.rsplit('.').next() == Some(p[0].as_str()))
                        .map(|(i, _)| i)
                        .collect();
                    if let [i] = hits.as_slice() {
                        *x = expr::column("__s", &format!("__g{i}"));
                        return ControlFlow::Continue(());
                    }
                }
                let is_measure = rels.iter().any(|r| {
                    let m = p.last().map(String::as_str).unwrap_or("");
                    r.ds.metric(m).is_some()
                        && (p.len() == 1 || p.first().map(String::as_str) == Some(r.key.as_str()))
                });
                failure = Some(if is_measure {
                    refuse(
                        "E_MEASURE_NOT_AGGREGATED",
                        format!(
                            "{} is a measure: evaluate it with AGG({})",
                            p.join("."),
                            p.join(".")
                        ),
                    )
                } else {
                    refuse(
                        "E_NOT_GROUPED",
                        format!("{} is neither grouped nor inside AGG()", p.join(".")),
                    )
                });
                return ControlFlow::Break(());
            }
            ControlFlow::Continue(())
        });
        failure.map_or(Ok(()), Err)
    };

    let mut items: Vec<String> = Vec::new();
    for item in &select.projection {
        let (mut e, alias) = match item {
            SelectItem::UnnamedExpr(e) => (e.clone(), default_alias(e)),
            SelectItem::ExprWithAlias { expr, alias } => (expr.clone(), alias.to_string()),
            _ => unreachable!("checked"),
        };
        rewrite(&mut e)?;
        items.push(format!("{e} AS {alias}"));
    }
    let having = match &select.having {
        Some(h) => {
            let mut h = h.clone();
            rewrite(&mut h)?;
            format!(" WHERE {h}")
        }
        None => String::new(),
    };
    let output: Vec<String> = select
        .projection
        .iter()
        .filter_map(|i| match i {
            SelectItem::ExprWithAlias { alias, .. } => Some(expr::norm_ident(alias)),
            SelectItem::UnnamedExpr(e) => ident_parts(e).and_then(|p| p.last().cloned()),
            _ => None,
        })
        .collect();
    let order = match order_by {
        Some(ob) => {
            if let OrderByKind::Expressions(v) = &mut ob.kind {
                for o in v.iter_mut() {
                    let names_output = matches!(&o.expr, Expr::Identifier(i) if output.contains(&expr::norm_ident(i)))
                        || matches!(&o.expr, Expr::Value(_));
                    if !names_output {
                        rewrite(&mut o.expr)?;
                    }
                }
            }
            format!(" {ob}")
        }
        None => String::new(),
    };
    let limit = limit_clause
        .as_ref()
        .map(|l| format!("{l}"))
        .unwrap_or_default();
    let mut from = "\"__spine\" AS \"__s\"".to_string();
    for k in 0..measures.len() {
        if groups.is_empty() {
            from.push_str(&format!(" CROSS JOIN \"__m{k}\""));
        } else {
            let on: Vec<String> = gcols
                .iter()
                .map(|g| format!("\"__s\".{g} IS NOT DISTINCT FROM \"__m{k}\".{g}"))
                .collect();
            from.push_str(&format!(
                " LEFT JOIN \"__m{k}\" ON {} CROSS JOIN \"__e{k}\"",
                on.join(" AND ")
            ));
        }
    }
    let sql = format!(
        "WITH {} SELECT {} FROM {from}{having}{order}{limit}",
        with.join(", "),
        items.join(", ")
    );
    Ok(Some(Expanded { sql }))
}

/// An expression's text for matching: identifiers normalised.
fn canonical(e: &Expr) -> String {
    match ident_parts(e) {
        Some(p) => p.join("."),
        None => e.to_string().to_lowercase(),
    }
}

/// The output name of an unaliased item: the measure's or column's name, else its text.
fn default_alias(e: &Expr) -> String {
    if let Some(Some(arg)) = agg_arg(e)
        && let Some(p) = ident_parts(arg)
    {
        return quoted(p.last().map(String::as_str).unwrap_or("agg")).to_string();
    }
    if let Some(p) = ident_parts(e) {
        return quoted(p.last().map(String::as_str).unwrap_or("col")).to_string();
    }
    quoted(&e.to_string()).to_string()
}
