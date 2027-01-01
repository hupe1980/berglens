//! Ossie Layer 2: measures in SQL. A model's datasets are relations `<model>.<dataset>`, their
//! metrics are measure columns, and `AGG(m)` evaluates a measure over its own source rows — a join
//! never inflates it (G2), filters and grouping slice it (G1).
//!
//! A statement with `AGG()` is expanded by the specification's reference strategy (§9) into one SQL
//! statement, which then runs through [`crate::session::Lens::query`] like any other — identity,
//! restrictions, budgets and provenance unchanged:
//!
//! - each model relation becomes a CTE of its fields over its source table;
//! - `__<n>joined` (`<n>` numbers the expansions, nested ones included): the FROM with its joins
//!   and WHERE, the grouping expressions (`__g{i}`), each measure relation's row identity (its
//!   primary key) and the fields its measures read;
//! - `__<n>spine`: the distinct groups;
//! - per measure, `__<n>m{k}`: the measure over one row per source-row identity per group (every
//!   row, when the FROM is one relation and nothing repeats them), and `__<n>e{k}`: its empty-input
//!   value;
//! - the final SELECT: the spine, each measure joined on the group with `IS NOT DISTINCT FROM`.
//!
//! Supported: SELECTs over model relations (and plain tables) with any joins, WHERE, GROUP BY
//! expressions, HAVING, ORDER BY and LIMIT, `AGG()` of dataset-scoped metrics in the select list,
//! HAVING and ORDER BY; CTEs that project, rename and filter one relation (views); derived tables
//! and subqueries, correlated ones by equality keys; set operations; ROLLUP, CUBE and GROUPING
//! SETS. Anything else with `AGG()` is refused, never answered with plain-SQL semantics.
//!
//! `/` in a model's expressions and between measures is true division, as Ossie defines it; the
//! rest of the statement keeps the engine's.

use std::collections::BTreeMap;
use std::ops::ControlFlow;

use sqlparser::ast::{
    BinaryOperator, Distinct, Expr, FunctionArg, FunctionArgExpr, FunctionArguments, GroupByExpr,
    ObjectNamePart, OrderBy, OrderByKind, Query, SelectItem, SetExpr, Statement, TableFactor,
    WildcardAdditionalOptions, visit_expressions, visit_expressions_mut,
};
use sqlparser::dialect::GenericDialect;
use sqlparser::parser::Parser;

use super::expr::{self, quoted};
use super::lower::{RowKey, field_expr, table_ref};
use super::model::{Dataset, Models, norm};
use crate::error::{Error, Result};

/// A statement with measures, expanded.
#[derive(Debug, Clone)]
pub struct Expanded {
    /// The SQL that runs.
    pub sql: String,
    /// The keys it counts rows by. [`crate::session::Lens::sql`] checks them against the caller's
    /// column masks; running `sql` without that check can undercount.
    pub row_keys: Vec<RowKey>,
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
        format!("not supported with AGG(): {what} (see the supported shapes in the metrics guide)"),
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
    // The call is replaced as a whole, so anything besides the measure would be lost.
    let plain = f.filter.is_none()
        && f.over.is_none()
        && f.within_group.is_empty()
        && f.null_treatment.is_none()
        && f.parameters == FunctionArguments::None
        && list.duplicate_treatment.is_none()
        && list.clauses.is_empty();
    if !plain {
        return Some(None);
    }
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
    if let Some(what) = lost_clause(&query) {
        return Err(unsupported(&format!("{what} in any part of the statement")));
    }
    NEXT.with(|n| n.set(0)); // deterministic names for the same statement
    KEYS.with(|k| k.borrow_mut().clear());
    let views;
    let models = if query.with.is_some() {
        views = with_views(models, &mut query)?;
        &views
    } else {
        models
    };
    Ok(Some(Expanded {
        sql: expand_query(models, *query, catalog)?,
        row_keys: KEYS.with(|k| k.take()),
    }))
}

/// A clause of any query in the statement that the expansion would drop.
fn lost_clause(q: &Query) -> Option<&'static str> {
    struct Find;
    impl sqlparser::ast::Visitor for Find {
        type Break = &'static str;
        fn pre_visit_query(&mut self, q: &Query) -> ControlFlow<&'static str> {
            let lost = [
                (!q.pipe_operators.is_empty(), "a pipe operator (|>)"),
                (!q.locks.is_empty(), "FOR UPDATE or FOR SHARE"),
                (
                    q.for_clause.is_some() || q.settings.is_some() || q.format_clause.is_some(),
                    "FOR, SETTINGS or FORMAT",
                ),
            ];
            match lost.into_iter().find(|(there, _)| *there) {
                Some((_, what)) => ControlFlow::Break(what),
                None => ControlFlow::Continue(()),
            }
        }
    }
    match sqlparser::ast::Visit::visit(q, &mut Find) {
        ControlFlow::Break(what) => Some(what),
        ControlFlow::Continue(()) => None,
    }
}

/// The name a relation goes by in the statement, given its own; refused with any clause that
/// replacing the relation would drop.
fn plain_alias(t: &TableFactor, own: &str) -> Result<sqlparser::ast::Ident> {
    match t {
        TableFactor::Table {
            name: _,
            alias,
            args: None,
            with_hints,
            version: None,
            with_ordinality: false,
            partitions,
            json_path: None,
            sample: None,
            index_hints,
        } if with_hints.is_empty()
            && partitions.is_empty()
            && index_hints.is_empty()
            && alias.as_ref().is_none_or(|a| a.columns.is_empty()) =>
        {
            Ok(alias
                .as_ref()
                .map_or_else(|| quoted(&norm(own)), |a| a.name.clone()))
        }
        _ => Err(unsupported(
            "a model relation with a column list, TABLESAMPLE, a version or hints",
        )),
    }
}

/// The synthetic model holding views (CTEs) of datasets.
const VIEWS: &str = "__views";

/// Turn the WITH clause into views: each CTE that projects, renames and filters one model relation
/// (or an earlier view) is that dataset seen through it — same source, row identity and measures,
/// its WHERE restricting the source rows (relational_semantics.md §7.7: measures propagate through
/// CTEs with row identity intact). References to a CTE become references to its view.
fn with_views(models: &Models, query: &mut Query) -> Result<Models> {
    let with = query.with.take().expect("checked");
    if with.recursive {
        return Err(unsupported("WITH RECURSIVE"));
    }
    let mut views: Vec<Dataset> = Vec::new();
    for cte in &with.cte_tables {
        let name = expr::norm_ident(&cte.alias.name);
        let taken = |alias: &str, by: &str| {
            refuse(
                "E_NAME_COLLISION",
                format!("the CTE {name}: {alias} is already the name of {by}; choose another"),
            )
        };
        if views.iter().any(|v| norm(&v.name) == name) {
            return Err(taken(&name, "a CTE"));
        }
        let shape = || {
            unsupported(&format!(
                "the CTE {name}: a CTE with measures is a projection, rename and filter of one model relation"
            ))
        };
        // Taken apart field by field: a clause this does not name is one it would drop.
        let Query {
            with: None,
            body,
            order_by: None,
            limit_clause: None,
            fetch: None,
            locks,
            for_clause: None,
            settings: None,
            format_clause: None,
            pipe_operators,
        } = &*cte.query
        else {
            return Err(shape());
        };
        let SetExpr::Select(sel) = &**body else {
            return Err(shape());
        };
        let [one] = sel.from.as_slice() else {
            return Err(shape());
        };
        let TableFactor::Table { name: from, .. } = &one.relation else {
            return Err(shape());
        };
        if !locks.is_empty()
            || !pipe_operators.is_empty()
            || !cte.alias.columns.is_empty()
            || !one.joins.is_empty()
            || plain_alias(&one.relation, "").is_err()
            || sel.distinct.is_some()
            || sel.having.is_some()
            || !matches!(&sel.group_by, GroupByExpr::Expressions(g, m) if g.is_empty() && m.is_empty())
            || beyond_grouping(sel)
            || has_agg(&*cte.query)
        {
            return Err(shape());
        }
        let base: Dataset = match model_relation(models, from) {
            Some(ds) => ds.clone(),
            None => {
                let one = from.to_string().trim_matches('"').to_lowercase();
                views
                    .iter()
                    .find(|v| norm(&v.name) == one)
                    .cloned()
                    .ok_or_else(shape)?
            }
        };
        // Every field stays (measures read them); projected names are added as aliases.
        let mut view = base.clone();
        view.name = name.clone();
        for item in &sel.projection {
            let (e, alias) = match item {
                SelectItem::Wildcard(o) | SelectItem::QualifiedWildcard(_, o)
                    if *o == WildcardAdditionalOptions::default() =>
                {
                    continue;
                }
                SelectItem::UnnamedExpr(e) => (e, None),
                SelectItem::ExprWithAlias { expr, alias } => (expr, Some(expr::norm_ident(alias))),
                _ => return Err(shape()),
            };
            let Some(col) = ident_parts(e).and_then(|p| p.last().cloned()) else {
                return Err(shape());
            };
            let Some(alias) = alias.filter(|a| *a != col) else {
                continue;
            };
            // A measure reads the dataset's fields by name: a second meaning would change it.
            if view.field(&alias).is_some() || view.metric(&alias).is_some() {
                return Err(taken(&alias, "a field or measure"));
            }
            if let Some(f) = base.field(&col) {
                let mut f = f.clone();
                f.name = alias;
                view.fields.push(f);
            } else if let Some(m) = base.metric(&col) {
                let mut m = m.clone();
                m.name = alias;
                view.metrics.push(m);
            } else {
                return Err(refuse(
                    "E_NAME_NOT_FOUND",
                    format!(
                        "the CTE {name}: {} has no field or measure {col}",
                        base.name
                    ),
                ));
            }
        }
        if let Some(w) = &sel.selection {
            // A subquery's names are its own; here they would be taken for the dataset's.
            if expr::has_subquery(w) {
                return Err(unsupported(&format!(
                    "a subquery in the WHERE of the CTE {name}: filter the statement that reads it"
                )));
            }
            // In field-name terms, so it carries through later views.
            let mut w = w.clone();
            expr::rewrite_references(&mut w, &mut |p| {
                let f = p.last().cloned().unwrap_or_default();
                if base.field(&f).is_none() {
                    return Err(format!(
                        "the CTE {name}: WHERE reads {f}, which is not a field of {}",
                        base.name
                    ));
                }
                Ok(Expr::Identifier(quoted(&f)))
            })
            .map_err(|m| refuse("E_NAME_NOT_FOUND", m))?;
            view.row_filter.push(w.to_string());
        }
        views.push(view);
    }
    let names: Vec<String> = views.iter().map(|v| norm(&v.name)).collect();
    if rebinds(query, &names) {
        return Err(unsupported(
            "a nested WITH that reuses the name of an outer CTE: choose another name",
        ));
    }
    let _ = sqlparser::ast::visit_relations_mut(query, |rel| {
        if let [ObjectNamePart::Identifier(id)] = rel.0.as_slice()
            && names.contains(&expr::norm_ident(id))
        {
            let id = id.clone();
            rel.0 = vec![
                ObjectNamePart::Identifier(quoted(VIEWS)),
                ObjectNamePart::Identifier(id),
            ];
        }
        ControlFlow::<()>::Continue(())
    });
    let mut all = models.all().to_vec();
    let mut holder = models
        .all()
        .first()
        .cloned()
        .ok_or_else(|| refuse("E_NAME_NOT_FOUND", "no model is loaded"))?;
    holder.name = VIEWS.into();
    holder.datasets = views;
    holder.relationships = vec![];
    holder.metrics = vec![];
    all.push(holder);
    Ok(Models::from_models(all))
}

/// Whether a query inside `q` defines a CTE called one of `names`.
fn rebinds(q: &Query, names: &[String]) -> bool {
    struct Find<'a>(&'a [String]);
    impl sqlparser::ast::Visitor for Find<'_> {
        type Break = ();
        fn pre_visit_query(&mut self, q: &Query) -> ControlFlow<()> {
            let mut ctes = q.with.iter().flat_map(|w| &w.cte_tables);
            if ctes.any(|c| self.0.contains(&expr::norm_ident(&c.alias.name))) {
                return ControlFlow::Break(());
            }
            ControlFlow::Continue(())
        }
    }
    sqlparser::ast::Visit::visit(q, &mut Find(names)).is_break()
}

/// A dataset's source, with a view's row filter applied, as a FROM item.
fn filtered_source(ds: &Dataset, catalog: &str) -> Result<String> {
    let source = table_ref(ds, catalog);
    if ds.row_filter.is_empty() {
        return Ok(source);
    }
    let mut preds = Vec::new();
    for f in &ds.row_filter {
        let mut e = expr::parse(f).map_err(|m| refuse("E_INVALID_QUERY", m))?;
        expr::rewrite_references(&mut e, &mut |p| {
            let name = p.last().cloned().unwrap_or_default();
            match ds.field(&name) {
                Some(fl) => field_expr(ds, fl).map_err(|e| e.message),
                None => Err(format!("{name} is not a field of {}", ds.name)),
            }
        })
        .map_err(|m| refuse("E_NAME_NOT_FOUND", m))?;
        preds.push(format!("({e})"));
    }
    // The filter in a derived table keeps the dataset's alias for its field expressions.
    let alias = quoted(&norm(&ds.name));
    Ok(format!(
        "(SELECT * FROM {source} WHERE {}) AS {alias}",
        preds.join(" AND ")
    ))
}

thread_local! {
    static NEXT: std::cell::Cell<usize> = const { std::cell::Cell::new(0) };
    /// The keys the statement being expanded counts rows by, nested expansions included.
    static KEYS: std::cell::RefCell<Vec<RowKey>> = const { std::cell::RefCell::new(Vec::new()) };
}

fn next_id() -> usize {
    NEXT.with(|n| {
        let id = n.get();
        n.set(id + 1);
        id
    })
}

fn parse_query(sql: &str) -> Result<Query> {
    match Parser::parse_sql(&GenericDialect {}, sql)
        .map_err(|e| Error::Sql(format!("internal: {e}")))?
        .into_iter()
        .next()
    {
        Some(Statement::Query(q)) => Ok(*q),
        _ => Err(Error::Sql("internal: not a query".into())),
    }
}

/// The model dataset a two-part table name names, if any.
fn model_relation<'m>(
    models: &'m Models,
    name: &sqlparser::ast::ObjectName,
) -> Option<&'m Dataset> {
    let parts: Vec<String> = name
        .0
        .iter()
        .map(|p| match p {
            ObjectNamePart::Identifier(id) => expr::norm_ident(id),
            other => other.to_string(),
        })
        .collect();
    let [m, d] = parts.as_slice() else {
        return None;
    };
    models
        .all()
        .iter()
        .find(|x| norm(&x.name) == *m)?
        .dataset(d)
}

/// `SELECT <fields> FROM <source>`: a dataset as a plain relation of its fields, `extra` after them.
fn dataset_select(ds: &Dataset, extra: &str, catalog: &str) -> Result<String> {
    if ds.fields.is_empty() {
        return Err(refuse(
            "E_INVALID_QUERY",
            format!("dataset {} has no fields", ds.name),
        ));
    }
    let fields: Vec<String> = ds
        .fields
        .iter()
        .map(|f| {
            Ok(format!(
                "{} AS {}",
                field_expr(ds, f)?,
                quoted(&norm(&f.name))
            ))
        })
        .collect::<Result<_>>()?;
    Ok(format!(
        "SELECT {}{extra} FROM {}",
        fields.join(", "),
        filtered_source(ds, catalog)?
    ))
}

/// Clauses beyond the select list, FROM, WHERE, GROUP BY, HAVING and DISTINCT: nothing here carries
/// them, so a SELECT with one is refused.
fn beyond_grouping(s: &sqlparser::ast::Select) -> bool {
    s.qualify.is_some()
        || s.top.is_some()
        || s.prewhere.is_some()
        || s.into.is_some()
        || s.exclude.is_some()
        || s.value_table_mode.is_some()
        || s.select_modifiers.is_some()
        || !s.named_window.is_empty()
        || !s.lateral_views.is_empty()
        || !s.connect_by.is_empty()
        || !s.sort_by.is_empty()
        || !s.cluster_by.is_empty()
        || !s.distribute_by.is_empty()
}

/// Make `/` between measures true division, before the measures are replaced. An unnamed select
/// item keeps the name its text gave it.
fn divide_measures(select: &mut sqlparser::ast::Select, order_by: Option<&mut OrderBy>) {
    fn fix(node: &mut impl sqlparser::ast::VisitMut) {
        let _ = visit_expressions_mut(node, |e| {
            if matches!(
                e,
                Expr::BinaryOp {
                    op: BinaryOperator::Divide,
                    ..
                }
            ) && has_agg(&*e)
            {
                expr::divide_truly(e);
            }
            ControlFlow::<()>::Continue(())
        });
    }
    for item in &mut select.projection {
        if let SelectItem::UnnamedExpr(e) = item {
            let mut new = e.clone();
            fix(&mut new);
            if new != *e {
                let alias = quoted(&e.to_string());
                *item = SelectItem::ExprWithAlias { expr: new, alias };
            }
        } else {
            fix(item);
        }
    }
    if let Some(h) = &mut select.having {
        fix(h);
    }
    if let Some(w) = &mut select.selection {
        fix(w);
    }
    if let Some(o) = order_by {
        fix(o);
    }
}

/// A query: a SELECT is expanded (after its subqueries); each side of a set operation on its own.
fn expand_query(models: &Models, mut query: Query, catalog: &str) -> Result<String> {
    if query.with.is_some() {
        return Err(unsupported("measures passed through a WITH clause"));
    }
    match &mut *query.body {
        SetExpr::Select(select) => {
            divide_measures(select, query.order_by.as_mut());
            prepare(select, models, catalog)?;
            let sub_in_order = query.order_by.as_ref().is_some_and(|ob| {
                visit_expressions(ob, |e| match e {
                    Expr::Subquery(_) | Expr::Exists { .. } | Expr::InSubquery { .. } => {
                        ControlFlow::Break(())
                    }
                    _ => ControlFlow::Continue(()),
                })
                .is_break()
            });
            if sub_in_order {
                return Err(unsupported(
                    "a subquery in ORDER BY: select it and order by its alias",
                ));
            }
            let in_order = query.order_by.as_ref().is_some_and(has_agg);
            let sets = grouping_sets(select)?;
            if !has_agg(&**select) && !in_order {
                // Every measure was inside a subquery, now expanded: this SELECT reads rows.
                inline_from(select, models, catalog)?;
                return Ok(query.to_string());
            }
            if let Some(sets) = sets {
                return expand_grouping_sets(models, query, sets, catalog);
            }
            expand_select(models, query, catalog)
        }
        SetExpr::SetOperation { left, right, .. } => {
            for side in [left, right] {
                let mut q = parse_query(&side.to_string())?;
                q = if has_agg(&q) {
                    parse_query(&expand_query(models, q, catalog)?)?
                } else {
                    inline_query(&mut q, models, catalog)?;
                    q
                };
                **side = SetExpr::Query(Box::new(q));
            }
            Ok(query.to_string())
        }
        SetExpr::Query(inner) => {
            let q = parse_query(&expand_query(models, (**inner).clone(), catalog)?)?;
            **inner = q;
            Ok(query.to_string())
        }
        _ => Err(unsupported("this statement shape")),
    }
}

/// A subquery's own statement: expanded when it evaluates measures, otherwise its model relations
/// read their sources.
fn prepare_query(q: &mut Query, models: &Models, catalog: &str) -> Result<()> {
    if has_agg(&*q) {
        *q = parse_query(&expand_query(models, q.clone(), catalog)?)?;
    } else {
        inline_query(q, models, catalog)?;
    }
    Ok(())
}

/// Replace model relations in a query without measures by their datasets' sources.
fn inline_query(q: &mut Query, models: &Models, catalog: &str) -> Result<()> {
    for cte in q.with.iter_mut().flat_map(|w| &mut w.cte_tables) {
        inline_query(&mut cte.query, models, catalog)?;
    }
    inline_set(&mut q.body, models, catalog)
}

fn inline_set(s: &mut SetExpr, models: &Models, catalog: &str) -> Result<()> {
    match s {
        SetExpr::Select(select) => {
            prepare(select, models, catalog)?;
            inline_from(select, models, catalog)
        }
        SetExpr::Query(q) => inline_query(q, models, catalog),
        SetExpr::SetOperation { left, right, .. } => {
            inline_set(left, models, catalog)?;
            inline_set(right, models, catalog)
        }
        _ => Ok(()),
    }
}

/// Replace the model relations of a SELECT's FROM by their datasets' rows.
fn inline_from(select: &mut sqlparser::ast::Select, models: &Models, catalog: &str) -> Result<()> {
    for twj in &mut select.from {
        for t in
            std::iter::once(&mut twj.relation).chain(twj.joins.iter_mut().map(|j| &mut j.relation))
        {
            if let TableFactor::Table { name, .. } = t
                && let Some(ds) = model_relation(models, name)
            {
                let alias = plain_alias(t, &ds.name)?.to_string();
                *t = factor(&format!("({})", dataset_select(ds, "", catalog)?), &alias)?;
            }
        }
    }
    Ok(())
}

/// Expand or inline every subquery of a SELECT: derived tables, and subqueries in expressions.
fn prepare(select: &mut sqlparser::ast::Select, models: &Models, catalog: &str) -> Result<()> {
    for twj in &mut select.from {
        for t in
            std::iter::once(&mut twj.relation).chain(twj.joins.iter_mut().map(|j| &mut j.relation))
        {
            if let TableFactor::Derived { subquery, .. } = t {
                prepare_query(subquery, models, catalog)?;
            }
        }
    }
    if let Some(w) = &mut select.selection {
        prepare_exprs(w, models, catalog)?;
    }
    if let Some(h) = &mut select.having {
        prepare_exprs(h, models, catalog)?;
    }
    for item in &mut select.projection {
        if let SelectItem::UnnamedExpr(e) | SelectItem::ExprWithAlias { expr: e, .. } = item {
            prepare_exprs(e, models, catalog)?;
        }
    }
    Ok(())
}

/// Expand, decorrelate or inline every subquery in a node's expressions.
fn prepare_exprs(
    node: &mut impl sqlparser::ast::VisitMut,
    models: &Models,
    catalog: &str,
) -> Result<()> {
    let flow = visit_expressions_mut(node, |e: &mut Expr| {
        if let Expr::Subquery(q) = e
            && has_agg(&**q)
        {
            match decorrelate(q, models, catalog) {
                Ok(Some(flat)) => {
                    *e = flat;
                    return ControlFlow::Continue(());
                }
                Ok(None) => {}
                Err(err) => return ControlFlow::Break(err),
            }
        }
        let q = match e {
            Expr::Subquery(q)
            | Expr::Exists { subquery: q, .. }
            | Expr::InSubquery { subquery: q, .. } => q,
            _ => return ControlFlow::Continue(()),
        };
        match prepare_query(q, models, catalog) {
            Ok(()) => ControlFlow::Continue(()),
            Err(err) => ControlFlow::Break(err),
        }
    });
    match flow {
        ControlFlow::Break(err) => Err(err),
        ControlFlow::Continue(()) => Ok(()),
    }
}

/// The grouping sets of `GROUP BY [plain, …] ROLLUP(…) | CUBE(…) | GROUPING SETS(…)`, each the full
/// list of its grouping expressions; `None` for an ordinary GROUP BY.
fn grouping_sets(select: &sqlparser::ast::Select) -> Result<Option<Vec<Vec<Expr>>>> {
    let GroupByExpr::Expressions(exprs, _) = &select.group_by else {
        return Ok(None);
    };
    let is_set = |e: &Expr| matches!(e, Expr::Rollup(_) | Expr::Cube(_) | Expr::GroupingSets(_));
    let sets: Vec<&Expr> = exprs.iter().filter(|e| is_set(e)).collect();
    let plain: Vec<Expr> = exprs.iter().filter(|e| !is_set(e)).cloned().collect();
    let generator = match sets.as_slice() {
        [] => return Ok(None),
        [one] => *one,
        _ => return Err(unsupported("more than one ROLLUP, CUBE or GROUPING SETS")),
    };
    // Each set is a query of its own, and CUBE doubles them with every item.
    let count = match generator {
        Expr::Cube(items) => 1usize.checked_shl(items.len() as u32).unwrap_or(usize::MAX),
        Expr::Rollup(items) | Expr::GroupingSets(items) => items.len(),
        _ => unreachable!("checked above"),
    };
    if count > MAX_SETS {
        return Err(unsupported(&format!("more than {MAX_SETS} grouping sets")));
    }
    let flat = |v: &[Vec<Expr>]| -> Vec<Expr> { v.iter().flatten().cloned().collect() };
    let variants: Vec<Vec<Expr>> = match generator {
        // ROLLUP(a, b): (a, b), (a), ()
        Expr::Rollup(items) => (0..=items.len()).rev().map(|n| flat(&items[..n])).collect(),
        // CUBE(a, b): every subset
        Expr::Cube(items) => (0..(1usize << items.len()))
            .rev()
            .map(|mask| {
                items
                    .iter()
                    .enumerate()
                    .filter(|(i, _)| mask & (1 << (items.len() - 1 - i)) != 0)
                    .flat_map(|(_, v)| v.clone())
                    .collect()
            })
            .collect(),
        Expr::GroupingSets(sets) => sets.clone(),
        _ => unreachable!(),
    };
    Ok(Some(
        variants
            .into_iter()
            .map(|v| plain.iter().cloned().chain(v).collect())
            .collect(),
    ))
}

/// How many grouping sets one statement may ask for: CUBE over six items.
const MAX_SETS: usize = 64;

/// The names a SELECT's FROM binds: each relation's alias, else its last name part.
fn aliases(select: &sqlparser::ast::Select) -> Vec<String> {
    let mut out = Vec::new();
    for twj in &select.from {
        for t in std::iter::once(&twj.relation).chain(twj.joins.iter().map(|j| &j.relation)) {
            let name = match t {
                TableFactor::Table { name, alias, .. } => match alias {
                    Some(a) => Some(expr::norm_ident(&a.name)),
                    None => name.0.last().map(|p| match p {
                        ObjectNamePart::Identifier(id) => expr::norm_ident(id),
                        other => other.to_string(),
                    }),
                },
                TableFactor::Derived { alias, .. } => {
                    alias.as_ref().map(|a| expr::norm_ident(&a.name))
                }
                _ => None,
            };
            out.extend(name);
        }
    }
    out
}

/// Raised at run time when a correlation compares a string with a non-string (see [`decorrelate`]).
pub const AMBIGUOUS: &str = "E_AMBIGUOUS_CORRELATION";

/// The prefix of a held subquery's placeholder: a control character no SQL text carries.
const MARKER: &str = "\u{1}sq";

/// Whether an expression names an identifier with the placeholder's control character.
fn mentions_marker(e: &Expr) -> bool {
    let mut hit = false;
    let _ = visit_expressions(e, |x| {
        let ids: Vec<&sqlparser::ast::Ident> = match x {
            Expr::Identifier(i) => vec![i],
            Expr::CompoundIdentifier(p) => p.iter().collect(),
            _ => vec![],
        };
        if ids.iter().any(|i| i.value.contains('\u{1}')) {
            hit = true;
            return ControlFlow::Break(());
        }
        ControlFlow::Continue(())
    });
    hit
}

/// Sets aside the outermost subqueries of an expression, each replaced by a placeholder.
struct Hold(Vec<Expr>);

impl sqlparser::ast::VisitorMut for Hold {
    type Break = ();
    fn pre_visit_expr(&mut self, e: &mut Expr) -> ControlFlow<()> {
        if matches!(
            e,
            Expr::Subquery(_) | Expr::Exists { .. } | Expr::InSubquery { .. }
        ) {
            let n = self.0.len();
            let held = std::mem::replace(
                e,
                Expr::Identifier(sqlparser::ast::Ident::new(format!("{MARKER}{n}"))),
            );
            self.0.push(held);
        }
        ControlFlow::Continue(())
    }
}

/// Every name a query binds in a FROM, at any depth: aliases, else tables' last name parts.
fn bound_names(q: &impl sqlparser::ast::Visit) -> Vec<String> {
    struct B(Vec<String>);
    impl sqlparser::ast::Visitor for B {
        type Break = ();
        fn pre_visit_table_factor(&mut self, t: &TableFactor) -> ControlFlow<()> {
            let name = match t {
                TableFactor::Table { name, alias, .. } => match alias {
                    Some(a) => Some(expr::norm_ident(&a.name)),
                    None => name.0.last().map(|p| match p {
                        ObjectNamePart::Identifier(id) => expr::norm_ident(id),
                        other => other.to_string(),
                    }),
                },
                TableFactor::Derived { alias, .. } => {
                    alias.as_ref().map(|a| expr::norm_ident(&a.name))
                }
                _ => None,
            };
            self.0.extend(name);
            ControlFlow::Continue(())
        }
    }
    let mut b = B(Vec::new());
    let _ = q.visit(&mut b);
    b.0
}

/// The top-level conjuncts of a predicate.
fn conjuncts(e: &Expr, out: &mut Vec<Expr>) {
    match e {
        Expr::BinaryOp {
            left,
            op: BinaryOperator::And,
            right,
        } => {
            conjuncts(left, out);
            conjuncts(right, out);
        }
        Expr::Nested(inner) => conjuncts(inner, out),
        other => out.push(other.clone()),
    }
}

/// A scalar subquery with `AGG()` that is correlated only by equalities `inner = outer` in its
/// WHERE (Ossie a14): evaluated once per correlation key — the inner sides become its grouping —
/// and looked up by the outer values. A key without inner rows gets the subquery's value over no
/// rows (0 for a count, NULL for a sum), as the correlated subquery would. `None` when it is not
/// correlated; refused when it is correlated in any other way.
fn decorrelate(q: &Query, models: &Models, catalog: &str) -> Result<Option<Expr>> {
    let SetExpr::Select(s) = &*q.body else {
        return Ok(None);
    };
    // Names the subquery binds, nested queries included: a qualifier outside them is the
    // enclosing query's.
    let known = bound_names(q);
    let names = |e: &Expr, outer: bool| {
        let mut hit = false;
        let _ = visit_expressions(e, |x| {
            let is_outer = match x {
                Expr::CompoundIdentifier(p) if p.len() == 2 => {
                    !known.contains(&expr::norm_ident(&p[0]))
                }
                Expr::CompoundIdentifier(_) | Expr::Identifier(_) => false,
                _ => return ControlFlow::Continue(()),
            };
            if is_outer == outer {
                hit = true;
                return ControlFlow::Break(());
            }
            ControlFlow::Continue(())
        });
        hit
    };
    let mut all = Vec::new();
    if let Some(w) = &s.selection {
        conjuncts(w, &mut all);
    }
    let (corr, rest): (Vec<Expr>, Vec<Expr>) = all.into_iter().partition(|c| names(c, true));
    let shape = || {
        unsupported(
            "a correlated subquery other than one AGG() value correlated by equalities (inner = outer) in its WHERE",
        )
    };
    // The enclosing query may be named in the WHERE's equalities only, never in the FROM or the
    // select list.
    let elsewhere = {
        let mut e = s.clone();
        e.selection = None;
        let mut hit = false;
        let _ = visit_expressions(&e, |x| {
            if let Expr::CompoundIdentifier(p) = x
                && p.len() == 2
                && !known.contains(&expr::norm_ident(&p[0]))
            {
                hit = true;
                return ControlFlow::Break(());
            }
            ControlFlow::Continue(())
        });
        hit
    };
    if elsewhere {
        return Err(shape());
    }
    if corr.is_empty() {
        return Ok(None);
    }
    let no_grouping = matches!(&s.group_by, GroupByExpr::Expressions(g, _) if g.is_empty());
    let value = match s.projection.as_slice() {
        [SelectItem::UnnamedExpr(v) | SelectItem::ExprWithAlias { expr: v, .. }] => v,
        _ => return Err(shape()),
    };
    if q.with.is_some()
        || q.order_by.is_some()
        || q.limit_clause.is_some()
        || q.fetch.is_some()
        || !no_grouping
        || s.having.is_some()
        || s.distinct.is_some()
    {
        return Err(shape());
    }
    let mut pairs: Vec<(Expr, Expr)> = Vec::new();
    for c in corr {
        let Expr::BinaryOp {
            left,
            op: BinaryOperator::Eq,
            right,
        } = c
        else {
            return Err(shape());
        };
        // One side reads only the subquery's relations, the other only the enclosing query's.
        let pure = |e: &Expr, outer: bool| names(e, outer) && !names(e, !outer);
        let pair = if pure(&left, false) && pure(&right, true) {
            (*left, *right)
        } else if pure(&right, false) && pure(&left, true) {
            (*right, *left)
        } else {
            return Err(shape());
        };
        pairs.push(pair);
    }
    let from: Vec<String> = s.from.iter().map(|t| t.to_string()).collect();
    let from = from.join(", ");
    let keys: Vec<String> = pairs.iter().map(|(i, _)| i.to_string()).collect();
    let rest: Vec<String> = rest.iter().map(|c| format!("({c})")).collect();
    let grouped = format!(
        "SELECT {value} AS \"__v\", {} FROM {from}{} GROUP BY {}",
        keys.iter()
            .enumerate()
            .map(|(k, i)| format!("{i} AS \"__ck{k}\""))
            .collect::<Vec<_>>()
            .join(", "),
        if rest.is_empty() {
            String::new()
        } else {
            format!(" WHERE {}", rest.join(" AND "))
        },
        keys.join(", ")
    );
    let empty = format!("SELECT {value} AS \"__v\" FROM {from} WHERE FALSE");
    let grouped = expand_query(models, parse_query(&grouped)?, catalog)?;
    let empty = expand_query(models, parse_query(&empty)?, catalog)?;
    let on: Vec<String> = pairs
        .iter()
        .enumerate()
        .map(|(k, (_, o))| format!("\"__c\".\"__ck{k}\" = {o}"))
        .collect();
    // `=` between a string and a non-string parses the string, so distinct keys ('010', '10')
    // can equal one outer value (10) — and the engine then repeats outer rows. Each key pair's
    // kinds (string or not) must agree; otherwise the statement fails with
    // E_AMBIGUOUS_CORRELATION. Other coercions (widths, dates to timestamps) keep keys distinct.
    // The subqueries sit side by side: the engine decorrelates each, not one nested in another.
    let on = on.join(" AND ");
    let kind = |e: &str| format!("CASE WHEN arrow_typeof({e}) LIKE '%Utf8%' THEN 's' ELSE 'n' END");
    let inner_kinds: Vec<String> = (0..pairs.len())
        .map(|k| kind(&format!("\"__c\".\"__ck{k}\"")))
        .collect();
    let outer_kinds: Vec<String> = pairs.iter().map(|(_, o)| kind(&o.to_string())).collect();
    let outer_values: Vec<String> = pairs
        .iter()
        .map(|(_, o)| format!("COALESCE(CAST({o} AS VARCHAR), 'NULL')"))
        .collect();
    let sql = format!(
        "CASE WHEN CASE WHEN (SELECT MAX(CONCAT({ik})) FROM ({grouped}) AS \"__c\") <> CONCAT({ok}) \
         THEN CAST(CONCAT('{AMBIGUOUS}: a correlated subquery compares a string with a non-string \
         (outer value ', {ov}, '); correlate columns of one kind') AS INT) ELSE 1 END = 0 THEN NULL \
         WHEN COALESCE((SELECT COUNT(*) FROM ({grouped}) AS \"__c\" WHERE {on}), 0) = 0 \
         THEN (SELECT \"__v\" FROM ({empty}) AS \"__ce\") \
         ELSE (SELECT MAX(\"__c\".\"__v\") FROM ({grouped}) AS \"__c\" WHERE {on}) END",
        ik = inner_kinds.join(", "),
        ok = outer_kinds.join(", "),
        ov = outer_values.join(", ', ', ")
    );
    expr::parse(&sql)
        .map(Some)
        .map_err(|m| Error::Sql(format!("the decorrelated subquery: {m}")))
}

/// Grouping sets as one ordinary GROUP BY per set — columns not grouped in a set are NULL there —
/// combined with UNION ALL; ORDER BY and LIMIT apply to the whole.
fn expand_grouping_sets(
    models: &Models,
    query: Query,
    sets: Vec<Vec<Expr>>,
    catalog: &str,
) -> Result<String> {
    let SetExpr::Select(select) = &*query.body else {
        unreachable!("checked by the caller")
    };
    let all: Vec<String> = sets.iter().flatten().map(canonical).collect();
    let mut branches = Vec::new();
    for set in &sets {
        let mut q = query.clone();
        q.order_by = None;
        q.limit_clause = None;
        let SetExpr::Select(b) = &mut *q.body else {
            unreachable!()
        };
        let here: Vec<String> = set.iter().map(canonical).collect();
        // A column this set does not group by is NULL in its rows, also inside an expression.
        let roll_up = |e: &mut Expr| {
            let _ = visit_expressions_mut(e, |x| {
                let text = canonical(x);
                if all.contains(&text) && !here.contains(&text) {
                    *x = Expr::Value(sqlparser::ast::Value::Null.into());
                }
                ControlFlow::<()>::Continue(())
            });
        };
        b.group_by = GroupByExpr::Expressions(set.clone(), vec![]);
        if let Some(h) = &mut b.having {
            roll_up(h);
        }
        b.projection = select
            .projection
            .iter()
            .map(|item| {
                let (e, alias) = match item {
                    SelectItem::UnnamedExpr(e) => (e.clone(), default_alias(e)),
                    SelectItem::ExprWithAlias { expr, alias } => (expr.clone(), alias.to_string()),
                    other => return Ok(other.clone()),
                };
                let mut e = e;
                roll_up(&mut e);
                let item_sql = format!("SELECT {e} AS {alias}");
                match parse_query(&item_sql)?.body.as_ref() {
                    SetExpr::Select(s) => Ok(s.projection[0].clone()),
                    _ => unreachable!(),
                }
            })
            .collect::<Result<_>>()?;
        branches.push(format!("({})", expand_select(models, q, catalog)?));
    }
    // ORDER BY over the union names output columns: qualifiers dropped.
    let mut order = query.order_by.clone();
    if let Some(ob) = &mut order {
        let _ = visit_expressions_mut(ob, |x| {
            if let Expr::CompoundIdentifier(p) = x
                && let Some(last) = p.last().cloned()
            {
                *x = Expr::Identifier(last);
            }
            ControlFlow::<()>::Continue(())
        });
    }
    Ok(format!(
        "SELECT * FROM ({}) AS \"__sets\"{}{}",
        branches.join(" UNION ALL "),
        order.map(|o| format!(" {o}")).unwrap_or_default(),
        query
            .limit_clause
            .map(|l| format!("{l}"))
            .unwrap_or_default()
    ))
}

/// One SELECT whose own select list, HAVING or ORDER BY evaluates measures.
fn expand_select(models: &Models, mut query: Query, catalog: &str) -> Result<String> {
    // Names unique per expansion: nested expansions (subqueries) must not repeat a CTE name.
    let id = next_id();
    let Query {
        body,
        order_by,
        limit_clause,
        fetch,
        locks,
        ..
    } = &mut query;
    let SetExpr::Select(select) = &mut **body else {
        return Err(unsupported("a nested query"));
    };
    // Clauses the expansion does not carry are refused, never silently dropped.
    if beyond_grouping(select) || fetch.is_some() || !locks.is_empty() {
        return Err(unsupported(
            "QUALIFY, TOP, FETCH, WINDOW, INTO and other clauses beyond WHERE, GROUP BY, HAVING, ORDER BY and LIMIT",
        ));
    }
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
    let tables_in_from = tables.len();
    let mut replace: Vec<(usize, TableFactor)> = Vec::new();
    for (i, t) in tables.iter().enumerate() {
        match t {
            TableFactor::Table { name, args, .. } if args.is_none() => {
                let Some(ds) = model_relation(models, name) else {
                    continue;
                };
                let alias = plain_alias(t, &ds.name)?;
                let (key, alias_sql) = (expr::norm_ident(&alias), alias.to_string());
                if rels.iter().any(|r| r.key == key) {
                    return Err(unsupported(
                        "the same relation name twice (give each an alias)",
                    ));
                }
                let cte = format!("__{id}ds{}", rels.len());
                // `__present` is TRUE on every source row: it tells a real row (whatever its key
                // values) from the NULL padding of an outer join.
                ctes.push(format!(
                    "{} AS ({})",
                    quoted(&cte),
                    dataset_select(ds, ", TRUE AS \"__present\"", catalog)?
                ));
                replace.push((i, factor(&quoted(&cte).to_string(), &alias_sql)?));
                rels.push(Rel {
                    ds,
                    alias: alias_sql,
                    key,
                });
            }
            // Derived tables were prepared above: a plain relation here.
            TableFactor::Table { .. } | TableFactor::Derived { .. } => {}
            _ => return Err(unsupported("a table function or nested join in the FROM")),
        }
    }
    if rels.is_empty() {
        return Err(refuse(
            "E_NAME_NOT_FOUND",
            "AGG() evaluates measures of model relations: name one in the FROM as <model>.<dataset>",
        ));
    }
    // A correlated subquery (its WHERE names a relation of the enclosing query) cannot be expanded
    // on its own: refuse it plainly rather than fail inside the engine.
    let known = aliases(select);
    if let Some(w) = &select.selection {
        // This query's own WHERE only: its subqueries were checked when they were expanded.
        let mut w = w.clone();
        let _ = visit_expressions_mut(&mut w, |x| {
            if matches!(
                x,
                Expr::Subquery(_) | Expr::Exists { .. } | Expr::InSubquery { .. }
            ) {
                *x = Expr::Value(sqlparser::ast::Value::Null.into());
            }
            ControlFlow::<()>::Continue(())
        });
        let mut outer = None;
        let _ = visit_expressions(&w, |x| {
            if let Expr::CompoundIdentifier(p) = x
                && p.len() == 2
                && !known.contains(&expr::norm_ident(&p[0]))
            {
                outer = Some(p[0].value.clone());
                return ControlFlow::Break(());
            }
            ControlFlow::Continue(())
        });
        if let Some(o) = outer {
            return Err(unsupported(&format!(
                "a correlated subquery (its WHERE refers to {o}, outside its FROM)"
            )));
        }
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
                    // A name that is no column here is one the select list gives.
                    Expr::Identifier(i)
                        if rels
                            .iter()
                            .all(|r| r.ds.field(&expr::norm_ident(i)).is_none()) =>
                    {
                        let named = select.projection.iter().find_map(|item| match item {
                            SelectItem::ExprWithAlias { expr: e, alias }
                                if expr::norm_ident(alias) == expr::norm_ident(i)
                                    && !has_agg(e) =>
                            {
                                Some(e.clone())
                            }
                            _ => None,
                        });
                        Ok(named.unwrap_or_else(|| g.clone()))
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

    // One relation and no join: every source row is there once, so its key is not needed.
    let single = tables_in_from == 1;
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
        // A measure counts each source row once: that needs a row identity. Without a primary key,
        // identical rows would collapse into one — refuse rather than undercount.
        if r.ds.primary_key.is_empty() {
            return Err(refuse(
                "E_NO_ROW_IDENTITY",
                format!(
                    "{} has no primary_key: its measures need one to count each row once (declare it in the model)",
                    r.ds.name
                ),
            ));
        }
        if let std::collections::btree_map::Entry::Vacant(v) = identity.entry(*ri) {
            v.insert(if single {
                vec![]
            } else {
                let key = RowKey::of(r.ds)?;
                KEYS.with(|k| k.borrow_mut().push(key));
                r.ds.primary_key.iter().map(|k| norm(k)).collect()
            });
        }
        let m = r.ds.metric(metric).expect("checked");
        let mut e = expr::parse(m.expression.portable().unwrap_or_default()).map_err(|x| {
            refuse(
                "E_INVALID_QUERY",
                format!("metric {}.{}: {x}", r.ds.name, m.name),
            )
        })?;
        expr::true_division(&mut e);
        let mut read = Vec::new();
        expr::rewrite_references(&mut e, &mut |p| {
            let name = p.last().cloned().unwrap_or_default();
            if p.len() > 1 && norm(&p[0]) != norm(&r.ds.name) {
                return Err(format!("metric {}.{} reads another dataset: model-scoped metrics are not supported with AGG()", r.ds.name, m.name));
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
        joined.push(format!(
            "{}.\"__present\" AS {}",
            rels[*ri].alias,
            quoted(&format!("__p{ri}"))
        ));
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
        "\"__{id}joined\" AS (SELECT {} FROM {}{})",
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
        format!("\"__{id}spine\" AS (SELECT 1 AS \"__one\")")
    } else {
        format!(
            "\"__{id}spine\" AS (SELECT DISTINCT {} FROM \"__{id}joined\")",
            gcols.join(", ")
        )
    });
    // One pass over the joined rows for each relation, whatever the number of its measures.
    let read: std::collections::BTreeSet<usize> = measures.iter().map(|(ri, _)| *ri).collect();
    for ri in &read {
        let keys = &identity[ri];
        let key_cols: Vec<String> = keys
            .iter()
            .map(|c| format!("\"__{id}joined\".{}", quoted(&format!("__k{ri}_{c}"))))
            .collect();
        let reads: Vec<String> = fields_read
            .get(ri)
            .into_iter()
            .flatten()
            .map(|f| {
                let c = format!("\"__{id}joined\".{}", quoted(&format!("__f{ri}_{f}")));
                if single {
                    format!("{c} AS {}", quoted(f))
                } else {
                    format!("FIRST_VALUE({c}) AS {}", quoted(f))
                }
            })
            .collect();
        let mut inner_cols: Vec<String> = gcols
            .iter()
            .map(|g| format!("\"__{id}joined\".{g}"))
            .collect();
        inner_cols.extend(reads);
        if inner_cols.is_empty() {
            inner_cols.push("1 AS \"__one\"".into());
        }
        let mut by: Vec<String> = gcols
            .iter()
            .map(|g| format!("\"__{id}joined\".{g}"))
            .collect();
        by.extend(key_cols.iter().cloned());
        // One row per source-row identity per group; rows from no source row (NULL-padded) drop out.
        let mut dedup = format!(
            "SELECT {} FROM \"__{id}joined\" WHERE \"__{id}joined\".{} IS NOT NULL",
            inner_cols.join(", "),
            quoted(&format!("__p{ri}")),
        );
        if !single {
            dedup.push_str(&format!(" GROUP BY {}", by.join(", ")));
        }
        let value: Vec<String> = measures
            .iter()
            .enumerate()
            .filter(|(_, (r, _))| r == ri)
            .map(|(k, _)| format!("{} AS \"v{k}\"", metric_sql[k]))
            .collect();
        let value = value.join(", ");
        if groups.is_empty() {
            with.push(format!(
                "{} AS (SELECT {value} FROM ({dedup}) AS \"__x\")",
                quoted(&format!("__{id}m{ri}"))
            ));
        } else {
            with.push(format!(
                "{} AS (SELECT {}, {value}, 1 AS \"__hit\" FROM ({dedup}) AS \"__x\" GROUP BY {})",
                quoted(&format!("__{id}m{ri}")),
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
                "{} AS (SELECT {value} FROM ({dedup}) AS \"__x\" WHERE FALSE)",
                quoted(&format!("__{id}e{ri}"))
            ));
        }
    }

    // Rewrite an expression of the final SELECT onto the spine and the measure values.
    let group_text: Vec<String> = groups.iter().map(canonical).collect();
    let rewrite_here = |e: &mut Expr| -> Result<()> {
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
                let ri = measures[k].0;
                let v = if groups.is_empty() {
                    format!("\"__{id}m{ri}\".\"v{k}\"")
                } else {
                    // A group the measure has no row in takes the empty-input value; a group it has
                    // rows in keeps its value, NULL included.
                    format!(
                        "CASE WHEN \"__{id}m{ri}\".\"__hit\" IS NULL THEN \"__{id}e{ri}\".\"v{k}\" ELSE \"__{id}m{ri}\".\"v{k}\" END"
                    )
                };
                *x = expr::parse(&v).expect("valid");
            }
            ControlFlow::<()>::Continue(())
        });
        // An aggregate other than AGG() would run over the spine of groups, not the rows: refused.
        if expr::has_aggregate(e) || expr::has_window(e) {
            return Err(refuse(
                "E_AGGREGATE_OUTSIDE_AGG",
                format!(
                    "{e}: with measures, aggregate through AGG() — a plain aggregate or window here would not see the rows"
                ),
            ));
        }
        // Then every remaining column: a grouping column, or an error.
        let _ = visit_expressions_mut(e, |x| {
            if let Some(p) = ident_parts(x) {
                if p.first()
                    .is_some_and(|s| s.starts_with("__") || s.starts_with(MARKER))
                {
                    return ControlFlow::Continue(());
                }
                if let Some(i) = group_text.iter().position(|g| *g == p.join(".")) {
                    *x = expr::column(&format!("__{id}s"), &format!("__g{i}"));
                    return ControlFlow::Continue(());
                }
                // A qualified column grouped by its bare name, which only this relation has.
                if let [rel, field] = p.as_slice()
                    && rels.iter().any(|r| r.key == *rel)
                    && tables_in_from == rels.len()
                    && rels.iter().filter(|r| r.ds.field(field).is_some()).count() == 1
                    && let Some(i) = group_text.iter().position(|g| g == field)
                {
                    *x = expr::column(&format!("__{id}s"), &format!("__g{i}"));
                    return ControlFlow::Continue(());
                }
                // A bare column matching exactly one grouping column by its last part.
                if p.len() == 1 {
                    let hits: Vec<usize> = group_text
                        .iter()
                        .enumerate()
                        .filter(|(i, g)| {
                            ident_parts(&groups[*i]).is_some()
                                && g.rsplit('.').next() == Some(p[0].as_str())
                        })
                        .map(|(i, _)| i)
                        .collect();
                    if let [i] = hits.as_slice() {
                        *x = expr::column(&format!("__{id}s"), &format!("__g{i}"));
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
    let rewrite = |e: &mut Expr| -> Result<()> {
        // A whole grouping expression.
        if let Some(i) = group_text.iter().position(|g| *g == canonical(e)) {
            *e = expr::column(&format!("__{id}s"), &format!("__g{i}"));
            return Ok(());
        }
        // Subqueries were expanded on their own: set them aside (outermost only), so the passes
        // below see only this query's expressions. In them, a reference to a relation of this
        // query — one the subquery does not bind itself — is a grouping column, like any other
        // column here.
        if mentions_marker(e) {
            return Err(unsupported("an identifier containing a control character"));
        }
        let mut hold = Hold(Vec::new());
        let _ = sqlparser::ast::VisitMut::visit(e, &mut hold);
        let mut held = hold.0;
        let map_outer = |q: &mut Query| -> Result<()> {
            let bound = bound_names(q);
            let mut failure = None;
            let _ = visit_expressions_mut(q, |x| {
                if let Expr::CompoundIdentifier(p) = x
                    && p.len() == 2
                    && known.contains(&expr::norm_ident(&p[0]))
                    && !bound.contains(&expr::norm_ident(&p[0]))
                {
                    let name = ident_parts(x).unwrap_or_default().join(".");
                    match group_text.iter().position(|g| *g == name) {
                        Some(i) => *x = expr::column(&format!("__{id}s"), &format!("__g{i}")),
                        None => {
                            failure = Some(refuse(
                                "E_NOT_GROUPED",
                                format!("{name} is referenced from a subquery but not grouped"),
                            ));
                            return ControlFlow::Break(());
                        }
                    }
                }
                ControlFlow::Continue(())
            });
            failure.map_or(Ok(()), Err)
        };
        for h in &mut held {
            match h {
                Expr::Subquery(q) | Expr::Exists { subquery: q, .. } => map_outer(q)?,
                Expr::InSubquery {
                    expr: lhs,
                    subquery,
                    ..
                } => {
                    // The left side belongs to this query.
                    if expr::has_subquery(lhs) {
                        return Err(unsupported("a subquery on the left of IN"));
                    }
                    rewrite_here(lhs)?;
                    map_outer(subquery)?;
                }
                _ => unreachable!("only subqueries are held"),
            }
        }
        let restore = |e: &mut Expr| {
            let _ = visit_expressions_mut(e, |x| {
                if let Expr::Identifier(i) = x
                    && let Some(n) = i.value.strip_prefix(MARKER)
                    && let Some(h) = n.parse::<usize>().ok().and_then(|n| held.get(n))
                {
                    *x = h.clone();
                }
                ControlFlow::<()>::Continue(())
            });
        };
        let result = rewrite_here(e);
        restore(e);
        result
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
    let mut from = format!("\"__{id}spine\" AS \"__{id}s\"");
    for ri in &read {
        if groups.is_empty() {
            from.push_str(&format!(" CROSS JOIN \"__{id}m{ri}\""));
        } else {
            let on: Vec<String> = gcols
                .iter()
                .map(|g| format!("(\"__{id}s\".{g} IS NOT DISTINCT FROM \"__{id}m{ri}\".{g})"))
                .collect();
            from.push_str(&format!(
                " LEFT JOIN \"__{id}m{ri}\" ON {} CROSS JOIN \"__{id}e{ri}\"",
                on.join(" AND ")
            ));
        }
    }
    let sql = format!(
        "WITH {} SELECT {} FROM {from}{having}{order}{limit}",
        with.join(", "),
        items.join(", ")
    );
    Ok(sql)
}

/// An expression's text for matching: unquoted identifiers normalised (lowercase), quoted ones and
/// literals exactly as written.
fn canonical(e: &Expr) -> String {
    if let Some(p) = ident_parts(e) {
        return p.join(".");
    }
    let mut e = e.clone();
    let _ = visit_expressions_mut(&mut e, |x| {
        if let Some(p) = ident_parts(x) {
            *x = Expr::CompoundIdentifier(p.into_iter().map(sqlparser::ast::Ident::new).collect());
        }
        ControlFlow::<()>::Continue(())
    });
    e.to_string()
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
