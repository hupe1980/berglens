//! Ossie SQL expressions as ASTs: parsing, inspection and structural rewriting.
//!
//! Model expressions and query filters are never spliced into SQL as text. They are parsed into
//! an AST (the whole input must be one expression), their identifiers are resolved against the
//! model and replaced by qualified column references, and the result is printed back.

use std::ops::ControlFlow;

use sqlparser::ast::{
    BinaryOperator, CastKind, DataType, Expr, FunctionArguments, Ident, ObjectNamePart, Value,
    Visit, VisitMut, Visitor, VisitorMut,
};
use sqlparser::dialect::GenericDialect;
use sqlparser::parser::Parser;
use sqlparser::tokenizer::Token;

/// Parse one expression; trailing input (`; DROP …`) is an error.
pub fn parse(sql: &str) -> Result<Expr, String> {
    let dialect = GenericDialect {};
    let mut p = Parser::new(&dialect)
        .try_with_sql(sql)
        .map_err(|e| e.to_string())?;
    let e = p.parse_expr().map_err(|e| e.to_string())?;
    if p.peek_token().token != Token::EOF {
        return Err(format!(
            "unexpected text after the expression: {}",
            p.peek_token().token
        ));
    }
    Ok(e)
}

/// Ossie identifier normalisation: unquoted identifiers are case-insensitive.
pub fn norm_ident(i: &Ident) -> String {
    if i.quote_style.is_some() {
        i.value.clone()
    } else {
        i.value.to_lowercase()
    }
}

/// A quoted identifier.
pub fn quoted(s: &str) -> Ident {
    Ident::with_quote('"', s)
}

/// A qualified column reference `"alias"."column"`.
pub fn column(alias: &str, column: &str) -> Expr {
    Expr::CompoundIdentifier(vec![quoted(alias), quoted(column)])
}

/// Every aggregate the engine has, under each of its names, and the standard ones it lacks: those
/// then fail by name instead of being taken for a scalar function.
static AGGREGATES: std::sync::LazyLock<std::collections::HashSet<String>> =
    std::sync::LazyLock::new(|| {
        let lacking = [
            "any_value",
            "count_if",
            "every",
            "listagg",
            "mode",
            "percentile_disc",
        ];
        datafusion::functions_aggregate::all_default_aggregate_functions()
            .iter()
            .flat_map(|f| std::iter::once(f.name()).chain(f.aliases().iter().map(String::as_str)))
            .chain(lacking)
            .map(str::to_lowercase)
            .collect()
    });

fn fn_name(f: &sqlparser::ast::Function) -> String {
    match f.name.0.last() {
        Some(ObjectNamePart::Identifier(i)) => i.value.to_lowercase(),
        _ => f.name.to_string().to_lowercase(),
    }
}

/// Whether a function call is an aggregate (and not a window function).
pub fn is_aggregate(e: &Expr) -> bool {
    matches!(e, Expr::Function(f) if f.over.is_none() && AGGREGATES.contains(&fn_name(f)))
}

struct Finder<F: FnMut(&Expr) -> bool> {
    f: F,
    found: bool,
}

impl<F: FnMut(&Expr) -> bool> Visitor for Finder<F> {
    type Break = ();
    fn pre_visit_expr(&mut self, e: &Expr) -> ControlFlow<()> {
        if (self.f)(e) {
            self.found = true;
            return ControlFlow::Break(());
        }
        ControlFlow::Continue(())
    }
}

fn any(e: &Expr, f: impl FnMut(&Expr) -> bool) -> bool {
    let mut v = Finder { f, found: false };
    let _ = e.visit(&mut v);
    v.found
}

/// Contains an aggregate call.
pub fn has_aggregate(e: &Expr) -> bool {
    any(e, is_aggregate)
}

/// Contains a window function.
pub fn has_window(e: &Expr) -> bool {
    any(e, |x| matches!(x, Expr::Function(f) if f.over.is_some()))
}

/// Contains a subquery (any `SELECT`).
pub fn has_subquery(e: &Expr) -> bool {
    any(e, |x| {
        matches!(
            x,
            Expr::Subquery(_) | Expr::Exists { .. } | Expr::InSubquery { .. }
        ) || matches!(x, Expr::Function(f) if matches!(f.args, FunctionArguments::Subquery(_)))
    })
}

/// Every identifier reference, as normalised name parts.
pub fn references(e: &Expr) -> Vec<Vec<String>> {
    struct R(Vec<Vec<String>>);
    impl Visitor for R {
        type Break = ();
        fn pre_visit_expr(&mut self, e: &Expr) -> ControlFlow<()> {
            match e {
                Expr::Identifier(i) => self.0.push(vec![norm_ident(i)]),
                Expr::CompoundIdentifier(parts) => {
                    self.0.push(parts.iter().map(norm_ident).collect())
                }
                _ => {}
            }
            ControlFlow::Continue(())
        }
    }
    let mut r = R(Vec::new());
    let _ = e.visit(&mut r);
    r.0
}

/// Every aggregate call, outermost first, not descending into them.
pub fn aggregate_calls(e: &Expr) -> Vec<Expr> {
    struct A(Vec<Expr>, usize);
    impl Visitor for A {
        type Break = ();
        fn pre_visit_expr(&mut self, e: &Expr) -> ControlFlow<()> {
            if self.1 == 0 && is_aggregate(e) {
                self.0.push(e.clone());
            }
            if is_aggregate(e) {
                self.1 += 1;
            }
            ControlFlow::Continue(())
        }
        fn post_visit_expr(&mut self, e: &Expr) -> ControlFlow<()> {
            if is_aggregate(e) {
                self.1 -= 1;
            }
            ControlFlow::Continue(())
        }
    }
    let mut a = A(Vec::new(), 0);
    let _ = e.visit(&mut a);
    a.0
}

/// An aggregate call, windowed or not.
fn is_aggregate_call(e: &Expr) -> bool {
    matches!(e, Expr::Function(f) if AGGREGATES.contains(&fn_name(f)))
}

/// Whether an identifier appears outside every aggregate call (windowed aggregates count as
/// aggregates here; whether a window is allowed is a separate rule).
pub fn has_unaggregated_reference(e: &Expr) -> bool {
    struct U(usize, bool);
    impl Visitor for U {
        type Break = ();
        fn pre_visit_expr(&mut self, e: &Expr) -> ControlFlow<()> {
            if is_aggregate_call(e) {
                self.0 += 1;
            } else if self.0 == 0 && matches!(e, Expr::Identifier(_) | Expr::CompoundIdentifier(_))
            {
                self.1 = true;
            }
            ControlFlow::Continue(())
        }
        fn post_visit_expr(&mut self, e: &Expr) -> ControlFlow<()> {
            if is_aggregate_call(e) {
                self.0 -= 1;
            }
            ControlFlow::Continue(())
        }
    }
    let mut u = U(0, false);
    let _ = e.visit(&mut u);
    u.1
}

/// Replace every identifier reference with what `f` returns for its normalised parts.
pub fn rewrite_references(
    e: &mut Expr,
    f: &mut dyn FnMut(&[String]) -> Result<Expr, String>,
) -> Result<(), String> {
    struct W<'a> {
        f: &'a mut dyn FnMut(&[String]) -> Result<Expr, String>,
        err: Option<String>,
    }
    impl VisitorMut for W<'_> {
        type Break = ();
        fn post_visit_expr(&mut self, e: &mut Expr) -> ControlFlow<()> {
            let parts: Option<Vec<String>> = match e {
                Expr::Identifier(i) => Some(vec![norm_ident(i)]),
                Expr::CompoundIdentifier(p) => Some(p.iter().map(norm_ident).collect()),
                _ => None,
            };
            if let Some(parts) = parts {
                match (self.f)(&parts) {
                    Ok(new) => *e = new,
                    Err(m) => {
                        self.err = Some(m);
                        return ControlFlow::Break(());
                    }
                }
            }
            ControlFlow::Continue(())
        }
    }
    let mut w = W { f, err: None };
    let _ = e.visit(&mut w);
    match w.err {
        Some(m) => Err(m),
        None => Ok(()),
    }
}

/// Replace each outermost aggregate call with what `f` returns (by position, as `aggregate_calls`).
pub fn replace_aggregates(e: &mut Expr, f: &mut dyn FnMut(usize) -> Expr) {
    struct W<'a> {
        f: &'a mut dyn FnMut(usize) -> Expr,
        n: usize,
    }
    impl VisitorMut for W<'_> {
        type Break = ();
        fn pre_visit_expr(&mut self, e: &mut Expr) -> ControlFlow<()> {
            if is_aggregate(e) {
                *e = (self.f)(self.n);
                self.n += 1;
            }
            ControlFlow::Continue(())
        }
    }
    let mut w = W { f, n: 0 };
    let _ = e.visit(&mut w);
}

/// Make every `/` in `e` true division, as Ossie defines it: `5 / 2` is `2.5`. Only an integer
/// dividend needs help, and its type is not known here, so a dividend `a` that may be one becomes
/// `CASE WHEN FALSE THEN floor(a) ELSE a END`: always `a`, but typed DOUBLE for an integer while
/// DECIMAL and DOUBLE stay what they are. The engine folds the CASE away.
pub fn true_division(e: &mut Expr) {
    struct D;
    impl VisitorMut for D {
        type Break = ();
        fn post_visit_expr(&mut self, e: &mut Expr) -> ControlFlow<()> {
            divide_truly(e);
            ControlFlow::Continue(())
        }
    }
    let _ = e.visit(&mut D);
}

/// [`true_division`] for `e` itself, when it is a `/`.
pub fn divide_truly(e: &mut Expr) {
    if let Expr::BinaryOp {
        left,
        op: BinaryOperator::Divide,
        ..
    } = e
        && !keeps_fraction(left)
    {
        **left = parse(&format!(
            "CASE WHEN FALSE THEN floor({left}) ELSE {left} END"
        ))
        .expect("a printed expression parses");
    }
}

/// Whether a number is certainly not an integer type, whatever the types of its columns.
fn keeps_fraction(e: &Expr) -> bool {
    match e {
        Expr::Nested(e) | Expr::UnaryOp { expr: e, .. } => keeps_fraction(e),
        Expr::BinaryOp { op, left, right } => match op {
            BinaryOperator::Divide => keeps_fraction(left),
            BinaryOperator::Plus | BinaryOperator::Minus | BinaryOperator::Multiply => {
                keeps_fraction(left) || keeps_fraction(right)
            }
            _ => false,
        },
        Expr::Value(v) => matches!(&v.value, Value::Number(n, _) if n.contains(['.', 'e', 'E'])),
        Expr::Cast {
            kind: CastKind::Cast | CastKind::DoubleColon,
            data_type,
            ..
        } => matches!(
            data_type,
            DataType::Double(_) | DataType::DoublePrecision | DataType::Float(_) | DataType::Real
        ),
        // What `divide_truly` writes.
        Expr::Case { conditions, .. } => conditions.first().is_some_and(
            |c| matches!(&c.condition, Expr::Value(v) if v.value == Value::Boolean(false)),
        ),
        _ => false,
    }
}

/// Wrap in parentheses (keeps precedence when substituting).
pub fn nested(e: Expr) -> Expr {
    match e {
        Expr::Identifier(_)
        | Expr::CompoundIdentifier(_)
        | Expr::Value(_)
        | Expr::Nested(_)
        | Expr::Function(_) => e,
        other => Expr::Nested(Box::new(other)),
    }
}

/// A string literal (escaped by the printer).
pub fn string_literal(s: &str) -> Expr {
    Expr::Value(sqlparser::ast::Value::SingleQuotedString(s.to_string()).into())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn trailing_input_is_rejected() {
        assert!(parse("1 = 1; DROP TABLE x").is_err());
        assert!(parse("a = 1 -- comment").is_ok());
        assert!(parse("x = 1) UNION SELECT 1 --").is_err());
    }

    #[test]
    fn detects_aggregates_windows_subqueries() {
        let e = parse("SUM(orders.amount) / NULLIF(COUNT(DISTINCT customers.id), 0)").unwrap();
        assert!(has_aggregate(&e));
        assert_eq!(aggregate_calls(&e).len(), 2);
        assert!(!has_unaggregated_reference(&e));
        assert!(has_unaggregated_reference(
            &parse("SUM(orders.amount) * customers.rate").unwrap()
        ));
        assert!(has_window(&parse("SUM(x) OVER (ORDER BY d)").unwrap()));
        assert!(has_subquery(&parse("x IN (SELECT 1)").unwrap()));
        assert!(!has_aggregate(&parse("upper(name)").unwrap()));
    }

    #[test]
    fn integers_divide_truly() {
        let of = |sql: &str| {
            let mut e = parse(sql).unwrap();
            true_division(&mut e);
            let once = e.to_string();
            true_division(&mut e);
            assert_eq!(e.to_string(), once, "applied twice");
            once
        };
        let wrapped = |a: &str| format!("CASE WHEN false THEN FLOOR({a}) ELSE {a} END");
        assert_eq!(of("a / b"), format!("{} / b", wrapped("a")));
        assert_eq!(of("a / b / c"), format!("{} / b / c", wrapped("a")));
        assert_eq!(
            of("(a / b + 1) / c"),
            format!("({} / b + 1) / c", wrapped("a"))
        );
        assert_eq!(
            of("SUM(a / b) / COUNT(*)"),
            format!(
                "{} / COUNT(*)",
                wrapped(&format!("SUM({} / b)", wrapped("a")))
            )
        );
        for same in ["1.0 * a / b", "CAST(a AS DOUBLE) / b", "a * b", "a % b"] {
            assert_eq!(of(same), same);
        }
    }

    #[test]
    fn rewrite_qualifies_and_quotes() {
        let mut e = parse("Region = 'it''s'").unwrap();
        rewrite_references(&mut e, &mut |p| Ok(column("customers", &p[0]))).unwrap();
        assert_eq!(e.to_string(), "\"customers\".\"region\" = 'it''s'");
    }
}
