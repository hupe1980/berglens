//! Turning query filters into an Iceberg predicate, so planning skips files and row groups that
//! cannot match.
//!
//! User filters are converted only for tables without restrictions: on a restricted table they must
//! never run before the row filter and the masks (see [`crate::scan`]). The conversion is deliberately
//! narrow — a column compared with a literal of *exactly* the column's type, `IN`, `IS [NOT] NULL`,
//! `LIKE 'prefix%'`, combined with `AND`, `OR`, `NOT` — and everything else is left alone.
//! Pushed filters are reported `Inexact`: DataFusion still evaluates every one of them above the
//! scan, so pruning can only ever skip data that would have been discarded anyway.

use arrow::datatypes::{DataType, Schema, TimeUnit};
use datafusion::common::ScalarValue;
use datafusion::logical_expr::{BinaryExpr, Expr, Operator, expr::InList, expr::Like};
use iceberg::expr::{Predicate, PredicateOperator as Op, Reference};
use iceberg::spec::{Datum, Literal, Type};
use serde_json::{Value, json};

/// The Iceberg predicate for one filter, or `None` when it is not safely convertible.
pub fn to_predicate(e: &Expr, schema: &Schema) -> Option<Predicate> {
    match e {
        Expr::BinaryExpr(BinaryExpr { left, op, right }) => match op {
            Operator::And => Some(to_predicate(left, schema)?.and(to_predicate(right, schema)?)),
            Operator::Or => Some(to_predicate(left, schema)?.or(to_predicate(right, schema)?)),
            _ => compare(left, *op, right, schema)
                .or_else(|| compare(right, flip(*op)?, left, schema)),
        },
        Expr::Not(inner) => Some(to_predicate(inner, schema)?.negate()),
        Expr::IsNull(c) => Some(Reference::new(column(c, schema)?.0).is_null()),
        Expr::IsNotNull(c) => Some(Reference::new(column(c, schema)?.0).is_not_null()),
        Expr::InList(InList {
            expr,
            list,
            negated,
        }) => {
            let (name, ty) = column(expr, schema)?;
            let values = list
                .iter()
                .map(|v| datum(literal(v)?, ty))
                .collect::<Option<Vec<_>>>()?;
            let r = Reference::new(name);
            Some(if *negated {
                r.is_not_in(values)
            } else {
                r.is_in(values)
            })
        }
        Expr::Like(Like {
            negated: false,
            expr,
            pattern,
            escape_char: None,
            case_insensitive: false,
        }) => {
            let (name, ty) = column(expr, schema)?;
            if !is_string(ty) {
                return None;
            }
            let p = match literal(pattern)? {
                ScalarValue::Utf8(Some(s))
                | ScalarValue::LargeUtf8(Some(s))
                | ScalarValue::Utf8View(Some(s)) => s,
                _ => return None,
            };
            let prefix = p.strip_suffix('%')?;
            if prefix.is_empty() || prefix.contains(['%', '_', '\\']) {
                return None;
            }
            Some(Reference::new(name).starts_with(Datum::string(prefix)))
        }
        _ => None,
    }
}

fn compare(col: &Expr, op: Operator, lit: &Expr, schema: &Schema) -> Option<Predicate> {
    let (name, ty) = column(col, schema)?;
    let d = datum(literal(lit)?, ty)?;
    let r = Reference::new(name);
    Some(match op {
        Operator::Eq => r.equal_to(d),
        Operator::NotEq => r.not_equal_to(d),
        Operator::Lt => r.less_than(d),
        Operator::LtEq => r.less_than_or_equal_to(d),
        Operator::Gt => r.greater_than(d),
        Operator::GtEq => r.greater_than_or_equal_to(d),
        _ => return None,
    })
}

/// The predicate as the REST specification writes it in a plan request, in the `term`/`value` form
/// that catalogs of every version read. `None` when a part of it has no such form.
pub fn to_rest(p: &Predicate) -> Option<Value> {
    let value = |d: &Datum| {
        Literal::Primitive(d.literal().clone())
            .try_into_json(&Type::Primitive(d.data_type().clone()))
            .ok()
    };
    Some(match p {
        Predicate::AlwaysTrue => json!(true),
        Predicate::AlwaysFalse => json!(false),
        Predicate::And(e) => {
            let [l, r] = e.inputs();
            json!({"type": "and", "left": to_rest(l)?, "right": to_rest(r)?})
        }
        Predicate::Or(e) => {
            let [l, r] = e.inputs();
            json!({"type": "or", "left": to_rest(l)?, "right": to_rest(r)?})
        }
        Predicate::Not(e) => {
            let [c] = e.inputs();
            json!({"type": "not", "child": to_rest(c)?})
        }
        Predicate::Unary(e) => json!({"type": op_name(e.op())?, "term": e.term().name()}),
        Predicate::Binary(e) => {
            json!({"type": op_name(e.op())?, "term": e.term().name(), "value": value(e.literal())?})
        }
        Predicate::Set(e) => {
            let values = e.literals().iter().map(value).collect::<Option<Vec<_>>>()?;
            json!({"type": op_name(e.op())?, "term": e.term().name(), "values": values})
        }
    })
}

fn op_name(op: Op) -> Option<&'static str> {
    Some(match op {
        Op::IsNull => "is-null",
        Op::NotNull => "not-null",
        Op::LessThan => "lt",
        Op::LessThanOrEq => "lt-eq",
        Op::GreaterThan => "gt",
        Op::GreaterThanOrEq => "gt-eq",
        Op::Eq => "eq",
        Op::NotEq => "not-eq",
        Op::StartsWith => "starts-with",
        Op::NotStartsWith => "not-starts-with",
        Op::In => "in",
        Op::NotIn => "not-in",
        _ => return None,
    })
}

/// `5 < x` is `x > 5`.
fn flip(op: Operator) -> Option<Operator> {
    Some(match op {
        Operator::Eq | Operator::NotEq => op,
        Operator::Lt => Operator::Gt,
        Operator::LtEq => Operator::GtEq,
        Operator::Gt => Operator::Lt,
        Operator::GtEq => Operator::LtEq,
        _ => return None,
    })
}

/// A top-level column of the scanned table, with its type.
fn column<'a>(e: &Expr, schema: &'a Schema) -> Option<(String, &'a DataType)> {
    let Expr::Column(c) = e else { return None };
    let f = schema.field_with_name(&c.name).ok()?;
    // Iceberg predicates bind to primitive fields only.
    (!f.data_type().is_nested()).then(|| (c.name.clone(), f.data_type()))
}

fn literal(e: &Expr) -> Option<&ScalarValue> {
    match e {
        Expr::Literal(v, _) => Some(v),
        _ => None,
    }
}

fn is_string(t: &DataType) -> bool {
    matches!(t, DataType::Utf8 | DataType::LargeUtf8 | DataType::Utf8View)
}

/// The Iceberg value for a literal whose type is exactly the column's type; `None` otherwise
/// (including NULL, floating point — NaN ordering — and decimals).
fn datum(v: &ScalarValue, ty: &DataType) -> Option<Datum> {
    Some(match (v, ty) {
        (ScalarValue::Int32(Some(i)), DataType::Int32) => Datum::int(*i),
        (ScalarValue::Int64(Some(i)), DataType::Int64) => Datum::long(*i),
        (ScalarValue::Boolean(Some(b)), DataType::Boolean) => Datum::bool(*b),
        (ScalarValue::Date32(Some(d)), DataType::Date32) => Datum::date(*d),
        (
            ScalarValue::Utf8(Some(s))
            | ScalarValue::LargeUtf8(Some(s))
            | ScalarValue::Utf8View(Some(s)),
            t,
        ) if is_string(t) => Datum::string(s),
        (
            ScalarValue::TimestampMicrosecond(Some(t), None),
            DataType::Timestamp(TimeUnit::Microsecond, None),
        ) => Datum::timestamp_micros(*t),
        (
            ScalarValue::TimestampMicrosecond(Some(t), Some(a)),
            DataType::Timestamp(TimeUnit::Microsecond, Some(b)),
        ) if a == b => Datum::timestamptz_micros(*t),
        _ => return None,
    })
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::sync::Arc;

    use arrow::datatypes::Field;
    use datafusion::prelude::{col, lit};

    fn schema() -> Schema {
        Schema::new(vec![
            Field::new("id", DataType::Int64, false),
            Field::new("n", DataType::Int32, true),
            Field::new("kind", DataType::Utf8, true),
            Field::new("amount", DataType::Float64, true),
            Field::new(
                "tags",
                DataType::List(Arc::new(Field::new("item", DataType::Utf8, true))),
                true,
            ),
            Field::new(
                "s",
                DataType::Struct(vec![Field::new("x", DataType::Int32, true)].into()),
                true,
            ),
        ])
    }

    #[test]
    fn exact_types_convert() {
        let s = schema();
        for e in [
            col("id").gt(lit(3i64)),
            lit(3i64).lt(col("id")),
            col("kind").eq(lit("a")).or(col("id").is_null()),
            col("id").in_list(vec![lit(1i64), lit(2i64)], true),
            col("kind").like(lit("ab%")),
            !(col("n").eq(lit(1i32))),
        ] {
            assert!(to_predicate(&e, &s).is_some(), "{e}");
        }
    }

    #[test]
    fn plan_requests_carry_the_filter_as_the_specification_writes_it() {
        let e = col("id")
            .gt(lit(3i64))
            .and(col("kind").in_list(vec![lit("a")], false));
        assert_eq!(
            to_rest(&to_predicate(&e, &schema()).unwrap()).unwrap(),
            json!({
                "type": "and",
                "left": {"type": "gt", "term": "id", "value": 3},
                "right": {"type": "in", "term": "kind", "values": ["a"]},
            })
        );
    }

    #[test]
    fn everything_else_stays_above_the_scan() {
        let s = schema();
        for e in [
            col("id").gt(lit(3i32)),                              // type differs
            col("amount").gt(lit(1.0)),                           // floating point
            col("id").eq(lit(ScalarValue::Int64(None))),          // NULL literal
            col("kind").like(lit("a_c%")),                        // wildcard inside
            col("kind").ilike(lit("ab%")),                        // case-insensitive
            col("id").eq(col("n")),                               // column vs column
            col("kind").eq(lit("a")).and(col("id").eq(col("n"))), // one side not convertible
            col("missing").eq(lit(1i64)),
            col("tags").is_not_null(), // nested: no Iceberg accessor
            col("s").is_null(),
        ] {
            assert!(to_predicate(&e, &s).is_none(), "{e}");
        }
    }
}
