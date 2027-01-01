//! The required row filter as DataFusion expressions over the table's raw (unmasked) columns.
//!
//! Iceberg predicates are two-valued: they never produce NULL. A comparison with a NULL value is
//! false, and the negative forms (`not-eq`, `not-in`, `not-starts-with`, `not-nan`) are true for
//! it, as in Iceberg's reference implementation. SQL would make both NULL, so every leaf says
//! what NULL means, and `not` is pushed down to the leaves first: `not(lt(x, 5))` is `x >= 5`.

use arrow::datatypes::{DataType, Schema as ArrowSchema};
use datafusion::common::Column;
use datafusion::functions::math::expr_fn::isnan;
use datafusion::functions::string::expr_fn::starts_with;
use datafusion::logical_expr::{Expr, lit};
use datafusion::scalar::ScalarValue;
use serde_json::Value;

use super::{CompareOp, FieldRef, FilterExpr, UnaryOp};

/// The filter as Iceberg evaluates it; `schema` is the Arrow schema of the raw batch.
pub fn to_expr(f: &FilterExpr, schema: &ArrowSchema) -> Result<Expr, String> {
    Ok(match positive(f) {
        FilterExpr::And(a, b) => to_expr(&a, schema)?.and(to_expr(&b, schema)?),
        FilterExpr::Or(a, b) => to_expr(&a, schema)?.or(to_expr(&b, schema)?),
        leaf => {
            let (e, null_passes) = leaf_expr(&leaf, schema)?;
            if null_passes {
                e.is_not_false()
            } else {
                e.is_true()
            }
        }
    })
}

/// The parts of the filter that hold for no row with a NULL in their columns, as plain SQL
/// comparisons: every row the filter keeps satisfies all of them, so files and row groups may be
/// skipped on them.
pub fn prunable(f: &FilterExpr, schema: &ArrowSchema) -> Vec<Expr> {
    match positive(f) {
        FilterExpr::And(a, b) => {
            let mut v = prunable(&a, schema);
            v.extend(prunable(&b, schema));
            v
        }
        f => plain(&f, schema).into_iter().collect(),
    }
}

fn plain(f: &FilterExpr, schema: &ArrowSchema) -> Option<Expr> {
    match positive(f) {
        FilterExpr::And(a, b) => Some(plain(&a, schema)?.and(plain(&b, schema)?)),
        FilterExpr::Or(a, b) => Some(plain(&a, schema)?.or(plain(&b, schema)?)),
        leaf => match leaf_expr(&leaf, schema).ok()? {
            (e, false) => Some(e),
            _ => None,
        },
    }
}

/// `f` without a `not` at its root.
fn positive(f: &FilterExpr) -> FilterExpr {
    match f {
        FilterExpr::Not(inner) => negate(inner),
        other => other.clone(),
    }
}

fn negate(f: &FilterExpr) -> FilterExpr {
    let not = |f: &FilterExpr| Box::new(negate(f));
    match f {
        FilterExpr::Bool(b) => FilterExpr::Bool(!b),
        FilterExpr::And(a, b) => FilterExpr::Or(not(a), not(b)),
        FilterExpr::Or(a, b) => FilterExpr::And(not(a), not(b)),
        FilterExpr::Not(a) => positive(a),
        FilterExpr::Unary(op, r) => FilterExpr::Unary(
            match op {
                UnaryOp::IsNull => UnaryOp::NotNull,
                UnaryOp::NotNull => UnaryOp::IsNull,
                UnaryOp::IsNan => UnaryOp::NotNan,
                UnaryOp::NotNan => UnaryOp::IsNan,
            },
            r.clone(),
        ),
        FilterExpr::Compare(op, r, v) => FilterExpr::Compare(
            match op {
                CompareOp::Lt => CompareOp::GtEq,
                CompareOp::LtEq => CompareOp::Gt,
                CompareOp::Gt => CompareOp::LtEq,
                CompareOp::GtEq => CompareOp::Lt,
                CompareOp::Eq => CompareOp::NotEq,
                CompareOp::NotEq => CompareOp::Eq,
                CompareOp::StartsWith => CompareOp::NotStartsWith,
                CompareOp::NotStartsWith => CompareOp::StartsWith,
            },
            r.clone(),
            v.clone(),
        ),
        FilterExpr::Set {
            negated,
            field,
            values,
        } => FilterExpr::Set {
            negated: !negated,
            field: field.clone(),
            values: values.clone(),
        },
    }
}

/// A leaf as a SQL expression, and whether a NULL value passes it.
fn leaf_expr(f: &FilterExpr, schema: &ArrowSchema) -> Result<(Expr, bool), String> {
    Ok(match f {
        FilterExpr::Bool(b) => (lit(*b), false),
        FilterExpr::Unary(op, r) => {
            let (c, _) = column(r, schema)?;
            match op {
                UnaryOp::IsNull => (c.is_null(), false),
                UnaryOp::NotNull => (c.is_not_null(), false),
                UnaryOp::IsNan => (isnan(c), false),
                UnaryOp::NotNan => (!isnan(c), true),
            }
        }
        FilterExpr::Compare(op, r, v) => {
            let (c, dt) = column(r, schema)?;
            let l = literal(v, &dt)?;
            match op {
                CompareOp::Lt => (c.lt(l), false),
                CompareOp::LtEq => (c.lt_eq(l), false),
                CompareOp::Gt => (c.gt(l), false),
                CompareOp::GtEq => (c.gt_eq(l), false),
                CompareOp::Eq => (c.eq(l), false),
                CompareOp::NotEq => (c.not_eq(l), true),
                CompareOp::StartsWith => (starts_with(c, l), false),
                CompareOp::NotStartsWith => (!starts_with(c, l), true),
            }
        }
        FilterExpr::Set {
            negated,
            field,
            values,
        } => {
            let (c, dt) = column(field, schema)?;
            let list = values
                .iter()
                .map(|v| literal(v, &dt))
                .collect::<Result<Vec<_>, _>>()?;
            (c.in_list(list, *negated), *negated)
        }
        FilterExpr::And(..) | FilterExpr::Or(..) | FilterExpr::Not(_) => {
            return Err("a combined predicate is not a leaf".into());
        }
    })
}

/// The column (or nested struct field) a reference points at, and its Arrow type.
fn column(r: &FieldRef, schema: &ArrowSchema) -> Result<(Expr, DataType), String> {
    let (top, rest) = r.path.split_first().ok_or("empty field path")?;
    let field = schema
        .field_with_name(top)
        .map_err(|_| format!("row filter column {} is not in the scan", r.display()))?;
    let mut expr = Expr::Column(Column::new_unqualified(top));
    let mut dt = field.data_type().clone();
    for name in rest {
        let DataType::Struct(children) = &dt else {
            return Err(format!(
                "row filter path {} crosses a non-struct",
                r.display()
            ));
        };
        let child = children
            .iter()
            .find(|c| c.name() == name)
            .ok_or_else(|| format!("row filter path {} not found", r.display()))?;
        dt = child.data_type().clone();
        expr = datafusion::functions::core::expr_fn::get_field(expr, name.as_str());
    }
    Ok((expr, dt))
}

/// A literal of the column's type. Iceberg JSON literals are bare values; dates, times,
/// timestamps, decimals and UUIDs are strings, binary and fixed are hex strings.
fn literal(v: &Value, dt: &DataType) -> Result<Expr, String> {
    let bad = || format!("row filter literal {v} does not fit a {dt} column");
    let scalar = match (v, dt) {
        (Value::Null, _) => return Err("row filter compares with null".into()),
        (Value::String(s), DataType::FixedSizeBinary(16)) if s.len() == 36 => {
            let bytes = hex::decode(s.replace('-', "")).map_err(|_| bad())?;
            ScalarValue::FixedSizeBinary(16, Some(bytes))
        }
        (Value::String(s), DataType::FixedSizeBinary(n)) => {
            let bytes = hex::decode(s).map_err(|_| bad())?;
            if bytes.len() != *n as usize {
                return Err(bad());
            }
            ScalarValue::FixedSizeBinary(*n, Some(bytes))
        }
        (Value::String(s), DataType::Binary | DataType::LargeBinary | DataType::BinaryView) => {
            ScalarValue::Binary(Some(hex::decode(s).map_err(|_| bad())?))
        }
        (Value::String(s), _) => ScalarValue::Utf8(Some(s.clone())),
        (Value::Bool(b), _) => ScalarValue::Boolean(Some(*b)),
        (Value::Number(n), _) => match n.as_i64() {
            Some(i) => ScalarValue::Int64(Some(i)),
            None => ScalarValue::Float64(Some(n.as_f64().ok_or_else(bad)?)),
        },
        _ => return Err(bad()),
    };
    // A cast would round: `>= 3.5` on an integer column would let 3 through.
    let digits = match &scalar {
        ScalarValue::Float64(Some(f)) => f.to_string(),
        ScalarValue::Utf8(Some(s)) => s.clone(),
        _ => String::new(),
    };
    let fraction = digits
        .split_once('.')
        .map_or(0, |(_, f)| f.trim_end_matches('0').len());
    let fits = match dt {
        t if t.is_integer() => !matches!(scalar, ScalarValue::Float64(_)) && fraction == 0,
        DataType::Date32 => !matches!(scalar, ScalarValue::Float64(_)),
        DataType::Decimal128(_, scale) => {
            !digits.contains(['e', 'E']) && fraction <= (*scale).max(0) as usize
        }
        _ => true,
    };
    if !fits {
        return Err(bad());
    }
    // Cast eagerly so a literal that does not fit fails here, not row by row.
    let cast = scalar.cast_to(dt).map_err(|_| bad())?;
    Ok(Expr::Literal(cast, None))
}
