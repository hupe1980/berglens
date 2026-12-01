//! The required row filter as a DataFusion expression over the table's raw (unmasked) columns.
//!
//! Iceberg predicates never produce NULL; SQL comparisons do. The expression is wrapped in
//! `IS TRUE`, so a row whose comparison is NULL is discarded — never kept. Discarding more than
//! the catalog intended can hide a row; keeping one it excluded would disclose it.

use arrow::datatypes::{DataType, Schema as ArrowSchema};
use datafusion::common::Column;
use datafusion::logical_expr::{Expr, lit};
use datafusion::scalar::ScalarValue;
use serde_json::Value;

use super::{CompareOp, FieldRef, FilterExpr, UnaryOp};

/// Build the filter expression; `schema` is the Arrow schema of the raw batch.
pub fn to_expr(f: &FilterExpr, schema: &ArrowSchema) -> Result<Expr, String> {
    Ok(build(f, schema)?.is_true())
}

fn build(f: &FilterExpr, schema: &ArrowSchema) -> Result<Expr, String> {
    Ok(match f {
        FilterExpr::Bool(b) => lit(*b),
        FilterExpr::And(a, b) => build(a, schema)?.and(build(b, schema)?),
        FilterExpr::Or(a, b) => build(a, schema)?.or(build(b, schema)?),
        FilterExpr::Not(a) => Expr::Not(Box::new(build(a, schema)?.is_true())),
        FilterExpr::Unary(op, r) => {
            let (c, _) = column(r, schema)?;
            match op {
                UnaryOp::IsNull => c.is_null(),
                UnaryOp::NotNull => c.is_not_null(),
                UnaryOp::IsNan => datafusion::functions::math::expr_fn::isnan(c),
                UnaryOp::NotNan => {
                    Expr::Not(Box::new(datafusion::functions::math::expr_fn::isnan(c)))
                }
            }
        }
        FilterExpr::Compare(op, r, v) => {
            let (c, dt) = column(r, schema)?;
            let l = literal(v, &dt)?;
            match op {
                CompareOp::Lt => c.lt(l),
                CompareOp::LtEq => c.lt_eq(l),
                CompareOp::Gt => c.gt(l),
                CompareOp::GtEq => c.gt_eq(l),
                CompareOp::Eq => c.eq(l),
                CompareOp::NotEq => c.not_eq(l),
                CompareOp::StartsWith => datafusion::functions::string::expr_fn::starts_with(c, l),
                CompareOp::NotStartsWith => Expr::Not(Box::new(
                    datafusion::functions::string::expr_fn::starts_with(c, l),
                )),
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
            c.in_list(list, *negated)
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
    // Cast eagerly so a literal that does not fit fails here, not row by row.
    let cast = scalar.cast_to(dt).map_err(|_| bad())?;
    Ok(Expr::Literal(cast, None))
}
