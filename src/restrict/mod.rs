//! The catalog's read restrictions: parsed strictly, validated against the table schema, and
//! enforced by [`crate::scan`] before any user expression sees a value.
//!
//! The Iceberg REST specification (`ReadRestrictions`, Iceberg 1.12) says a reader that cannot
//! apply a returned restriction in full must fail the query, and must not return raw, partial
//! or empty results. Everything here follows from that sentence: every shape the specification
//! forbids, and every shape berglens cannot evaluate, is an error.

pub mod actions;
pub mod predicate;

use std::collections::{HashMap, HashSet};

use iceberg::spec::{NestedFieldRef, Schema, Type};
use serde_json::Value;

pub use actions::Action;

/// A field addressed by id, with its path of names from the schema's own nesting.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct FieldRef {
    /// Iceberg field id.
    pub id: i32,
    /// Names from the top-level column down. Never derived by splitting a dotted name: a
    /// top-level column may itself be called `a.b`.
    pub path: Vec<String>,
}

impl FieldRef {
    /// Dotted display name.
    pub fn display(&self) -> String {
        self.path.join(".")
    }
}

/// The required row filter, as a tree berglens evaluates.
#[derive(Debug, Clone, PartialEq)]
pub enum FilterExpr {
    /// Constant.
    Bool(bool),
    /// Both.
    And(Box<FilterExpr>, Box<FilterExpr>),
    /// Either.
    Or(Box<FilterExpr>, Box<FilterExpr>),
    /// Negation.
    Not(Box<FilterExpr>),
    /// `is-null`, `not-null`, `is-nan`, `not-nan`.
    Unary(UnaryOp, FieldRef),
    /// Comparison with a literal.
    Compare(CompareOp, FieldRef, Value),
    /// `in` / `not-in`.
    Set {
        /// Negated.
        negated: bool,
        /// Field.
        field: FieldRef,
        /// Literals.
        values: Vec<Value>,
    },
}

/// Unary predicate kinds.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum UnaryOp {
    /// `is-null`
    IsNull,
    /// `not-null`
    NotNull,
    /// `is-nan`
    IsNan,
    /// `not-nan`
    NotNan,
}

/// Comparison kinds.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum CompareOp {
    /// `lt`
    Lt,
    /// `lt-eq`
    LtEq,
    /// `gt`
    Gt,
    /// `gt-eq`
    GtEq,
    /// `eq`
    Eq,
    /// `not-eq`
    NotEq,
    /// `starts-with`
    StartsWith,
    /// `not-starts-with`
    NotStartsWith,
}

impl CompareOp {
    fn flipped(self) -> Self {
        match self {
            Self::Lt => Self::Gt,
            Self::LtEq => Self::GtEq,
            Self::Gt => Self::Lt,
            Self::GtEq => Self::LtEq,
            other => other,
        }
    }
}

/// One required column projection.
#[derive(Debug, Clone, PartialEq)]
pub struct Projection {
    /// The projected field.
    pub field: FieldRef,
    /// What to do with its values.
    pub action: Action,
}

/// Validated restrictions for one table and one caller.
#[derive(Debug, Clone, PartialEq, Default)]
pub struct ReadRestrictions {
    /// Rows the caller may see; `None` = all.
    pub row_filter: Option<FilterExpr>,
    /// Columns to transform.
    pub projections: Vec<Projection>,
}

/// What a caller is told about the restrictions applied: never filter literals.
#[derive(Debug, Clone, Default, serde::Serialize, PartialEq, Eq)]
pub struct RestrictionSummary {
    /// Columns the row filter references; empty with `row_filter` true means a constant filter.
    pub row_filter_columns: Vec<String>,
    /// Whether a row filter applied.
    pub row_filter: bool,
    /// `(column, action)` for each projection.
    pub masks: Vec<(String, String)>,
}

impl ReadRestrictions {
    /// Whether anything is restricted.
    pub fn is_empty(&self) -> bool {
        self.row_filter.is_none() && self.projections.is_empty()
    }

    /// The fields the row filter reads.
    pub fn row_filter_fields(&self) -> Vec<&FieldRef> {
        let mut out = Vec::new();
        if let Some(f) = &self.row_filter {
            collect_fields(f, &mut out);
        }
        out
    }

    /// Parse the `read-restrictions` JSON of a `loadTable` response and validate it against
    /// `schema`. Any shape the specification forbids or berglens cannot apply is an `Err`
    /// naming the reason.
    pub fn parse(raw: &Value, schema: &Schema) -> Result<Self, String> {
        let obj = match raw {
            Value::Null => return Ok(Self::default()),
            Value::Object(o) => o,
            _ => return Err("read-restrictions is not an object".into()),
        };
        for k in obj.keys() {
            if k != "required-column-projections" && k != "required-row-filter" {
                return Err(format!("unknown restriction {k:?}"));
            }
        }
        let fields = FieldIndex::new(schema);
        let row_filter = match obj.get("required-row-filter") {
            None | Some(Value::Null) => None,
            Some(v) => match parse_predicate(v, &fields)? {
                FilterExpr::Bool(true) => None,
                f => Some(f),
            },
        };
        let mut projections = Vec::new();
        let mut seen = HashSet::new();
        match obj.get("required-column-projections") {
            None | Some(Value::Null) => {}
            Some(Value::Array(items)) => {
                for item in items {
                    let p = parse_projection(item, &fields)?;
                    if !seen.insert(p.field.id) {
                        return Err(format!(
                            "field id {} is projected more than once",
                            p.field.id
                        ));
                    }
                    projections.push(p);
                }
            }
            Some(_) => return Err("required-column-projections is not a list".into()),
        }
        for p in &projections {
            if let Some(a) = fields.ancestors(p.field.id).find(|a| seen.contains(a)) {
                return Err(format!(
                    "field id {} and its ancestor {a} are both projected",
                    p.field.id
                ));
            }
        }
        Ok(Self {
            row_filter,
            projections,
        })
    }

    /// The caller-facing summary.
    pub fn summary(&self) -> RestrictionSummary {
        let mut cols: Vec<String> = self
            .row_filter_fields()
            .into_iter()
            .map(FieldRef::display)
            .collect();
        cols.sort();
        cols.dedup();
        RestrictionSummary {
            row_filter: self.row_filter.is_some(),
            row_filter_columns: cols,
            masks: self
                .projections
                .iter()
                .map(|p| (p.field.display(), p.action.as_str().to_string()))
                .collect(),
        }
    }
}

fn collect_fields<'a>(f: &'a FilterExpr, out: &mut Vec<&'a FieldRef>) {
    match f {
        FilterExpr::Bool(_) => {}
        FilterExpr::And(a, b) | FilterExpr::Or(a, b) => {
            collect_fields(a, out);
            collect_fields(b, out);
        }
        FilterExpr::Not(a) => collect_fields(a, out),
        FilterExpr::Unary(_, r)
        | FilterExpr::Compare(_, r, _)
        | FilterExpr::Set { field: r, .. } => out.push(r),
    }
}

/// Every field of a schema, by id, with its path, parent and container kind.
struct FieldIndex {
    by_id: HashMap<i32, Entry>,
    by_name: HashMap<String, i32>,
}

struct Entry {
    field: NestedFieldRef,
    path: Vec<String>,
    parent: Option<i32>,
    /// Inside a list element or map key/value somewhere above.
    in_collection: bool,
    is_map_key: bool,
}

impl FieldIndex {
    fn new(schema: &Schema) -> Self {
        let mut idx = Self {
            by_id: HashMap::new(),
            by_name: HashMap::new(),
        };
        for f in schema.as_struct().fields() {
            idx.add(f, vec![], None, false, false);
        }
        idx
    }

    fn add(
        &mut self,
        f: &NestedFieldRef,
        prefix: Vec<String>,
        parent: Option<i32>,
        in_coll: bool,
        is_key: bool,
    ) {
        let mut path = prefix;
        path.push(f.name.clone());
        if parent.is_none() {
            self.by_name.insert(f.name.clone(), f.id);
        }
        self.by_id.insert(
            f.id,
            Entry {
                field: f.clone(),
                path: path.clone(),
                parent,
                in_collection: in_coll,
                is_map_key: is_key,
            },
        );
        match f.field_type.as_ref() {
            Type::Struct(s) => {
                for c in s.fields() {
                    self.add(c, path.clone(), Some(f.id), in_coll, false);
                }
            }
            Type::List(l) => self.add(&l.element_field, path.clone(), Some(f.id), true, false),
            Type::Map(m) => {
                self.add(&m.key_field, path.clone(), Some(f.id), true, true);
                self.add(&m.value_field, path.clone(), Some(f.id), true, false);
            }
            Type::Primitive(_) | Type::Variant(_) => {}
        }
    }

    fn get(&self, id: i32) -> Result<&Entry, String> {
        self.by_id
            .get(&id)
            .ok_or_else(|| format!("field id {id} is not in the table schema"))
    }

    fn ancestors(&self, id: i32) -> impl Iterator<Item = i32> + '_ {
        std::iter::successors(self.by_id.get(&id).and_then(|e| e.parent), |p| {
            self.by_id.get(p).and_then(|e| e.parent)
        })
    }

    fn reference(&self, id: i32) -> Result<FieldRef, String> {
        let e = self.get(id)?;
        if e.in_collection {
            return Err(format!(
                "the row filter references field id {id} inside a list or map, which berglens cannot evaluate"
            ));
        }
        Ok(FieldRef {
            id,
            path: e.path.clone(),
        })
    }
}

fn parse_projection(v: &Value, fields: &FieldIndex) -> Result<Projection, String> {
    let o = v
        .as_object()
        .ok_or("a column projection is not an object")?;
    for k in o.keys() {
        if k != "action" && k != "field-id" {
            return Err(format!("unknown key {k:?} in a column projection"));
        }
    }
    let id = o
        .get("field-id")
        .and_then(field_id)
        .ok_or("a column projection has no integer field-id")?;
    let name = o
        .get("action")
        .and_then(Value::as_str)
        .ok_or("a column projection has no action")?;
    let action = Action::parse(name).ok_or_else(|| format!("unknown action {name:?}"))?;
    let e = fields.get(id)?;
    if e.is_map_key {
        return Err(format!(
            "field id {id} is a map key; projecting map keys is forbidden"
        ));
    }
    if e.in_collection {
        return Err(format!(
            "field id {id} is inside a list or map; berglens cannot apply {name} there"
        ));
    }
    if action == Action::ReplaceWithNull && e.field.required {
        return Err(format!("replace-with-null on required field id {id}"));
    }
    if !action.applies_to(&e.field.field_type) {
        return Err(format!(
            "{name} does not apply to field id {id} of type {}",
            e.field.field_type
        ));
    }
    Ok(Projection {
        field: FieldRef {
            id,
            path: e.path.clone(),
        },
        action,
    })
}

fn parse_predicate(v: &Value, fields: &FieldIndex) -> Result<FilterExpr, String> {
    let o = match v {
        Value::Bool(b) => return Ok(FilterExpr::Bool(*b)),
        Value::Object(o) => o,
        other => return Err(format!("row filter element {other} is not a predicate")),
    };
    let ty = o
        .get("type")
        .and_then(Value::as_str)
        .ok_or("row filter predicate has no type")?;
    let sub = |k: &str| -> Result<FilterExpr, String> {
        parse_predicate(
            o.get(k)
                .ok_or_else(|| format!("{ty} predicate has no {k}"))?,
            fields,
        )
    };
    Ok(match ty {
        "true" => FilterExpr::Bool(true),
        "false" => FilterExpr::Bool(false),
        "and" => FilterExpr::And(Box::new(sub("left")?), Box::new(sub("right")?)),
        "or" => FilterExpr::Or(Box::new(sub("left")?), Box::new(sub("right")?)),
        "not" => FilterExpr::Not(Box::new(sub("child")?)),
        "is-null" | "not-null" | "is-nan" | "not-nan" => {
            let op = match ty {
                "is-null" => UnaryOp::IsNull,
                "not-null" => UnaryOp::NotNull,
                "is-nan" => UnaryOp::IsNan,
                _ => UnaryOp::NotNan,
            };
            let operand = o
                .get("child")
                .or_else(|| o.get("term"))
                .ok_or("unary predicate has no child")?;
            FilterExpr::Unary(op, reference(operand, fields)?)
        }
        "lt" | "lt-eq" | "gt" | "gt-eq" | "eq" | "not-eq" | "starts-with" | "not-starts-with" => {
            let op = match ty {
                "lt" => CompareOp::Lt,
                "lt-eq" => CompareOp::LtEq,
                "gt" => CompareOp::Gt,
                "gt-eq" => CompareOp::GtEq,
                "eq" => CompareOp::Eq,
                "not-eq" => CompareOp::NotEq,
                "starts-with" => CompareOp::StartsWith,
                _ => CompareOp::NotStartsWith,
            };
            match (o.get("left"), o.get("right"), o.get("term"), o.get("value")) {
                // Current form: only an object of type reference is a field; a bare string is a
                // string literal.
                (Some(l), Some(r), None, None) => match (is_reference(l), is_reference(r)) {
                    (true, false) => FilterExpr::Compare(op, reference(l, fields)?, literal(r)?),
                    (false, true)
                        if !matches!(op, CompareOp::StartsWith | CompareOp::NotStartsWith) =>
                    {
                        FilterExpr::Compare(op.flipped(), reference(r, fields)?, literal(l)?)
                    }
                    _ => {
                        return Err(format!(
                            "{ty} predicate must compare one field with one literal"
                        ));
                    }
                },
                // Deprecated form: `term` is the field (a bare string is a column name).
                (None, None, Some(t), Some(v)) => {
                    FilterExpr::Compare(op, reference(t, fields)?, literal(v)?)
                }
                _ => return Err(format!("{ty} predicate needs left/right or term/value")),
            }
        }
        "in" | "not-in" => {
            let operand = o
                .get("child")
                .or_else(|| o.get("term"))
                .ok_or("set predicate has no child")?;
            let values = o
                .get("values")
                .and_then(Value::as_array)
                .ok_or("set predicate has no values")?
                .iter()
                .map(literal)
                .collect::<Result<Vec<_>, _>>()?;
            FilterExpr::Set {
                negated: ty == "not-in",
                field: reference(operand, fields)?,
                values,
            }
        }
        other => return Err(format!("unknown row filter expression type {other:?}")),
    })
}

fn is_reference(v: &Value) -> bool {
    match v {
        Value::Object(o) => matches!(
            o.get("type").and_then(Value::as_str),
            Some("reference" | "transform" | "apply")
        ),
        _ => false,
    }
}

/// A field id: a 32-bit integer, never a larger one cut down to another field's.
fn field_id(v: &Value) -> Option<i32> {
    v.as_i64()?.try_into().ok()
}

fn reference(v: &Value, fields: &FieldIndex) -> Result<FieldRef, String> {
    match v {
        // Deprecated string term: a top-level column name.
        Value::String(name) => resolve_name(name, fields),
        Value::Object(o) => match o.get("type").and_then(Value::as_str) {
            Some("reference") => {
                if let Some(id) = o.get("id") {
                    fields.reference(field_id(id).ok_or("a reference id is not a field id")?)
                } else if let Some(name) = o.get("name").and_then(Value::as_str) {
                    resolve_name(name, fields)
                } else {
                    Err("reference has neither id nor name".into())
                }
            }
            Some(t @ ("transform" | "apply")) => Err(format!(
                "row filter uses a {t} term, which berglens cannot evaluate"
            )),
            _ => Err(format!("{v} is not a field reference")),
        },
        _ => Err(format!("{v} is not a field reference")),
    }
}

fn resolve_name(name: &str, fields: &FieldIndex) -> Result<FieldRef, String> {
    let id = fields
        .by_name
        .get(name)
        .copied()
        .ok_or_else(|| format!("row filter references unknown column {name:?}"))?;
    fields.reference(id)
}

fn literal(v: &Value) -> Result<Value, String> {
    match v {
        Value::Object(o) if o.get("type").and_then(Value::as_str) == Some("literal") => o
            .get("value")
            .cloned()
            .ok_or_else(|| "literal has no value".into()),
        Value::Object(_) | Value::Array(_) => Err(format!("{v} is not a literal")),
        other => Ok(other.clone()),
    }
}

#[cfg(test)]
mod tests {
    use std::sync::Arc;

    use iceberg::spec::{ListType, MapType, NestedField, PrimitiveType, StructType};
    use serde_json::json;

    use super::*;

    fn schema() -> Schema {
        Schema::builder()
            .with_fields(vec![
                Arc::new(NestedField::required(
                    1,
                    "id",
                    Type::Primitive(PrimitiveType::Long),
                )),
                Arc::new(NestedField::optional(
                    2,
                    "email",
                    Type::Primitive(PrimitiveType::String),
                )),
                Arc::new(NestedField::optional(
                    3,
                    "region",
                    Type::Primitive(PrimitiveType::String),
                )),
                Arc::new(NestedField::optional(
                    4,
                    "tags",
                    Type::Map(MapType::new(
                        Arc::new(NestedField::map_key_element(
                            5,
                            Type::Primitive(PrimitiveType::String),
                        )),
                        Arc::new(NestedField::map_value_element(
                            6,
                            Type::Primitive(PrimitiveType::String),
                            false,
                        )),
                    )),
                )),
                Arc::new(NestedField::optional(
                    7,
                    "user",
                    Type::Struct(StructType::new(vec![Arc::new(NestedField::optional(
                        8,
                        "ssn",
                        Type::Primitive(PrimitiveType::String),
                    ))])),
                )),
                Arc::new(NestedField::optional(
                    9,
                    "list",
                    Type::List(ListType::new(Arc::new(NestedField::list_element(
                        10,
                        Type::Primitive(PrimitiveType::Int),
                        false,
                    )))),
                )),
            ])
            .build()
            .unwrap()
    }

    fn proj(id: i32, action: &str) -> Value {
        json!({"field-id": id, "action": action})
    }

    #[test]
    fn the_eight_unappliable_shapes_fail() {
        let s = schema();
        let cases = [
            json!({"required-column-projections": [proj(2, "rot13")]}),
            json!({"required-row-filter": {"type": "regex", "left": {"type": "reference", "id": 3}, "right": "x"}}),
            json!({"required-column-projections": [proj(99, "mask-alphanum")]}),
            json!({"required-column-projections": [proj(2, "mask-alphanum"), proj(2, "show-last-4")]}),
            json!({"required-column-projections": [proj(5, "mask-to-fixed-value")]}),
            json!({"required-column-projections": [proj(7, "replace-with-null"), proj(8, "mask-alphanum")]}),
            json!({"required-column-projections": [proj(1, "replace-with-null")]}),
            json!({"required-column-projections": [proj(1, "mask-alphanum")]}),
        ];
        for c in cases {
            assert!(ReadRestrictions::parse(&c, &s).is_err(), "accepted {c}");
        }
    }

    #[test]
    fn unknown_top_level_key_fails() {
        assert!(ReadRestrictions::parse(&json!({"required-row-limit": 5}), &schema()).is_err());
    }

    #[test]
    fn nested_field_path_comes_from_nesting_not_the_dotted_name() {
        let r = ReadRestrictions::parse(
            &json!({"required-column-projections": [proj(8, "mask-alphanum")]}),
            &schema(),
        )
        .unwrap();
        assert_eq!(r.projections[0].field.path, vec!["user", "ssn"]);
    }

    #[test]
    fn filter_parses_both_spellings_and_summarises_without_literals() {
        let r = ReadRestrictions::parse(
            &json!({"required-row-filter": {"type": "and",
                "left": {"type": "eq", "left": {"type": "reference", "id": 3}, "right": "EU-SECRET"},
                "right": {"type": "not-null", "term": "email"}}}),
            &schema(),
        )
        .unwrap();
        let s = r.summary();
        assert_eq!(s.row_filter_columns, vec!["email", "region"]);
        assert!(!format!("{s:?}").contains("EU-SECRET"));
    }

    #[test]
    fn filter_on_list_element_or_transform_fails() {
        let s = schema();
        assert!(ReadRestrictions::parse(&json!({"required-row-filter": {"type": "eq", "left": {"type": "reference", "id": 10}, "right": 1}}), &s).is_err());
        assert!(ReadRestrictions::parse(&json!({"required-row-filter": {"type": "eq", "term": {"type": "transform", "transform": "day", "term": "region"}, "value": 1}}), &s).is_err());
    }

    #[test]
    fn always_true_filter_is_no_filter() {
        assert!(
            ReadRestrictions::parse(&json!({"required-row-filter": true}), &schema())
                .unwrap()
                .is_empty()
        );
        assert!(
            ReadRestrictions::parse(&json!({"required-row-filter": false}), &schema())
                .unwrap()
                .row_filter
                .is_some()
        );
    }
}
