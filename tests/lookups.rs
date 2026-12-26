//! Many small lookups through one long-lived lens: what is remembered between them, what never
//! is, bound parameters, page-level reads and exact names.

mod support;

use std::sync::Arc;

use arrow::array::{Array, ArrayRef, AsArray, Int64Array, RecordBatch, StringArray};
use arrow::datatypes::{DataType, Field, Int64Type, Schema as ArrowSchema};
use berglens::error::Error;
use berglens::session::{Lens, QueryOutput, Statement, table_name};
use berglens::trace::Correlation;
use iceberg::spec::{NestedField, PrimitiveType, Schema, Struct, Type};
use parquet::file::properties::WriterProperties;
use serde_json::json;
use support::{Lake, Policy, fid};

async fn query(
    lens: &Lens,
    token: Option<&str>,
    s: impl Into<Statement>,
) -> Result<QueryOutput, Error> {
    let corr = Correlation::new(None, None);
    let cred = lens.identity().for_request(token, &corr).await.unwrap();
    lens.query(cred, corr, s).await
}

/// The first column of the result as integers, sorted.
fn ints(out: &QueryOutput) -> Vec<i64> {
    let mut v: Vec<i64> = out
        .batches
        .iter()
        .flat_map(|b| b.column(0).as_primitive::<Int64Type>().values().to_vec())
        .collect();
    v.sort();
    v
}

/// `(config, load)` requests since the last call.
fn requests(lake: &Lake) -> (usize, usize) {
    let r = std::mem::take(&mut lake.stub.0.lock().unwrap().recorded);
    let n = |f: &dyn Fn(&str) -> bool| r.iter().filter(|r| f(&r.path)).count();
    let counts = (n(&|p| p == "/v1/config"), n(&|p| p.contains("/tables/")));
    assert_eq!(counts.0 + counts.1, r.len(), "{r:?}");
    counts
}

const BY_ID: &str = "select id from sales.events where id = 4";

#[tokio::test]
async fn a_repeated_lookup_asks_the_catalog_once_and_reads_only_data() {
    let lake = Lake::new().await;
    let lens = Lens::new(&lake.config(None)).unwrap();
    let first = query(&lens, None, BY_ID).await.unwrap();
    assert_eq!(requests(&lake), (1, 1));
    let second = query(&lens, None, BY_ID).await.unwrap();
    assert_eq!(requests(&lake), (0, 1), "every statement loads its table");
    assert_eq!((ints(&first), ints(&second)), (vec![4], vec![4]));
    assert!(
        second.provenance.bytes() < first.provenance.bytes(),
        "{} then {} bytes",
        first.provenance.bytes(),
        second.provenance.bytes()
    );
    // A statement that names a table twice loads it once.
    let sql = "select a.id from sales.events a join sales.events b on a.id = b.id where a.id = 1";
    query(&lens, None, sql).await.unwrap();
    assert_eq!(requests(&lake), (0, 1));

    let mut cfg = lake.config(None);
    cfg.catalog.cache = 0;
    let lens = Lens::new(&cfg).unwrap();
    for _ in 0..2 {
        let out = query(&lens, None, BY_ID).await.unwrap();
        assert_eq!(requests(&lake), (1, 1), "nothing is kept");
        assert_eq!(out.provenance.bytes(), first.provenance.bytes());
    }
}

#[tokio::test]
async fn nothing_one_caller_fetched_serves_another() {
    let lake = Lake::new().await;
    for t in ["ann", "bob"] {
        lake.policy(t, Policy::default());
    }
    let lens = Lens::new(&lake.config(None)).unwrap();
    let ann = query(&lens, Some("ann"), BY_ID).await.unwrap();
    requests(&lake);
    let bob = query(&lens, Some("bob"), BY_ID).await.unwrap();
    assert_eq!(requests(&lake), (1, 1));
    assert_eq!(bob.provenance.bytes(), ann.provenance.bytes());
    // Not a known caller: refused, whatever others may read.
    let e = query(&lens, Some("eve"), BY_ID).await.unwrap_err();
    assert!(matches!(e, Error::Unauthorized(_)), "{e}");
}

#[tokio::test]
async fn a_changed_policy_or_table_shows_in_the_next_statement() {
    let lake = Lake::new().await;
    let lens = Lens::new(&lake.config(None)).unwrap();
    let all = "select id from sales.events";
    assert_eq!(
        ints(&query(&lens, None, all).await.unwrap()),
        [1, 2, 3, 4, 5, 6]
    );
    lake.policy(
        "",
        Policy {
            restrictions: Some(json!({"required-row-filter": {"type": "eq", "left": {"type": "reference", "id": 1}, "right": 2}})),
            ..Default::default()
        },
    );
    assert_eq!(ints(&query(&lens, None, all).await.unwrap()), [2]);
    lake.policy("", Policy::default());
    lake.edit_metadata("sales", "events", |md| {
        let audit = md["refs"]["audit"]["snapshot-id"].clone();
        md["current-snapshot-id"] = audit.clone();
        md["refs"]["main"]["snapshot-id"] = audit;
    });
    assert_eq!(ints(&query(&lens, None, all).await.unwrap()).len(), 9);
    lake.policy(
        "",
        Policy {
            hidden: vec!["sales.events".into()],
            ..Default::default()
        },
    );
    let e = query(&lens, None, all).await.unwrap_err();
    assert!(matches!(e, Error::TableNotFound { .. }), "{e}");
}

#[tokio::test]
async fn parameters_are_values_and_never_sql() {
    let lake = Lake::new().await;
    let lens = Lens::new(&lake.config(None)).unwrap();
    let ask = |s: Statement| query(&lens, None, s);
    let kind = "select id from sales.events where kind = $1";
    assert_eq!(
        ints(&ask(Statement::new(kind).bind(["a"])).await.unwrap()),
        [1, 3]
    );
    let out = ask(Statement::new(kind).bind(["a' or '1'='1"]))
        .await
        .unwrap();
    assert_eq!(out.provenance.rows, 0);
    let named = Statement::new("select id from sales.events where kind = $k and id > $min")
        .bind_json(&json!({"k": "b", "min": 2}))
        .unwrap();
    assert_eq!(ints(&ask(named).await.unwrap()), [4, 6]);
    // A string takes the type it is compared with: 2026-01-11 is id 4.
    let day = Statement::new("select id from sales.events where day = $1")
        .bind_json(&json!(["2026-01-11"]))
        .unwrap();
    let out = ask(day).await.unwrap();
    assert_eq!(ints(&out), [4]);
    assert_eq!(
        out.provenance.files(),
        1,
        "a parameter prunes like a literal"
    );

    for (s, why) in [
        (Statement::new(kind), "without its value"),
        (
            Statement::new(kind).bind(Vec::<&str>::new()),
            "too few values",
        ),
    ] {
        let e = ask(s).await.unwrap_err();
        assert!(matches!(e, Error::Sql(_)), "{why}: {e:?}");
        assert!(e.to_string().contains("$1"), "{why}: {e}");
    }
    let (named, misspelt) = (
        kind.replace("$1", "$kind"),
        json!({"kind": "a", "kid": "a"}),
    );
    for (s, unread) in [
        (Statement::new(kind).bind(["a", "b"]), "$2"),
        (Statement::new(named).bind_json(&misspelt).unwrap(), "$kid"),
        (Statement::new("select 1").bind(["a"]), "$1"),
    ] {
        let e = ask(s).await.unwrap_err();
        assert!(matches!(e, Error::Sql(_)), "{e:?}");
        assert!(
            e.to_string().contains(&format!("a value for {unread},")),
            "{e}"
        );
    }
    assert!(Statement::new(kind).bind_json(&json!([[1]])).is_err());
    assert!(Statement::new(kind).bind_json(&json!("a")).is_err());
    let e = ask(Statement::new("drop table $1").bind(["x"]))
        .await
        .unwrap_err();
    assert!(!matches!(e, Error::Engine(_)), "{e:?}");
}

#[tokio::test]
async fn a_lookup_reads_pages_not_row_groups() {
    let lake = Lake::new().await;
    let n = 200_000i64;
    let batch = RecordBatch::try_new(
        Arc::new(ArrowSchema::new(vec![
            fid(Field::new("id", DataType::Int64, true), 1),
            fid(Field::new("text", DataType::Utf8, true), 2),
        ])),
        vec![
            Arc::new(Int64Array::from_iter_values(0..n)) as ArrayRef,
            Arc::new(StringArray::from_iter_values((0..n).map(|i| {
                format!(
                    "{:032x}",
                    (i as u128).wrapping_mul(0x9E37_79B9_7F4A_7C15_F39C_0C2B_54A1_77D3)
                )
            }))),
        ],
    )
    .unwrap();
    let schema = Schema::builder()
        .with_fields(vec![
            NestedField::optional(1, "id", Type::Primitive(PrimitiveType::Long)).into(),
            NestedField::optional(2, "text", Type::Primitive(PrimitiveType::String)).into(),
        ])
        .build()
        .unwrap();
    // One row group, pages of a thousand rows.
    let props = WriterProperties::builder()
        .set_data_page_row_count_limit(1000)
        .set_write_batch_size(1000)
        .set_dictionary_enabled(false)
        .build();
    lake.add_table("wide", schema, None, vec![(batch, Struct::empty())], props)
        .await;
    let lens = Lens::new(&lake.config(None)).unwrap();
    let sql = Statement::new("select text from sales.wide where id = $1");
    let first = query(&lens, None, sql.clone().bind([123_456i64]))
        .await
        .unwrap();
    assert_eq!(first.batches[0].column(0).as_string::<i32>().len(), 1);
    let again = query(&lens, None, sql.bind([7i64])).await.unwrap();
    assert_eq!(again.provenance.rows, 1);
    let read = again.provenance.bytes();
    assert!(read < 200_000, "{read} bytes for one row of an 8 MB file");
}

#[tokio::test]
async fn a_listed_name_can_be_queried_as_it_is() {
    let lake = Lake::new().await;
    for (i, name) in [
        "Order Lines",
        "order lines",
        "a.b",
        "say \"hi\"",
        "x@y",
        "select",
    ]
    .into_iter()
    .enumerate()
    {
        let field = fid(Field::new("n", DataType::Int64, true), 1);
        let values: ArrayRef = Arc::new(Int64Array::from(vec![i as i64]));
        let rows = RecordBatch::try_new(Arc::new(ArrowSchema::new(vec![field])), vec![values]);
        let n = NestedField::optional(1, "n", Type::Primitive(PrimitiveType::Long)).into();
        lake.add_table(
            name,
            Schema::builder().with_fields([n]).build().unwrap(),
            None,
            vec![(rows.unwrap(), Struct::empty())],
            WriterProperties::default(),
        )
        .await;
    }
    let lens = Lens::new(&lake.config(None)).unwrap();
    let corr = Correlation::new(None, None);
    let cred = lens.identity().for_cli(&corr).await.unwrap();
    let tables = lens.tables(cred, corr, None).await.unwrap();
    assert!(tables.len() > 10);
    for t in tables {
        let name = t.sql.unwrap();
        assert_eq!(name, table_name(&t.namespace, &t.name).unwrap());
        query(&lens, None, format!("select * from {name}"))
            .await
            .unwrap_or_else(|e| panic!("{name}: {e}"));
    }
    for (i, name) in [
        "Order Lines",
        "order lines",
        "a.b",
        "say \"hi\"",
        "x@y",
        "select",
    ]
    .into_iter()
    .enumerate()
    {
        let sql = format!("select n from {}", table_name(&["sales"], name).unwrap());
        assert_eq!(
            ints(&query(&lens, None, sql).await.unwrap()),
            [i as i64],
            "{name}"
        );
    }
}
