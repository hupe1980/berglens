//! Read restrictions end to end: the nine actions, the row filter, fail-closed shapes, inference
//! and error oracles, statistics, EXPLAIN redaction, salts.

mod support;

use arrow::array::{Array, AsArray, Int64Array, RecordBatch};
use arrow::util::pretty::pretty_format_batches;
use berglens::error::Error;
use berglens::session::{Lens, QueryOutput};
use berglens::trace::Correlation;
use serde_json::{Value, json};
use support::{Lake, Policy};

async fn run(lake: &Lake, sql: &str) -> Result<QueryOutput, Error> {
    let lens = Lens::new(&lake.config(None)).unwrap();
    let corr = Correlation::new(None, None);
    let cred = lens.identity().for_cli(&corr).await.unwrap();
    lens.query(cred, corr, sql).await
}

fn restrict(lake: &Lake, r: Value) {
    lake.policy(
        "",
        Policy {
            restrictions: Some(r),
            ..Default::default()
        },
    );
}

fn eu_filter() -> Value {
    json!({"type": "eq", "left": {"type": "reference", "id": 2}, "right": "EU"})
}

fn text(out: &QueryOutput) -> String {
    pretty_format_batches(&out.batches).unwrap().to_string()
}

fn strings(b: &[RecordBatch], col: usize) -> Vec<Option<String>> {
    b.iter()
        .flat_map(|b| {
            let c = arrow::compute::cast(b.column(col), &arrow::datatypes::DataType::Utf8).unwrap();
            c.as_string::<i32>()
                .iter()
                .map(|v| v.map(str::to_string))
                .collect::<Vec<_>>()
        })
        .collect()
}

fn int(out: &QueryOutput) -> i64 {
    out.batches[0]
        .column(0)
        .as_any()
        .downcast_ref::<Int64Array>()
        .unwrap()
        .value(0)
}

#[tokio::test]
async fn row_filter_limits_rows_and_counts() {
    let lake = Lake::new().await;
    restrict(&lake, json!({"required-row-filter": eu_filter()}));
    let out = run(
        &lake,
        "select count(*), min(id), max(id), sum(amount) from sales.orders",
    )
    .await
    .unwrap();
    assert_eq!(int(&out), 5, "only the 5 EU rows are counted");
    assert!(
        text(&out).contains("| 1 ") && text(&out).contains("| 9 "),
        "{}",
        text(&out)
    );
    let out = run(&lake, "select distinct region from sales.orders")
        .await
        .unwrap();
    assert_eq!(strings(&out.batches, 0), vec![Some("EU".to_string())]);
    let r = &out.provenance.tables[0].restrictions;
    assert!(r.row_filter);
    assert_eq!(r.row_filter_columns, vec!["region"]);
}

#[tokio::test]
async fn the_nine_actions_on_specification_examples() {
    let lake = Lake::new().await;
    restrict(
        &lake,
        json!({"required-column-projections": [
            {"field-id": 3, "action": "mask-alphanum"},
            {"field-id": 4, "action": "show-last-4"},
            {"field-id": 6, "action": "truncate-to-month"},
            {"field-id": 7, "action": "truncate-to-year"},
            {"field-id": 8, "action": "sha-256-global"},
            {"field-id": 10, "action": "show-first-4"},
            {"field-id": 5, "action": "replace-with-null"},
            {"field-id": 2, "action": "mask-to-fixed-value"},
            {"field-id": 1, "action": "sha-256-query-local"}
        ]}),
    );
    let out = run(&lake, "select email, card, ts, day, code, customer['ssn'], amount, region, id from sales.orders where id = id order by email limit 1").await;
    // `where id = id` runs on the hashed id: still a valid predicate on masked values.
    let out = out.unwrap();
    let b = &out.batches;
    assert_eq!(strings(b, 0)[0].as_deref(), Some("xxxxn@xxxxxxx.xxx"));
    assert_eq!(strings(b, 1)[0].as_deref(), Some("nnnn-nnnn-nnnn-4444"));
    assert!(
        strings(b, 2)[0]
            .as_deref()
            .unwrap()
            .starts_with("2024-07-01T00:00:00"),
        "{:?}",
        strings(b, 2)
    );
    assert_eq!(strings(b, 3)[0].as_deref(), Some("2024-01-01"));
    assert_ne!(strings(b, 4)[0].as_deref(), Some("1"));
    assert_eq!(strings(b, 5)[0].as_deref(), Some("123-nn-nnnn"));
    assert!(b[0].column(6).is_null(0));
    assert_eq!(strings(b, 7)[0].as_deref(), Some("XXXXXXXX"));
    let masks = &out.provenance.tables[0].restrictions.masks;
    assert_eq!(masks.len(), 9);
}

#[tokio::test]
async fn masked_values_cannot_be_inferred() {
    let lake = Lake::new().await;
    restrict(
        &lake,
        json!({"required-column-projections": [{"field-id": 3, "action": "mask-alphanum"}]}),
    );
    // Filtering on the raw value finds nothing: the filter sees only masked values.
    let out = run(
        &lake,
        "select count(*) from sales.orders where email = 'user1@example.org'",
    )
    .await
    .unwrap();
    assert_eq!(int(&out), 0);
    let out = run(
        &lake,
        "select count(*) from sales.orders where email like 'user1%'",
    )
    .await
    .unwrap();
    assert_eq!(int(&out), 0);
    // Grouping, ordering and joining see masked values only.
    let out = run(&lake, "select count(distinct email) from sales.orders")
        .await
        .unwrap();
    assert!(
        int(&out) <= 2,
        "masked emails collapse: xxxxn@… and xxxxnn@…"
    );
    let out = run(&lake, "select a.email from sales.orders a join sales.orders b on a.email = b.email order by 1 limit 1").await.unwrap();
    assert!(
        strings(&out.batches, 0)[0]
            .as_deref()
            .unwrap()
            .starts_with("xxxx")
    );
    let out = run(
        &lake,
        "select max(length(email)), max(email) from sales.orders",
    )
    .await
    .unwrap();
    assert!(!text(&out).contains("user"), "{}", text(&out));
}

#[tokio::test]
async fn user_filters_never_see_filtered_rows() {
    let lake = Lake::new().await;
    restrict(&lake, json!({"required-row-filter": eu_filter()}));
    // id 4 exists only in a hidden US row; 1/(id-4) would divide by zero there.
    let out = run(
        &lake,
        "select count(*) from sales.orders where 1 / (code - 4) * 0 = 0",
    )
    .await
    .unwrap();
    assert_eq!(int(&out), 5);
    let out = run(
        &lake,
        "select count(*) from sales.orders where region = 'US'",
    )
    .await
    .unwrap();
    assert_eq!(int(&out), 0);
}

#[tokio::test]
async fn count_star_is_not_answered_from_statistics() {
    let lake = Lake::new().await;
    restrict(
        &lake,
        json!({"required-row-filter": {"type": "lt", "left": {"type": "reference", "id": 1}, "right": 3}}),
    );
    let out = run(&lake, "select count(*) from sales.orders")
        .await
        .unwrap();
    assert_eq!(int(&out), 2);
}

#[tokio::test]
async fn explain_never_shows_filter_literals() {
    let lake = Lake::new().await;
    restrict(
        &lake,
        json!({"required-row-filter": {"type": "eq", "left": {"type": "reference", "id": 2}, "right": "EU-SECRET-LITERAL"},
        "required-column-projections": [{"field-id": 3, "action": "mask-alphanum"}]}),
    );
    for sql in [
        "explain select * from sales.orders",
        "explain analyze select * from sales.orders",
        "explain verbose select * from sales.orders",
    ] {
        let out = run(&lake, sql).await.unwrap();
        let t = text(&out);
        assert!(!t.contains("EU-SECRET-LITERAL"), "{sql}: {t}");
        assert!(
            t.contains("rows filtered on [region]") || sql.contains("analyze"),
            "{sql}: {t}"
        );
    }
}

#[tokio::test]
async fn errors_mention_only_masked_values() {
    let lake = Lake::new().await;
    restrict(
        &lake,
        json!({"required-column-projections": [{"field-id": 3, "action": "mask-alphanum"}]}),
    );
    let e = run(&lake, "select cast(email as int) from sales.orders")
        .await
        .unwrap_err();
    assert!(
        !e.to_string().contains("example.org") && !e.to_string().contains("user1"),
        "{e}"
    );
}

#[tokio::test]
async fn unappliable_restrictions_fail_with_no_rows() {
    let lake = Lake::new().await;
    let cases = [
        json!({"required-column-projections": [{"field-id": 3, "action": "rot13"}]}),
        json!({"required-row-filter": {"type": "regex-match", "left": {"type": "reference", "id": 2}, "right": "E.*"}}),
        json!({"required-column-projections": [{"field-id": 99, "action": "mask-alphanum"}]}),
        json!({"required-column-projections": [{"field-id": 3, "action": "mask-alphanum"}, {"field-id": 3, "action": "show-last-4"}]}),
        json!({"required-column-projections": [{"field-id": 9, "action": "replace-with-null"}, {"field-id": 10, "action": "mask-alphanum"}]}),
        json!({"required-column-projections": [{"field-id": 1, "action": "replace-with-null"}]}),
        json!({"required-column-projections": [{"field-id": 5, "action": "show-first-4"}]}),
        json!({"required-row-filter": {"type": "eq", "left": {"type": "reference", "id": 77}, "right": 1}}),
        json!({"required-row-limit": 3}),
    ];
    for c in cases {
        restrict(&lake, c.clone());
        for sql in [
            "select * from sales.orders",
            "select count(*) from sales.orders",
        ] {
            match run(&lake, sql).await {
                Err(Error::Restriction { table, .. }) => assert_eq!(table, "sales.orders"),
                other => panic!("{c} / {sql}: expected a restriction error, got {other:?}"),
            }
        }
    }
}

#[tokio::test]
async fn query_local_salt_is_fresh_per_statement() {
    let lake = Lake::new().await;
    restrict(
        &lake,
        json!({"required-column-projections": [{"field-id": 2, "action": "sha-256-query-local"}]}),
    );
    let a = run(&lake, "select region from sales.orders order by id")
        .await
        .unwrap();
    let b = run(&lake, "select region from sales.orders order by id")
        .await
        .unwrap();
    let (a, b) = (strings(&a.batches, 0), strings(&b.batches, 0));
    assert_eq!(a[0], a[2], "equal inputs hash equally within one statement");
    assert_ne!(a[0], b[0], "and differently across statements");
}

#[tokio::test]
async fn server_planned_restricted_table() {
    let lake = Lake::new().await;
    lake.policy("", Policy {
        restrictions: Some(json!({"required-row-filter": eu_filter(), "required-column-projections": [{"field-id": 3, "action": "mask-alphanum"}]})),
        server_planning: true,
        presign: true,
        ..Default::default()
    });
    let out = run(&lake, "select email from sales.orders").await.unwrap();
    let e = strings(&out.batches, 0);
    assert_eq!(e.len(), 5);
    assert!(e.iter().all(|v| v.as_deref().unwrap().starts_with("xxxx")));
}
