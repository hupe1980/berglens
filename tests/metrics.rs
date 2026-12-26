//! Ossie wide-table queries end to end on the specification's worked examples.

mod support;

use arrow::util::pretty::pretty_format_batches;
use berglens::semantic::{MetricQuery, Models};
use berglens::session::Lens;
use berglens::trace::Correlation;
use serde_json::{Value, json};
use support::{Lake, Policy};

async fn ask(lake: &Lake, q: Value) -> Result<(Vec<String>, String), berglens::Error> {
    let cfg = lake.config(None);
    let models = Models::load(&cfg.metrics.models).unwrap();
    let lens = Lens::new(&cfg).unwrap();
    let corr = Correlation::new(None, None);
    let cred = lens.identity().for_cli(&corr).await.unwrap();
    let q = MetricQuery::from_json(&q).map_err(berglens::Error::from)?;
    let a = lens.metric(&models, None, &q, cred, corr).await?;
    let mut rows: Vec<String> = pretty_format_batches(&a.output.batches)
        .unwrap()
        .to_string()
        .lines()
        .filter(|l| l.starts_with('|'))
        .skip(1)
        .map(|l| {
            l.split('|')
                .map(str::trim)
                .filter(|s| !s.is_empty())
                .collect::<Vec<_>>()
                .join(" ")
        })
        .collect();
    rows.sort();
    Ok((rows, a.lowered.sql))
}

#[tokio::test]
async fn section_1_3_two_branches_by_region() {
    let lake = Lake::new().await;
    let (rows, _) = ask(&lake, json!({"dimensions": ["customers.region"], "metrics": ["orders.total_revenue", "returns.total_returns"]})).await.unwrap();
    assert_eq!(
        rows,
        vec!["EAST 350.0 25.0", "NORTH 10.0", "WEST 300.0"],
        "{rows:?}"
    );
}

#[tokio::test]
async fn appendix_b2_three_branches_with_empty_input_values() {
    let lake = Lake::new().await;
    let (rows, _) = ask(&lake, json!({"dimensions": ["customers.region"], "metrics": ["orders.total_revenue", "returns.total_returns", "visits.visit_count"]})).await.unwrap();
    assert_eq!(
        rows,
        vec!["EAST 350.0 25.0 0", "NORTH 10.0 2", "WEST 300.0 1"],
        "{rows:?}"
    );
}

#[tokio::test]
async fn section_5_2_model_metric_counts_customers_without_orders() {
    let lake = Lake::new().await;
    let (rows, _) = ask(&lake, json!({"metrics": ["revenue_per_customer"]}))
        .await
        .unwrap();
    assert_eq!(rows, vec!["162.5"]);
}

#[tokio::test]
async fn appendix_b5_filters() {
    let lake = Lake::new().await;
    let (rows, _) = ask(
        &lake,
        json!({"metrics": ["orders.total_revenue"], "filter": "customers.region = 'EAST'"}),
    )
    .await
    .unwrap();
    assert_eq!(rows, vec!["350.0"]);
    let (rows, _) = ask(&lake, json!({"dimensions": ["customers.region"], "metrics": ["orders.total_revenue"], "filter": "orders.amount > 100"})).await.unwrap();
    assert_eq!(rows, vec!["EAST 200.0", "WEST 300.0"]);
    let (rows, _) = ask(&lake, json!({"dimensions": ["orders.order_id", "customers.region"], "filter": "orders.amount > 100"})).await.unwrap();
    assert_eq!(rows, vec!["O2 EAST", "O4 WEST"]);
    let (rows, _) = ask(&lake, json!({"dimensions": ["customers.region"], "metrics": ["orders.total_revenue"], "filter": "FALSE"})).await.unwrap();
    assert!(rows.is_empty(), "{rows:?}");
    let (rows, _) = ask(
        &lake,
        json!({"metrics": ["orders.total_revenue"], "filter": "FALSE"}),
    )
    .await
    .unwrap();
    assert!(
        rows.is_empty() || rows == vec![""],
        "one NULL row: {rows:?}"
    );
    let e = ask(&lake, json!({"dimensions": ["customers.region"], "metrics": ["orders.total_revenue", "returns.total_returns"], "filter": "orders.amount > 100"})).await.unwrap_err();
    assert!(
        e.to_string().starts_with("E_UNSUPPORTED_FILTER_PATH")
            && e.to_string().contains("returns.total_returns"),
        "{e}"
    );
}

#[tokio::test]
async fn restricted_dataset_is_restricted_in_metrics() {
    let lake = Lake::new().await;
    lake.policy("", Policy { restrictions: Some(json!({"required-row-filter": {"type": "eq", "left": {"type": "reference", "id": 2}, "right": "EAST"}})), ..Default::default() });
    // Row filter on field id 2 applies to every table (region in customers, customer_id in orders…);
    // on customers only EAST remains, so WEST disappears and orders of C3 fall into the NULL group.
    let (rows, sql) = ask(
        &lake,
        json!({"dimensions": ["customers.region"], "metrics": ["customers.customer_count"]}),
    )
    .await
    .unwrap();
    assert_eq!(rows, vec!["EAST 2"], "{rows:?} {sql}");
}

#[tokio::test]
async fn sql_is_shown_and_quoted() {
    let lake = Lake::new().await;
    let (_, sql) = ask(&lake, json!({"dimensions": [{"field": "customers.region", "alias": "Region Name"}], "metrics": ["orders.total_revenue"]})).await.unwrap();
    assert!(
        sql.contains("\"Region Name\"") && sql.contains("\"iceberg\".\"shop\".\"orders\""),
        "{sql}"
    );
}

/// An answer is marked verified only when its query is the verified one.
#[tokio::test]
async fn verified_answers_are_exact_matches() {
    let lake = Lake::new().await;
    let cfg = lake.config(None);
    let models = Models::load(&cfg.metrics.models).unwrap();
    let lens = Lens::new(&cfg).unwrap();
    let mark = |q: Value| {
        let (lens, models) = (&lens, &models);
        async move {
            let corr = Correlation::new(None, None);
            let cred = lens.identity().for_cli(&corr).await.unwrap();
            let q = MetricQuery::from_json(&q).unwrap();
            lens.metric(models, None, &q, cred, corr)
                .await
                .unwrap()
                .verified
        }
    };
    let smb = "customers.segment = 'SMB'";
    let v = mark(json!({"metrics": ["orders.total_revenue", "returns.total_returns"], "dimensions": ["customers.region"], "filter": smb}))
        .await
        .expect("the verified query");
    assert_eq!(v.question, "SMB revenue and returns by region");
    assert_eq!(v.verified_by.as_deref(), Some("finance@example.com"));
    assert_eq!(
        v.verified_at.as_deref(),
        Some("2026-12-02T00:00:00Z"),
        "epoch seconds as a time"
    );
    // Order, case, aliases and filter whitespace do not matter …
    assert!(mark(json!({"metrics": [{"metric": "Returns.Total_Returns", "alias": "r"}, "orders.total_revenue"], "dimensions": ["customers.region"], "filter": "customers.segment   =  'SMB'"})).await.is_some());
    // … anything else does.
    for q in [
        json!({"metrics": ["orders.total_revenue", "returns.total_returns"], "dimensions": ["customers.region"], "filter": "customers.segment = 'ENT'"}),
        json!({"metrics": ["orders.total_revenue", "returns.total_returns"], "dimensions": ["customers.region"]}),
        json!({"metrics": ["orders.total_revenue", "returns.total_returns"], "dimensions": ["customers.segment"], "filter": smb}),
        json!({"metrics": ["orders.total_revenue", "returns.total_returns", "customers.customer_count"], "dimensions": ["customers.region"], "filter": smb}),
    ] {
        assert!(mark(q.clone()).await.is_none(), "{q}");
    }
    let list = berglens::semantic::verified_queries(&models, None);
    assert_eq!(list.len(), 2);
    assert!(list[0].query.use_as_onboarding_question);
}

/// A verified query that does not compile, or a repeated question, stops the model from loading.
#[test]
fn stale_verified_queries_do_not_load() {
    let base = std::fs::read_to_string(concat!(
        env!("CARGO_MANIFEST_DIR"),
        "/tests/support/shop.ossie.yaml"
    ))
    .unwrap();
    let stale = base.replace(
        "query: {metrics: [orders.total_revenue], dimensions: [customers.region]}",
        "query: {metrics: [orders.revenue], dimensions: [customers.region]}",
    );
    let e = berglens::semantic::Model::parse(&stale, "shop")
        .unwrap_err()
        .to_string();
    assert!(
        e.contains("verified question \"Revenue by region\"") && e.contains("E_"),
        "{e}"
    );
    let twice = base.replace(
        "question: SMB revenue and returns by region",
        "question: revenue BY region",
    );
    let e = berglens::semantic::Model::parse(&twice, "shop")
        .unwrap_err()
        .to_string();
    assert!(e.contains("appears twice"), "{e}");
}

/// Fields named differently from their columns, integer columns, and a masked key.
const STAFF: &str = r#"
version: 0.3.0.dev0
name: staff
datasets:
  - name: emp
    source: scott.emp
    primary_key: [id]
    fields:
      - {name: id, expression: {sql: empno}}
      - {name: dept, expression: {sql: deptno}}
      - {name: thousands, expression: {sql: empno / 1000}}
      - {name: comm, expression: {sql: comm}}
    metrics:
      - {name: heads, expression: {sql: COUNT(*)}}
      - {name: commissioned, expression: {sql: COUNT(comm) / COUNT(*)}}
  - name: dept
    source: scott.dept
    primary_key: [no]
    fields:
      - {name: no, expression: {sql: deptno}}
      - {name: loc, expression: {sql: loc}}
    metrics:
      - {name: depts, expression: {sql: COUNT(*)}}
relationships:
  - {name: emp_to_dept, from: emp, to: dept, from_columns: [dept], to_columns: [no]}
metrics:
  - {name: depts_per_head, expression: {sql: COUNT(dept.no) / COUNT(emp.id)}}
"#;

async fn staff(lake: &Lake, token: Option<&str>, q: Value) -> Result<Vec<String>, berglens::Error> {
    ask_model(lake, token, STAFF, q).await
}

async fn ask_model(
    lake: &Lake,
    token: Option<&str>,
    model: &str,
    q: Value,
) -> Result<Vec<String>, berglens::Error> {
    let models = Models::from_models(vec![berglens::semantic::Model::parse(model, "model")?]);
    let lens = Lens::new(&lake.config(token)).unwrap();
    let corr = Correlation::new(None, None);
    let cred = lens.identity().for_request(token, &corr).await.unwrap();
    let q = MetricQuery::from_json(&q).map_err(berglens::Error::from)?;
    let a = lens.metric(&models, None, &q, cred, corr).await?;
    let mut rows: Vec<String> = pretty_format_batches(&a.output.batches)
        .unwrap()
        .to_string()
        .lines()
        .filter(|l| l.starts_with('|'))
        .skip(1)
        .map(|l| {
            l.split('|')
                .map(str::trim)
                .filter(|s| !s.is_empty())
                .collect::<Vec<_>>()
                .join(" ")
        })
        .collect();
    rows.sort();
    Ok(rows)
}

/// Relationship columns and the primary key are fields of the model, not columns of the table.
#[tokio::test]
async fn relationships_join_on_fields() {
    let lake = Lake::new().await;
    let rows = staff(
        &lake,
        None,
        json!({"metrics": ["emp.heads"], "dimensions": ["dept.loc"]}),
    )
    .await
    .unwrap();
    assert_eq!(rows, ["CHICAGO 6", "DALLAS 5", "NEW YORK 3"]);
}

#[test]
fn keys_and_relationship_columns_must_be_fields() {
    for (from, to, what) in [
        ("from_columns: [dept]", "from_columns: [deptno]", "deptno"),
        ("to_columns: [no]", "to_columns: [deptno]", "deptno"),
        ("primary_key: [id]", "primary_key: [empno]", "empno"),
    ] {
        let e = berglens::semantic::Model::parse(&STAFF.replace(from, to), "staff")
            .unwrap_err()
            .to_string();
        assert!(e.contains(what) && e.contains("not a field"), "{e}");
    }
}

/// `/` keeps the fraction in fields, metrics and filters.
#[tokio::test]
async fn division_keeps_the_fraction() {
    let lake = Lake::new().await;
    let one = |q: Value| {
        let lake = &lake;
        async move {
            let rows = staff(lake, None, q).await.unwrap();
            rows[0].parse::<f64>().unwrap()
        }
    };
    let near = |a: f64, b: f64| (a - b).abs() < 1e-9;
    let v = one(json!({"metrics": ["emp.commissioned"]})).await;
    assert!(near(v, 4.0 / 14.0), "{v}");
    let v = one(json!({"metrics": ["depts_per_head"]})).await;
    assert!(near(v, 4.0 / 14.0), "{v}");
    // Every employee number is above 7000, so every quotient is above 7.
    let v = one(json!({"metrics": ["emp.heads"], "filter": "emp.id / 1000 > 7"})).await;
    assert!(near(v, 14.0), "{v}");
    let v = one(json!({"metrics": ["emp.heads"], "filter": "emp.thousands > 7"})).await;
    assert!(near(v, 14.0), "{v}");
}

/// Masks on scott.emp, by field id: empno 1, ename 2, hiredate 5, comm 7.
fn masked(lake: &Lake, token: &str, fields: &[i32], action: &str) {
    let p: Vec<Value> = fields
        .iter()
        .map(|f| json!({"field-id": f, "action": action}))
        .collect();
    lake.policy(
        token,
        Policy {
            restrictions: Some(json!({"required-column-projections": p})),
            only_table: Some("scott.emp".into()),
            ..Default::default()
        },
    );
}

/// Rows are told apart by their key. When a mask makes keys equal, counting once per key
/// undercounts: refused.
#[tokio::test]
async fn a_masked_key_is_no_row_identity() {
    let lake = Lake::new().await;
    const SCOTT: &str = include_str!("support/ossie/scott_model.ossie.yaml");
    let ask = |token: &'static str, q: Value| ask_model(&lake, Some(token), SCOTT, q);
    // WARD and MARTIN differ only in these columns.
    masked(&lake, "null", &[1, 2, 5, 7], "replace-with-null");
    let by_loc = json!({"metrics": ["emp.emp_count"], "dimensions": ["dept.loc"]});
    let got = ask("null", by_loc.clone()).await;
    let refused = matches!(&got, Err(e) if e.to_string().starts_with("E_NO_ROW_IDENTITY") && e.to_string().contains("empno"));
    assert!(refused, "{got:?}");
    // A mask elsewhere, or no join to repeat rows: answered.
    masked(&lake, "other", &[2, 7], "replace-with-null");
    assert_eq!(
        ask("other", by_loc.clone()).await.unwrap(),
        ["CHICAGO 6", "DALLAS 5", "NEW YORK 3"]
    );
    assert_eq!(
        ask("null", json!({"metrics": ["emp.emp_count"]}))
            .await
            .unwrap(),
        ["14"]
    );
    // SHA-256 keeps text keys apart, but an int holds only four bytes of it.
    masked(&lake, "sha", &[1], "sha-256-global");
    let e = ask("sha", by_loc).await.unwrap_err();
    assert!(e.to_string().starts_with("E_NO_ROW_IDENTITY"), "{e}");
    lake.policy(
        "shop",
        Policy {
            restrictions: Some(json!({"required-column-projections": [{"field-id": 1, "action": "sha-256-query-local"}]})),
            only_table: Some("shop.orders".into()),
            ..Default::default()
        },
    );
    let cfg = lake.config(Some("shop"));
    let models = Models::load(&cfg.metrics.models).unwrap();
    let lens = Lens::new(&cfg).unwrap();
    let corr = Correlation::new(None, None);
    let cred = lens
        .identity()
        .for_request(Some("shop"), &corr)
        .await
        .unwrap();
    let q = MetricQuery::from_json(
        &json!({"metrics": ["orders.total_revenue"], "dimensions": ["customers.region"]}),
    )
    .unwrap();
    let a = lens.metric(&models, None, &q, cred, corr).await.unwrap();
    assert_eq!(a.output.provenance.rows, 2, "EAST and WEST");
}

/// The same for `AGG()` in SQL: one relation needs no key, a join does.
#[tokio::test]
async fn a_masked_key_in_sql_measures() {
    let lake = Lake::new().await;
    masked(&lake, "null", &[1], "replace-with-null");
    let models = Models::from_models(vec![
        berglens::semantic::Model::parse(
            include_str!("support/ossie/scott_model.ossie.yaml"),
            "scott",
        )
        .unwrap(),
    ]);
    let lens = Lens::new(&lake.config(Some("null"))).unwrap();
    let ask = |sql: &'static str| {
        let (lens, models) = (&lens, &models);
        async move {
            let corr = Correlation::new(None, None);
            let cred = lens
                .identity()
                .for_request(Some("null"), &corr)
                .await
                .unwrap();
            lens.sql(models, sql, cred, corr).await.map(|a| {
                pretty_format_batches(&a.output.batches)
                    .unwrap()
                    .to_string()
            })
        }
    };
    for sql in [
        "SELECT d.loc, AGG(e.emp_count) AS n FROM scott_model.emp e JOIN scott_model.dept d ON e.deptno = d.deptno GROUP BY d.loc",
        "SELECT dname FROM scott_model.dept d WHERE (SELECT AGG(e.emp_count) FROM scott_model.emp e JOIN scott_model.dept x ON e.deptno = x.deptno) > 3",
    ] {
        let e = ask(sql).await.unwrap_err().to_string();
        assert!(e.starts_with("E_NO_ROW_IDENTITY"), "{e}");
    }
    let n = ask("SELECT AGG(emp_count) AS n FROM scott_model.emp")
        .await
        .unwrap();
    assert!(n.contains("14"), "{n}");
    // The key of a relation whose measures are not used does not matter.
    let n = ask("SELECT AGG(d.dept_count) AS n FROM scott_model.emp e JOIN scott_model.dept d ON e.deptno = d.deptno")
        .await
        .unwrap();
    assert!(n.contains("3"), "{n}");
}
