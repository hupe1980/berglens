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
