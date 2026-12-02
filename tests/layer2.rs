//! Ossie Layer 2: measures in SQL. `AGG(m)` aggregates each of m's source rows once per group,
//! whatever the joins.
//!
//! shop: customers C1 (EAST, SMB), C2 (EAST, ENT), C3 (WEST, SMB), C4 (NORTH, SMB); orders O1 C1 100
//! open, O2 C1 200 done, O3 C2 50 done, O4 C3 300 open; returns R1 C1 25, R2 C4 10.

mod support;

use arrow::util::pretty::pretty_format_batches;
use berglens::error::Error;
use berglens::semantic::{Models, relational};
use berglens::session::{CATALOG_NAME, Lens};
use berglens::trace::Correlation;
use serde_json::json;
use support::{Lake, Policy};

async fn run(lake: &Lake, token: Option<&str>, sql: &str) -> Result<Vec<String>, Error> {
    let cfg = lake.config(token);
    let models = Models::load(&cfg.metrics.models).unwrap();
    let lens = Lens::new(&cfg).unwrap();
    let corr = Correlation::new(None, None);
    let cred = lens.identity().for_request(token, &corr).await.unwrap();
    let expanded = relational::expand(&models, sql, CATALOG_NAME)?;
    let out = lens
        .query(cred, corr, expanded.as_ref().map_or(sql, |x| &x.sql))
        .await?;
    Ok(pretty_format_batches(&out.batches)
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
        .collect())
}

const CHASM: &str = "FROM shop.customers c \
    LEFT JOIN shop.orders o ON o.customer_id = c.customer_id \
    LEFT JOIN shop.returns r ON r.customer_id = c.customer_id";

/// Two one-to-many joins from customers: a plain SUM inflates returns; AGG does not (G2).
#[tokio::test]
async fn no_chasm_trap() {
    let lake = Lake::new().await;
    let agg = run(
        &lake,
        None,
        &format!("SELECT c.region, AGG(o.total_revenue) AS revenue, AGG(r.total_returns) AS returns {CHASM} GROUP BY c.region ORDER BY c.region"),
    )
    .await
    .unwrap();
    assert_eq!(agg, ["EAST 350.0 25.0", "NORTH 10.0", "WEST 300.0"]);
    // NORTH has no orders: its revenue is the empty-input value (NULL); WEST has no returns.
    let naive = run(
        &lake,
        None,
        "SELECT c.region, SUM(r.amount) AS returns FROM shop.customers c LEFT JOIN shop.orders o ON o.customer_id = c.customer_id LEFT JOIN shop.returns r ON r.customer_id = c.customer_id WHERE c.region = 'EAST' GROUP BY c.region",
    )
    .await
    .unwrap();
    assert_eq!(
        naive,
        ["EAST 50.0"],
        "the trap AGG avoids: R1 counted once per order of C1"
    );
}

/// Counts: each customer once, however many orders join to them.
#[tokio::test]
async fn counts_each_source_row_once() {
    let lake = Lake::new().await;
    let rows = run(
        &lake,
        None,
        "SELECT c.region, AGG(c.customer_count) AS customers, AGG(o.total_revenue) AS revenue \
         FROM shop.customers c LEFT JOIN shop.orders o ON o.customer_id = c.customer_id \
         GROUP BY c.region ORDER BY c.region",
    )
    .await
    .unwrap();
    assert_eq!(rows, ["EAST 2 350.0", "NORTH 1", "WEST 1 300.0"]);
}

#[tokio::test]
async fn grand_total_and_bare_measure() {
    let lake = Lake::new().await;
    assert_eq!(
        run(&lake, None, "SELECT AGG(total_revenue) FROM shop.orders")
            .await
            .unwrap(),
        ["650.0"]
    );
    let empty = run(
        &lake,
        None,
        "SELECT AGG(o.total_revenue) AS t FROM shop.orders o WHERE o.status = 'nothing'",
    )
    .await
    .unwrap();
    assert_eq!(
        empty,
        [""],
        "an empty input gives one row with the empty-input value (NULL)"
    );
}

/// Scalar expressions over AGG values, HAVING and ORDER BY on measures, WHERE before the measures.
#[tokio::test]
async fn ratios_having_order_and_where() {
    let lake = Lake::new().await;
    let rows = run(
        &lake,
        None,
        "SELECT c.region, AGG(o.total_revenue) / AGG(c.customer_count) AS per_customer \
         FROM shop.customers c LEFT JOIN shop.orders o ON o.customer_id = c.customer_id \
         GROUP BY c.region HAVING AGG(o.total_revenue) > 100 ORDER BY AGG(o.total_revenue) DESC",
    )
    .await
    .unwrap();
    assert_eq!(rows, ["EAST 175.0", "WEST 300.0"]);
    let rows = run(
        &lake,
        None,
        "SELECT c.region, AGG(c.customer_count) AS customers, AGG(o.total_revenue) AS revenue \
         FROM shop.customers c JOIN shop.orders o ON o.customer_id = c.customer_id \
         WHERE o.status = 'open' GROUP BY 1 ORDER BY 1",
    )
    .await
    .unwrap();
    assert_eq!(rows, ["EAST 1 100.0", "WEST 1 300.0"]);
}

/// Outside the supported subset, refused — never answered with plain-SQL semantics.
#[tokio::test]
async fn unsupported_shapes_are_refused() {
    let lake = Lake::new().await;
    for (sql, code) in [
        (
            "WITH x AS (SELECT o.order_id FROM shop.orders o JOIN shop.customers c ON c.customer_id = o.customer_id) SELECT AGG(o.total_revenue) FROM x o",
            "E_UNSUPPORTED",
        ),
        (
            "SELECT c.region, o.total_revenue, AGG(c.customer_count) FROM shop.customers c JOIN shop.orders o ON o.customer_id = c.customer_id GROUP BY c.region",
            "E_MEASURE_NOT_AGGREGATED",
        ),
        (
            "SELECT c.segment, AGG(c.customer_count) FROM shop.customers c GROUP BY c.region",
            "E_NOT_GROUPED",
        ),
        (
            "SELECT DISTINCT AGG(o.total_revenue) FROM shop.orders o",
            "E_UNSUPPORTED",
        ),
        (
            "SELECT c.region FROM shop.customers c WHERE AGG(c.customer_count) > 1 GROUP BY c.region",
            "E_AGG_IN_WHERE",
        ),
        ("SELECT AGG(o.nope) FROM shop.orders o", "E_NAME_NOT_FOUND"),
        (
            "SELECT AGG(total_amount) FROM shop.orders o JOIN shop.returns r ON r.customer_id = o.customer_id",
            "E_AMBIGUOUS",
        ),
        (
            "SELECT AGG(x.total_revenue) FROM (SELECT * FROM shop.orders) x",
            "E_NAME_NOT_FOUND",
        ),
    ] {
        match run(&lake, None, sql).await {
            Err(Error::Metric { code: c, message }) => assert_eq!(c, code, "{sql}: {message}"),
            other => panic!("{sql}: {other:?}"),
        }
    }
}

/// The expansion is one statement under the caller's restrictions, and HTTP returns it.
#[tokio::test]
async fn restrictions_apply_and_the_sql_that_ran_is_returned() {
    let lake = Lake::new().await;
    lake.policy(
        "open-only",
        Policy {
            restrictions: Some(json!({"required-row-filter": {"type": "eq", "left": {"type": "reference", "id": 4}, "right": "open"}})),
            only_table: Some("shop.orders".into()),
            ..Default::default()
        },
    );
    let rows = run(
        &lake,
        Some("open-only"),
        "SELECT AGG(o.total_revenue) FROM shop.orders o",
    )
    .await
    .unwrap();
    assert_eq!(rows, ["400.0"], "only the open orders this caller may see");

    let app =
        berglens::server::router(berglens::server::AppState::new(&lake.config(None)).unwrap());
    let l = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let base = format!("http://{}", l.local_addr().unwrap());
    tokio::spawn(async move { axum::serve(l, app).await.unwrap() });
    let v: serde_json::Value = reqwest::Client::new()
        .post(format!("{base}/v1/query"))
        .bearer_auth("open-only")
        .json(&json!({"sql": "SELECT AGG(o.total_revenue) AS revenue FROM shop.orders o"}))
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    assert_eq!(v["rows"], json!([[400.0]]), "{v}");
    assert!(
        v["sql"].as_str().unwrap().contains("joined\" AS (SELECT"),
        "the statement that ran"
    );
    let t = &v["provenance"]["tables"][0];
    assert_eq!(
        (t["table"].clone(), t["restrictions"]["row_filter"].clone()),
        (json!("shop.orders"), json!(true))
    );
}
