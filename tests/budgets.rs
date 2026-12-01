//! Row, time and memory budgets; bounded catalog listings.

mod support;

use std::time::{Duration, Instant};

use berglens::error::{BudgetExceeded, Error};
use berglens::session::Lens;
use berglens::trace::Correlation;
use support::Lake;

async fn lens_query(
    cfg: &berglens::config::Config,
    sql: &str,
) -> Result<berglens::session::QueryOutput, Error> {
    let lens = Lens::new(cfg).unwrap();
    let corr = Correlation::new(None, None);
    let cred = lens.identity().for_cli(&corr).await.unwrap();
    lens.query(cred, corr, sql).await
}

#[tokio::test]
async fn row_limit_truncates_and_says_so() {
    let lake = Lake::new().await;
    let mut cfg = lake.config(None);
    cfg.budget.rows = 5;
    let out = lens_query(&cfg, "select * from sales.orders")
        .await
        .unwrap();
    let rows: usize = out.batches.iter().map(|b| b.num_rows()).sum();
    assert_eq!(rows, 5);
    assert!(out.provenance.truncated);
    let out = lens_query(&cfg, "select * from sales.orders limit 3")
        .await
        .unwrap();
    assert!(!out.provenance.truncated);
}

#[tokio::test]
async fn slow_catalog_hits_the_time_limit() {
    let lake = Lake::new().await;
    lake.stub.0.lock().unwrap().delay = Some(Duration::from_secs(3));
    let mut cfg = lake.config(None);
    cfg.budget.timeout = Duration::from_secs(1);
    let t = Instant::now();
    let e = lens_query(&cfg, "select * from sales.orders")
        .await
        .unwrap_err();
    assert!(t.elapsed() < Duration::from_secs(2), "{:?}", t.elapsed());
    assert!(
        matches!(e, Error::Budget(BudgetExceeded::Time(d)) if d == Duration::from_secs(1)),
        "{e}"
    );
    assert!(e.to_string().contains("1s"), "{e}");
}

#[tokio::test]
async fn memory_limit_is_named() {
    let lake = Lake::new().await;
    let mut cfg = lake.config(None);
    cfg.budget.memory = 1 << 20;
    let e = lens_query(
        &cfg,
        "select array_agg(value) from generate_series(1, 5000000)",
    )
    .await
    .unwrap_err();
    assert!(matches!(e, Error::Budget(BudgetExceeded::Memory(_))), "{e}");
    assert!(e.to_string().contains("budget.memory"));
}

#[tokio::test]
async fn repeated_page_token_stops_listing() {
    let lake = Lake::new().await;
    lake.stub.0.lock().unwrap().loop_page_token = true;
    let lens = Lens::new(&lake.config(None)).unwrap();
    let corr = Correlation::new(None, None);
    let cred = lens.identity().for_cli(&corr).await.unwrap();
    let e = lens.tables(cred, corr, None).await.unwrap_err();
    assert!(e.to_string().contains("same page token twice"), "{e}");
}
