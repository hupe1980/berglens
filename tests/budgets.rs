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

#[tokio::test]
async fn collected_rows_count_against_the_memory_limit() {
    let lake = Lake::new().await;
    let mut cfg = lake.config(None);
    cfg.budget.memory = 1 << 20;
    cfg.budget.rows = 10_000_000;
    let e = lens_query(&cfg, "select * from generate_series(1, 1000000)")
        .await
        .unwrap_err();
    assert!(matches!(e, Error::Budget(BudgetExceeded::Memory(_))), "{e}");
}

#[tokio::test]
async fn spilling_stays_within_its_limit() {
    let lake = Lake::new().await;
    let mut cfg = lake.config(None);
    // A sort sets 10 MB aside for each core before it starts.
    let cores = std::thread::available_parallelism().unwrap().get() as u64;
    cfg.budget.memory = (12 * cores).max(100) << 20;
    // Sorts more than fits.
    let n = cfg.budget.memory / 12;
    let sql = &format!(
        "select value from generate_series(1, {n}) order by value desc offset {}",
        n - 1
    );
    lens_query(&cfg, sql).await.unwrap();
    cfg.budget.spill = 1 << 20;
    let e = lens_query(&cfg, sql).await.unwrap_err();
    assert!(matches!(e, Error::Budget(BudgetExceeded::Spill(_))), "{e}");
    cfg.budget.spill = 0;
    let e = lens_query(&cfg, sql).await.unwrap_err();
    assert!(matches!(e, Error::Budget(BudgetExceeded::Memory(_))), "{e}");
}

/// Sorts on many cores want more memory than there is; the answer comes all the same, whatever is
/// sorted: narrow rows, wide rows, a window.
#[tokio::test(flavor = "multi_thread")]
async fn sorts_finish_in_little_memory() {
    let lake = Lake::new().await;
    let mut cfg = lake.config(None);
    cfg.budget.memory = 48 << 20;
    for (sql, last) in [
        (
            "select v from (select value v, value + 1 a, value + 2 b, value + 3 c, value + 4 d \
             from generate_series(1, 2000000)) order by v desc offset 1999999",
            1,
        ),
        (
            "select v from (select value v, repeat(cast(value as varchar), 50) s \
             from generate_series(1000000, 1399999)) order by s desc offset 399999",
            1000000,
        ),
        (
            "select max(r) from (select row_number() over (partition by value % 100 order by \
             value desc) r, value + 1 a, value + 2 b from generate_series(1, 2000000))",
            20000,
        ),
    ] {
        let out = lens_query(&cfg, sql)
            .await
            .unwrap_or_else(|e| panic!("{sql}: {e}"));
        let v = arrow::util::display::array_value_to_string(out.batches[0].column(0), 0).unwrap();
        assert_eq!(v, last.to_string(), "{sql}");
    }
}
