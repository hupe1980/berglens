//! Arrow Flight SQL: per-call identity, restrictions, read-only, budgets.

mod support;

use std::sync::Arc;
use std::time::Duration;

use arrow::array::{AsArray, Int64Array};
use arrow::record_batch::RecordBatch;
use arrow_flight::sql::client::FlightSqlServiceClient;
use berglens::config::{Config, IdentityMode};
use berglens::secret::Secret;
use berglens::session::Lens;
use futures::TryStreamExt;
use serde_json::json;
use support::{AUDIENCE, Lake, Policy, token};
use tokio::sync::Semaphore;
use tonic::transport::Channel;

async fn spawn(cfg: &Config) -> String {
    spawn_with(cfg, Arc::new(Semaphore::new(4))).await
}

async fn spawn_with(cfg: &Config, slots: Arc<Semaphore>) -> String {
    let l = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
    let addr = l.local_addr().unwrap();
    let lens = Lens::new(cfg).unwrap();
    tokio::spawn(async move { berglens::flight::serve(lens, l, slots).await.unwrap() });
    tokio::time::sleep(Duration::from_millis(150)).await;
    format!("http://{addr}")
}

async fn run(
    url: &str,
    bearer: Option<&str>,
    sql: &str,
) -> Result<Vec<RecordBatch>, tonic::Status> {
    let ch = Channel::from_shared(url.to_string())
        .unwrap()
        .connect()
        .await
        .unwrap();
    let mut c = FlightSqlServiceClient::new(ch);
    if let Some(b) = bearer {
        c.set_header("authorization", format!("Bearer {b}"));
    }
    let info = c
        .execute(sql.to_string(), None)
        .await
        .map_err(|e| tonic::Status::unknown(e.to_string()))?;
    let mut out = Vec::new();
    for ep in info.endpoint {
        let stream = c
            .do_get(ep.ticket.unwrap())
            .await
            .map_err(|e| tonic::Status::unknown(e.to_string()))?;
        out.extend(
            stream
                .try_collect::<Vec<_>>()
                .await
                .map_err(|e| tonic::Status::unknown(e.to_string()))?,
        );
    }
    Ok(out)
}

fn exchange(lake: &Lake) -> Config {
    let mut c = lake.config(None);
    c.identity.mode = Some(IdentityMode::Exchange);
    c.identity.issuer = Some(lake.issuer());
    c.identity.audience = Some(AUDIENCE.into());
    c.identity.client_id = Some("berglens".into());
    c.identity.client_secret = Some(Secret::new("s"));
    c
}

#[tokio::test]
async fn query_over_flight_sql() {
    let lake = Lake::new().await;
    let url = spawn(&lake.config(None)).await;
    let b = run(&url, None, "select count(*) as n from sales.orders")
        .await
        .unwrap();
    assert_eq!(
        b[0].column(0)
            .as_any()
            .downcast_ref::<Int64Array>()
            .unwrap()
            .value(0),
        10
    );
}

#[tokio::test]
async fn unauthenticated_calls_are_refused_before_the_catalog() {
    let lake = Lake::new().await;
    let url = spawn(&exchange(&lake)).await;
    for t in [None, Some(token(&lake.issuer(), "elsewhere", "eve", 300))] {
        let e = run(&url, t.as_deref(), "select 1 from sales.orders")
            .await
            .unwrap_err();
        assert!(
            e.message().to_lowercase().contains("unauthenticated")
                || e.message().contains("invalid token")
                || e.message().contains("missing bearer"),
            "{e}"
        );
    }
    assert!(lake.recorded().iter().all(|r| !r.path.starts_with("/v1/")));
}

#[tokio::test]
async fn each_call_has_its_own_identity_and_restrictions() {
    let lake = Lake::new().await;
    let f = |r: &str| json!({"required-row-filter": {"type": "eq", "left": {"type": "reference", "id": 2}, "right": r}, "required-column-projections": [{"field-id": 3, "action": "mask-alphanum"}]});
    lake.policy(
        "exchanged-ann",
        Policy {
            restrictions: Some(f("EU")),
            only_table: Some("orders".into()),
            ..Default::default()
        },
    );
    lake.policy(
        "exchanged-bob",
        Policy {
            restrictions: Some(f("US")),
            only_table: Some("orders".into()),
            ..Default::default()
        },
    );
    let url = spawn(&exchange(&lake)).await;
    let ann = token(&lake.issuer(), AUDIENCE, "ann", 300);
    let bob = token(&lake.issuer(), AUDIENCE, "bob", 300);
    for (t, want) in [(&ann, "EU"), (&bob, "US"), (&ann, "EU")] {
        let b = run(
            &url,
            Some(t),
            "select distinct region, min(email) as e from sales.orders group by region",
        )
        .await
        .unwrap();
        assert_eq!(b[0].column(0).as_string::<i32>().value(0), want);
        assert!(
            b[0].column(1)
                .as_string::<i32>()
                .value(0)
                .starts_with("xxxx")
        );
    }
}

#[tokio::test]
async fn writes_and_files_are_refused_and_budgets_apply() {
    let lake = Lake::new().await;
    let mut cfg = lake.config(None);
    cfg.budget.rows = 3;
    let url = spawn(&cfg).await;
    for sql in [
        "insert into sales.orders select * from sales.orders",
        "create table x as select 1",
        "copy (select 1) to '/tmp/x.csv'",
        "set datafusion.execution.batch_size = 1",
        "select * from '/etc/passwd'",
    ] {
        assert!(run(&url, None, sql).await.is_err(), "{sql}");
    }
    let e = run(&url, None, "select * from sales.orders")
        .await
        .unwrap_err();
    assert!(e.message().contains("budget.rows"), "{e}");
    assert!(
        run(&url, None, "select * from sales.orders limit 3")
            .await
            .is_ok()
    );
}

#[tokio::test(flavor = "multi_thread")]
async fn a_result_being_sent_holds_its_slot() {
    let lake = Lake::new().await;
    let slots = Arc::new(Semaphore::new(1));
    let mut cfg = lake.config(None);
    cfg.budget.rows = 100_000_000;
    let url = spawn_with(&cfg, slots.clone()).await;
    let ch = Channel::from_shared(url).unwrap().connect().await.unwrap();
    let mut c = FlightSqlServiceClient::new(ch);
    let info = c
        .execute("select * from generate_series(1, 50000000)".into(), None)
        .await
        .unwrap();
    let ticket = info.endpoint[0].ticket.clone().unwrap();
    let mut stream = c.do_get(ticket).await.unwrap();
    assert!(stream.try_next().await.unwrap().is_some());
    assert_eq!(slots.available_permits(), 0, "still sending");
    drop(stream);
    drop(c);
    for _ in 0..100 {
        if slots.available_permits() == 1 {
            return;
        }
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
    panic!("the slot was not given back");
}

#[tokio::test(flavor = "multi_thread")]
async fn only_metadata_calls_list_the_catalog() {
    let lake = Lake::new().await;
    let url = spawn(&lake.config(None)).await;
    run(&url, None, "select count(*) from sales.orders")
        .await
        .unwrap();
    let lists = |lake: &Lake| {
        lake.recorded()
            .iter()
            .filter(|r| r.path == "/v1/namespaces" || r.path.ends_with("/tables"))
            .count()
    };
    assert_eq!(lists(&lake), 0);
    let out = run(
        &url,
        None,
        "select table_name from information_schema.tables where table_schema = 'sales'",
    )
    .await
    .unwrap();
    assert_eq!(out.iter().map(|b| b.num_rows()).sum::<usize>(), 3);
    assert!(lists(&lake) > 0);
}

/// The same second run as over HTTP: sorts that want more memory than there is still answer.
#[tokio::test(flavor = "multi_thread")]
async fn sorts_finish_in_little_memory() {
    let lake = Lake::new().await;
    let mut c = lake.config(None);
    c.budget.memory = 48 << 20;
    let url = spawn(&c).await;
    let sql = "select v from (select value v, repeat(cast(value as varchar), 50) s \
               from generate_series(1000000, 1399999)) order by s desc offset 399999";
    let b = run(&url, None, sql).await.unwrap();
    let v = b.iter().find(|b| b.num_rows() > 0).unwrap();
    assert_eq!(
        v.column(0)
            .as_primitive::<arrow::datatypes::Int64Type>()
            .value(0),
        1000000
    );
}

/// Who stops reading keeps nothing: at the deadline the slot is free for others, and what the
/// reader finds later is an error, not a result that looks complete.
#[tokio::test(flavor = "multi_thread")]
async fn a_client_that_stops_reading_loses_its_slot() {
    let lake = Lake::new().await;
    let slots = Arc::new(Semaphore::new(1));
    let mut cfg = lake.config(None);
    cfg.budget.rows = 1_000_000_000;
    cfg.budget.timeout = Duration::from_secs(2);
    let url = spawn_with(&cfg, slots.clone()).await;
    let ch = Channel::from_shared(url.clone())
        .unwrap()
        .connect()
        .await
        .unwrap();
    let mut c = FlightSqlServiceClient::new(ch);
    let info = c
        .execute("select * from generate_series(1, 500000000)".into(), None)
        .await
        .unwrap();
    let ticket = info.endpoint[0].ticket.clone().unwrap();
    let mut stalled = c.do_get(ticket).await.unwrap();
    assert!(stalled.try_next().await.unwrap().is_some());
    assert_eq!(slots.available_permits(), 0);
    tokio::time::sleep(Duration::from_millis(2500)).await;
    assert_eq!(slots.available_permits(), 1, "given back at the deadline");
    run(&url, None, "select 1").await.unwrap();
    let rest = stalled.try_collect::<Vec<_>>().await;
    let e = rest.unwrap_err().to_string();
    assert!(e.contains("time limit"), "{e}");
}

/// A full server says so within the time budget, and only to callers it knows.
#[tokio::test(flavor = "multi_thread")]
async fn waiting_for_a_slot_ends() {
    let lake = Lake::new().await;
    let mut cfg = exchange(&lake);
    cfg.budget.timeout = Duration::from_millis(400);
    lake.policy("exchanged-ann", Policy::default());
    let url = spawn_with(&cfg, Arc::new(Semaphore::new(0))).await;
    let ann = token(&lake.issuer(), AUDIENCE, "ann", 300);
    let wait = |t| tokio::time::timeout(Duration::from_secs(5), t);
    let e = wait(run(&url, Some(&ann), "select 1"))
        .await
        .expect("an answer")
        .unwrap_err();
    assert!(e.message().contains("max_concurrent"), "{e}");
    let e = wait(run(&url, None, "select 1"))
        .await
        .expect("an answer")
        .unwrap_err();
    assert!(e.message().contains("missing bearer"), "{e}");
}
