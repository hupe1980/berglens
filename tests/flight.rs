//! Arrow Flight SQL: per-call identity, restrictions, read-only, budgets.

mod support;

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
use tonic::transport::Channel;

async fn spawn(cfg: &Config) -> String {
    let l = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
    let addr = l.local_addr().unwrap();
    drop(l);
    let lens = Lens::new(cfg).unwrap();
    tokio::spawn(async move { berglens::flight::serve(lens, addr, 4).await.unwrap() });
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
