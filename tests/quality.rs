//! ODCS checks against the lake, the verdict, OpenLineage output and the scheduler.

mod support;

use std::collections::HashMap;
use std::time::Duration;

use berglens::config::{Config, IdentityMode};
use berglens::quality::{Contracts, Status, TableReport};
use berglens::secret::Secret;
use berglens::server::{AppState, router};
use berglens::session::Lens;
use berglens::trace::Correlation;
use serde_json::{Value, json};
use support::{Lake, Policy};

const CONTRACT: &str = concat!(
    env!("CARGO_MANIFEST_DIR"),
    "/tests/support/orders.odcs.yaml"
);

fn cfg(lake: &Lake) -> Config {
    let mut c = lake.config(None);
    c.quality.contracts = vec![CONTRACT.into()];
    c
}

async fn check(c: &Config) -> TableReport {
    let lens = Lens::new(c).unwrap();
    let corr = Correlation::new(None, None);
    let cred = lens.identity().for_cli(&corr).await.unwrap();
    let contracts = Contracts::load(&c.quality.contracts).unwrap();
    lens.check(&contracts, None, None, None, cred, corr)
        .await
        .unwrap()
        .remove(0)
}

#[tokio::test]
async fn contract_matrix() {
    let lake = Lake::new().await;
    let r = check(&cfg(&lake)).await;
    let by: HashMap<&str, &berglens::quality::RuleResult> =
        r.results.iter().map(|x| (x.rule.as_str(), x)).collect();
    let st = |id: &str| {
        by.get(id)
            .unwrap_or_else(|| panic!("no {id}: {:?}", by.keys()))
            .status
    };
    assert_eq!(r.table, "sales.orders");
    assert_eq!(st("orders.id.required"), Status::Passed);
    assert_eq!(st("orders.id.unique"), Status::Passed);
    assert_eq!(st("orders.rows"), Status::Passed);
    assert_eq!(
        by["orders.rows"].source, "metadata",
        "rowCount from the snapshot summary"
    );
    assert_eq!(by["orders.rows"].actual, Some(10.0));
    assert_eq!(st("orders.region.valid"), Status::Passed);
    assert_eq!(st("orders.region.eu_only"), Status::Failed);
    assert!(!by["orders.region.eu_only"].blocking);
    assert_eq!(by["orders.region.eu_only"].actual, Some(50.0));
    assert_eq!(st("orders.email.pattern"), Status::Passed);
    assert_eq!(st("orders.region.duplicates"), Status::Failed);
    assert_eq!(by["orders.region.duplicates"].actual, Some(8.0));
    assert_eq!(st("orders.amount.max"), Status::Passed);
    for bad in [
        "orders.amount.string",
        "orders.amount.delete",
        "orders.amount.file",
    ] {
        assert_eq!(st(bad), Status::Error, "{bad}: {:?}", by[bad].message);
    }
    assert_eq!(st("orders.text"), Status::Skipped);
    assert!(!r.publishable);
}

#[tokio::test]
async fn restricted_caller_counts_by_scan() {
    let lake = Lake::new().await;
    lake.policy("", Policy { restrictions: Some(json!({"required-row-filter": {"type": "eq", "left": {"type": "reference", "id": 2}, "right": "EU"}})), only_table: Some("orders".into()), ..Default::default() });
    let r = check(&cfg(&lake)).await;
    let rows = r.results.iter().find(|x| x.rule == "orders.rows").unwrap();
    assert_eq!((rows.source, rows.actual), ("scan", Some(5.0)));
    assert!(r.restricted);
}

#[tokio::test]
async fn verdict_and_lineage_events() {
    let lake = Lake::new().await;
    let dir = tempfile::tempdir().unwrap();
    let jsonl = dir.path().join("lineage.jsonl");
    let mut c = cfg(&lake);
    c.lineage.jsonl = Some(jsonl.clone());
    let app = router(AppState::new(&c).unwrap());
    let l = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let base = format!("http://{}", l.local_addr().unwrap());
    tokio::spawn(async move { axum::serve(l, app).await.unwrap() });
    let v: Value = reqwest::get(format!("{base}/v1/quality/verdict?table=sales.orders"))
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    assert_eq!(v["publishable"], false, "{v}");
    assert!(
        v["failed"]
            .as_array()
            .unwrap()
            .iter()
            .any(|f| f["rule"] == "orders.region.duplicates")
    );
    assert!(
        !v["failed"]
            .as_array()
            .unwrap()
            .iter()
            .any(|f| f["rule"] == "orders.region.eu_only"),
        "warnings do not block"
    );
    let line = std::fs::read_to_string(&jsonl).unwrap();
    let ev: Value = serde_json::from_str(line.lines().next().unwrap()).unwrap();
    for k in [
        "eventType",
        "eventTime",
        "producer",
        "schemaURL",
        "run",
        "job",
        "inputs",
    ] {
        assert!(ev.get(k).is_some(), "missing {k}: {ev}");
    }
    assert_eq!(ev["eventType"], "FAIL", "rules errored");
    let input = &ev["inputs"][0];
    assert_eq!(input["name"], "sales.orders");
    assert!(input["facets"]["version"]["datasetVersion"].is_string());
    let a = input["facets"]["dataQualityAssertions"]["assertions"]
        .as_array()
        .unwrap();
    assert!(
        a.iter()
            .any(|x| x["assertion"] == "orders.region.duplicates"
                && x["success"] == false
                && x["actual"] == "8")
    );
    assert!(!line.contains("user1@example.org"), "no sample values");
}

#[tokio::test]
async fn remote_plain_http_lineage_url_is_refused() {
    let lake = Lake::new().await;
    let mut c = cfg(&lake);
    c.lineage.url = Some("http://marquez.example/api/v1/lineage".into());
    assert!(berglens::lineage::Sinks::new(&c.lineage).is_err());
}

#[tokio::test]
async fn scheduler_checks_only_when_the_snapshot_changes() {
    let lake = Lake::new().await;
    lake.policy("svc", Policy::default());
    let dir = tempfile::tempdir().unwrap();
    let jsonl = dir.path().join("l.jsonl");
    let mut c = cfg(&lake);
    c.identity.mode = Some(IdentityMode::Service);
    c.identity.token = Some(Secret::new("svc"));
    c.lineage.jsonl = Some(jsonl.clone());
    let state = AppState::new(&c).unwrap();
    tokio::spawn(berglens::server::schedule_checks(
        state,
        Duration::from_millis(300),
    ));
    tokio::time::sleep(Duration::from_millis(1200)).await;
    let n = std::fs::read_to_string(&jsonl).unwrap().lines().count();
    assert_eq!(
        n, 1,
        "one run for the one table; later ticks see the same snapshot"
    );
}

/// Checking everything (the Health page) runs live for each caller: no caller sees another's
/// aggregates.
#[tokio::test]
async fn check_all_is_computed_per_caller() {
    let lake = Lake::new().await;
    lake.policy(
        "eu",
        Policy {
            restrictions: Some(json!({"required-row-filter": {"type": "eq", "left": {"type": "reference", "id": 2}, "right": "EU"}})),
            only_table: Some("sales.orders".into()),
            ..Default::default()
        },
    );
    let mut c = cfg(&lake);
    c.quality.contracts.push(
        concat!(
            env!("CARGO_MANIFEST_DIR"),
            "/tests/support/events.odcs.yaml"
        )
        .into(),
    );
    let app = router(AppState::new(&c).unwrap());
    let l = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let base = format!("http://{}", l.local_addr().unwrap());
    tokio::spawn(async move { axum::serve(l, app).await.unwrap() });
    let all = |token: Option<&'static str>| {
        let base = base.clone();
        async move {
            let mut r = reqwest::Client::new()
                .post(format!("{base}/v1/quality/check"))
                .json(&json!({}));
            if let Some(t) = token {
                r = r.bearer_auth(t);
            }
            r.send().await.unwrap().json::<Value>().await.unwrap()
        }
    };
    let rows = |v: &Value| -> (bool, Value) {
        let orders = v["reports"]
            .as_array()
            .unwrap()
            .iter()
            .find(|r| r["table"] == "sales.orders")
            .unwrap();
        let n = orders["results"]
            .as_array()
            .unwrap()
            .iter()
            .find(|x| x["rule"] == "orders.rows")
            .unwrap()["actual"]
            .clone();
        (orders["restricted"].as_bool().unwrap(), n)
    };
    let everyone = all(None).await;
    assert_eq!(
        everyone["reports"].as_array().unwrap().len(),
        2,
        "{everyone}"
    );
    assert_eq!(rows(&everyone), (false, json!(10.0)));
    assert_eq!(rows(&all(Some("eu")).await), (true, json!(5.0)));
    assert_eq!(
        rows(&all(None).await),
        (false, json!(10.0)),
        "nothing carried over"
    );
}
