//! Failure notices to a product's observability management port.

mod support;

use std::sync::{Arc, Mutex};

use axum::routing::post;
use berglens::config::Config;
use berglens::products::Products;
use berglens::server::{AppState, router};
use serde_json::{Value, json};
use support::{Lake, Policy};

/// Notices are sent in the background: wait until `n` arrived (or a second passed).
async fn settle(got: &Arc<Mutex<Vec<Value>>>, n: usize) -> Vec<Value> {
    for _ in 0..50 {
        if got.lock().unwrap().len() >= n {
            break;
        }
        tokio::time::sleep(std::time::Duration::from_millis(20)).await;
    }
    tokio::time::sleep(std::time::Duration::from_millis(100)).await;
    got.lock().unwrap().clone()
}

/// A webhook receiver that keeps what it gets.
async fn receiver() -> (String, Arc<Mutex<Vec<Value>>>) {
    let got: Arc<Mutex<Vec<Value>>> = Arc::default();
    let sink = got.clone();
    let app = axum::Router::new().route(
        "/hook",
        post(move |axum::Json(v): axum::Json<Value>| {
            let sink = sink.clone();
            async move {
                sink.lock().unwrap().push(v);
                "ok"
            }
        }),
    );
    let l = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let url = format!("http://{}/hook", l.local_addr().unwrap());
    tokio::spawn(async move { axum::serve(l, app).await.unwrap() });
    (url, got)
}

fn product(dir: &tempfile::TempDir, hook: &str) -> std::path::PathBuf {
    let text = std::fs::read_to_string(concat!(
        env!("CARGO_MANIFEST_DIR"),
        "/tests/support/sales.odps.yaml"
    ))
    .unwrap();
    let path = dir.path().join("sales.odps.yaml");
    std::fs::write(
        &path,
        format!("{text}managementPorts:\n  - {{name: alerts, content: observability, type: rest, url: \"{hook}\"}}\n"),
    )
    .unwrap();
    path
}

fn config(lake: &Lake, product: std::path::PathBuf) -> Config {
    let mut c = lake.config(None);
    c.quality.contracts = vec![
        concat!(
            env!("CARGO_MANIFEST_DIR"),
            "/tests/support/orders.odcs.yaml"
        )
        .into(),
        concat!(
            env!("CARGO_MANIFEST_DIR"),
            "/tests/support/events.odcs.yaml"
        )
        .into(),
    ];
    c.quality.products = vec![product];
    c
}

async fn check(base: &str, table: &str, bearer: Option<&str>) -> Value {
    let mut r = reqwest::Client::new()
        .post(format!("{base}/v1/quality/check"))
        .json(&json!({"table": table}));
    if let Some(b) = bearer {
        r = r.bearer_auth(b);
    }
    r.send().await.unwrap().json().await.unwrap()
}

async fn spawn(c: &Config) -> String {
    let app = router(AppState::new(c).unwrap());
    let l = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let base = format!("http://{}", l.local_addr().unwrap());
    tokio::spawn(async move { axum::serve(l, app).await.unwrap() });
    base
}

#[tokio::test]
async fn a_failing_table_notifies_its_owner_once() {
    let lake = Lake::new().await;
    let (hook, got) = receiver().await;
    let dir = tempfile::tempdir().unwrap();
    let base = spawn(&config(&lake, product(&dir, &hook))).await;

    let r = check(&base, "sales.orders", None).await;
    assert_eq!(r["reports"][0]["publishable"], false, "{r}");
    check(&base, "sales.orders", None).await;
    check(&base, "sales.events", None).await; // publishable: nothing to say

    let got = settle(&got, 1).await;
    assert_eq!(got.len(), 1, "one notice for one failing snapshot: {got:?}");
    let n = &got[0];
    assert_eq!(
        (
            n["product"].clone(),
            n["table"].clone(),
            n["contract"].clone()
        ),
        (
            json!("sales"),
            json!("sales.orders"),
            json!("orders-contract")
        )
    );
    assert!(n["snapshot_id"].is_string());
    let text = n["text"].as_str().unwrap();
    assert!(
        text.starts_with("❌ sales.orders is not publishable under orders-contract"),
        "{text}"
    );
    assert!(
        text.contains("orders.region.duplicates 8 (expected = 0)"),
        "{text}"
    );
    let failed = n["failed"].as_array().unwrap();
    assert!(!failed.is_empty());
    assert!(
        failed.iter().all(|x| x.get("message").is_none()),
        "no engine text, which can quote row values: {n}"
    );
    assert!(
        !n.to_string().contains("user1@example.org"),
        "no sample values"
    );
}

/// A restricted caller's numbers describe their rows, not the table: no notice.
#[tokio::test]
async fn restricted_runs_never_notify() {
    let lake = Lake::new().await;
    lake.policy(
        "eu",
        Policy {
            restrictions: Some(json!({"required-row-filter": {"type": "eq", "left": {"type": "reference", "id": 2}, "right": "EU"}})),
            only_table: Some("sales.orders".into()),
            ..Default::default()
        },
    );
    let (hook, got) = receiver().await;
    let dir = tempfile::tempdir().unwrap();
    let base = spawn(&config(&lake, product(&dir, &hook))).await;
    let r = check(&base, "sales.orders", Some("eu")).await;
    assert_eq!(
        (
            r["reports"][0]["publishable"].clone(),
            r["reports"][0]["coverage"].clone()
        ),
        (json!(false), json!("restricted")),
        "{r}"
    );
    assert!(settle(&got, 1).await.is_empty());
}

#[test]
fn plain_http_to_a_remote_receiver_does_not_load() {
    let dir = tempfile::tempdir().unwrap();
    let e = Products::load(&[product(&dir, "http://hooks.example/x")])
        .unwrap_err()
        .to_string();
    assert!(e.contains("hooks.example") && e.contains("https"), "{e}");
    assert!(Products::load(&[product(&dir, "https://hooks.example/x")]).is_ok());
}

/// Webhook URLs carry secrets: no API shows them.
#[tokio::test]
async fn alert_urls_are_never_shown() {
    let lake = Lake::new().await;
    let dir = tempfile::tempdir().unwrap();
    let base = spawn(&config(
        &lake,
        product(&dir, "https://hooks.example/T000/SECRET"),
    ))
    .await;
    let v: Value = reqwest::get(format!("{base}/v1/products"))
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    assert_eq!(v["products"][0]["alerts"], true);
    assert!(!v.to_string().contains("SECRET"), "{v}");
    let p = Products::load(&[dir.path().join("sales.odps.yaml")]).unwrap();
    assert!(
        !serde_json::to_string(&p.all()[0])
            .unwrap()
            .contains("SECRET")
    );
}

/// A caller who cannot load the table learns nothing about it — and pages nobody.
#[tokio::test]
async fn a_caller_who_cannot_load_the_table_notifies_nobody() {
    let lake = Lake::new().await;
    lake.policy(
        "hid",
        Policy {
            hidden: vec!["sales.orders".into()],
            ..Default::default()
        },
    );
    let (hook, got) = receiver().await;
    let dir = tempfile::tempdir().unwrap();
    let base = spawn(&config(&lake, product(&dir, &hook))).await;
    let r = check(&base, "sales.orders", Some("hid")).await;
    assert_eq!(r["reports"][0]["publishable"], false, "{r}");
    assert!(settle(&got, 1).await.is_empty());
}

/// A receiver that answers 500 to the first notice, then 200.
async fn flaky_receiver() -> (String, Arc<Mutex<Vec<Value>>>) {
    let got: Arc<Mutex<Vec<Value>>> = Arc::default();
    let sink = got.clone();
    let calls = Arc::new(std::sync::atomic::AtomicUsize::new(0));
    let app = axum::Router::new().route(
        "/hook",
        post(move |axum::Json(v): axum::Json<Value>| {
            let (sink, calls) = (sink.clone(), calls.clone());
            async move {
                if calls.fetch_add(1, std::sync::atomic::Ordering::SeqCst) == 0 {
                    return axum::http::StatusCode::INTERNAL_SERVER_ERROR;
                }
                sink.lock().unwrap().push(v);
                axum::http::StatusCode::OK
            }
        }),
    );
    let l = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let url = format!("http://{}/hook", l.local_addr().unwrap());
    tokio::spawn(async move { axum::serve(l, app).await.unwrap() });
    (url, got)
}

/// A notice the receiver did not take is sent again by the next check.
#[tokio::test]
async fn a_failed_delivery_is_retried() {
    let lake = Lake::new().await;
    let (hook, got) = flaky_receiver().await;
    let dir = tempfile::tempdir().unwrap();
    let base = spawn(&config(&lake, product(&dir, &hook))).await;
    check(&base, "sales.orders", None).await;
    assert!(
        settle(&got, 1).await.is_empty(),
        "the first delivery failed"
    );
    check(&base, "sales.orders", None).await;
    assert_eq!(settle(&got, 1).await.len(), 1);
}

/// History picked by snapshot id, and rules that could not run, are not news.
#[tokio::test]
async fn history_and_errors_notify_nobody() {
    let lake = Lake::new().await;
    let (hook, got) = receiver().await;
    let dir = tempfile::tempdir().unwrap();
    let mut c = config(&lake, product(&dir, &hook));
    // A contract for events whose only blocking rule cannot be evaluated.
    let broken = dir.path().join("broken.odcs.yaml");
    std::fs::write(
        &broken,
        "apiVersion: v3.2.0\nkind: DataContract\nid: events-contract\nversion: 1.0.0\nservers:\n  - {server: lake, type: iceberg, namespace: sales}\nschema:\n  - name: events\n    quality:\n      - {id: broken, type: sql, query: \"SELECT 'x' FROM {object}\", mustBe: 0}\n",
    )
    .unwrap();
    c.quality.contracts = vec![
        concat!(
            env!("CARGO_MANIFEST_DIR"),
            "/tests/support/orders.odcs.yaml"
        )
        .into(),
        broken,
    ];
    let base = spawn(&c).await;
    let r = check(&base, "sales.events", None).await;
    assert_eq!(r["reports"][0]["publishable"], false, "{r}");
    // An old snapshot of the failing orders table, picked by id.
    let lens = berglens::session::Lens::new(&c).unwrap();
    let corr = berglens::trace::Correlation::new(None, None);
    let cred = lens.identity().for_cli(&corr).await.unwrap();
    let t = lens
        .load_table(cred, corr, &["sales".to_string()], "orders")
        .await
        .unwrap();
    let id = t.metadata.current_snapshot().unwrap().snapshot_id();
    let r: Value = reqwest::Client::new()
        .post(format!("{base}/v1/quality/check"))
        .json(&json!({"table": "sales.orders", "ref": format!("snapshot-id={id}")}))
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    assert_eq!(r["reports"][0]["publishable"], false, "{r}");
    assert!(
        settle(&got, 1).await.is_empty(),
        "{:?}",
        got.lock().unwrap()
    );
}

/// Service identity, checking every 200 ms.
fn scheduled(mut c: Config, lake: &Lake) -> Config {
    lake.policy("svc", Policy::default());
    c.identity.mode = Some(berglens::config::IdentityMode::Service);
    c.identity.token = Some(berglens::secret::Secret::new("svc"));
    c
}

/// The scheduler is the only check most tables get: a notice that did not arrive is sent again
/// although the snapshot stays the same.
#[tokio::test]
async fn the_scheduler_retries_a_failed_notice() {
    let lake = Lake::new().await;
    let (hook, got) = flaky_receiver().await;
    let dir = tempfile::tempdir().unwrap();
    let c = scheduled(config(&lake, product(&dir, &hook)), &lake);
    tokio::spawn(berglens::server::schedule_checks(
        AppState::new(&c).unwrap(),
        std::time::Duration::from_millis(200),
    ));
    let got = {
        for _ in 0..100 {
            if !got.lock().unwrap().is_empty() {
                break;
            }
            tokio::time::sleep(std::time::Duration::from_millis(50)).await;
        }
        settle(&got, 1).await
    };
    assert_eq!(got.len(), 1, "{got:?}");
}

/// A table that could not be read is checked again; a table with two contracts is checked once.
#[tokio::test]
async fn the_scheduler_checks_again_after_a_failed_read_and_once_per_table() {
    let lake = Lake::new().await;
    let dir = tempfile::tempdir().unwrap();
    let write = |id: &str| {
        let path = dir.path().join(format!("{id}.odcs.yaml"));
        std::fs::write(
            &path,
            format!("apiVersion: v3.2.0\nkind: DataContract\nid: {id}\nversion: 1.0.0\nservers:\n  - {{server: lake, type: iceberg, namespace: sales}}\nschema:\n  - name: orders\n    quality:\n      - {{id: max, type: sql, query: \"SELECT MAX(id) FROM {{object}}\", mustBe: 10}}\n"),
        )
        .unwrap();
        path
    };
    let jsonl = dir.path().join("l.jsonl");
    let mut c = lake.config(None);
    c.quality.contracts = vec![write("one"), write("two")];
    c.lineage.jsonl = Some(jsonl.clone());
    let c = scheduled(c, &lake);
    // The data file is gone for the first ticks.
    let (file, _) = lake.orders_data_file().await;
    let file = file.trim_start_matches("file://").to_string();
    std::fs::rename(&file, format!("{file}.away")).unwrap();
    tokio::spawn(berglens::server::schedule_checks(
        AppState::new(&c).unwrap(),
        std::time::Duration::from_millis(200),
    ));
    let events = || -> Vec<Value> {
        std::fs::read_to_string(&jsonl)
            .unwrap_or_default()
            .lines()
            .map(|l| serde_json::from_str(l).unwrap())
            .collect()
    };
    let count = |kind: &str| events().iter().filter(|e| e["eventType"] == kind).count();
    let wait = async |kind: &str| {
        for _ in 0..100 {
            if count(kind) > 0 {
                break;
            }
            tokio::time::sleep(std::time::Duration::from_millis(50)).await;
        }
    };
    wait("FAIL").await;
    assert!(
        count("FAIL") > 0 && count("COMPLETE") == 0,
        "{:?}",
        events()
    );
    std::fs::rename(format!("{file}.away"), &file).unwrap();
    wait("COMPLETE").await;
    tokio::time::sleep(std::time::Duration::from_millis(700)).await;
    assert_eq!(count("COMPLETE"), 2, "one run per contract, then quiet");
}

/// Two contracts with a freshness SLA: each runs once per tick, not once per contract and tick.
#[tokio::test]
async fn one_run_per_table_and_tick() {
    let lake = Lake::new().await;
    let dir = tempfile::tempdir().unwrap();
    let paths: Vec<_> = ["one", "two"]
        .iter()
        .map(|id| {
            let path = dir.path().join(format!("{id}.odcs.yaml"));
            std::fs::write(
                &path,
                format!("apiVersion: v3.2.0\nkind: DataContract\nid: {id}\nversion: 1.0.0\nservers:\n  - {{server: lake, type: iceberg, namespace: sales}}\nschema:\n  - name: orders\nslaProperties:\n  - {{property: latency, value: 1, unit: d}}\n"),
            )
            .unwrap();
            path
        })
        .collect();
    let jsonl = dir.path().join("l.jsonl");
    let mut c = lake.config(None);
    c.quality.contracts = paths;
    c.lineage.jsonl = Some(jsonl.clone());
    let c = scheduled(c, &lake);
    // One tick only: the next is an hour away.
    tokio::spawn(berglens::server::schedule_checks(
        AppState::new(&c).unwrap(),
        std::time::Duration::from_secs(3600),
    ));
    tokio::time::sleep(std::time::Duration::from_secs(2)).await;
    let n = std::fs::read_to_string(&jsonl).unwrap().lines().count();
    assert_eq!(n, 2, "one event per contract");
}

/// A contract saved while the snapshot stays the same: checked at once although the next interval is
/// an hour away, and the owner hears of rules no notice named before.
#[tokio::test]
async fn a_changed_contract_is_checked_at_once() {
    let lake = Lake::new().await;
    let (hook, got) = receiver().await;
    let dir = tempfile::tempdir().unwrap();
    let contract = dir.path().join("orders.odcs.yaml");
    let write = |rules: &[(&str, u32)]| {
        let rules: String = rules
            .iter()
            .map(|(id, max)| {
                format!("      - {{id: {id}, type: sql, query: \"SELECT MAX(id) FROM {{object}}\", mustBe: {max}}}\n")
            })
            .collect();
        std::fs::write(
            &contract,
            format!("apiVersion: v3.2.0\nkind: DataContract\nid: orders-contract\nversion: 1.0.0\nservers:\n  - {{server: lake, type: iceberg, namespace: sales}}\nschema:\n  - name: orders\n    quality:\n{rules}"),
        )
        .unwrap();
    };
    write(&[("right", 10)]);
    let mut c = config(&lake, product(&dir, &hook));
    c.quality.contracts = vec![contract.clone()];
    let c = scheduled(c, &lake);
    let state = AppState::new(&c).unwrap();
    tokio::spawn(berglens::server::schedule_checks(
        state.clone(),
        std::time::Duration::from_secs(3600),
    ));
    tokio::spawn(berglens::server::watch_definitions(
        state,
        std::time::Duration::from_millis(100),
    ));
    assert!(settle(&got, 1).await.is_empty(), "it passes");
    write(&[("right", 10), ("wrong", 11)]);
    assert_eq!(settle(&got, 1).await.len(), 1);
    // The same rules again: checked, and no news.
    write(&[("wrong", 11), ("right", 10)]);
    assert_eq!(settle(&got, 2).await.len(), 1);
    write(&[("wrong", 11), ("wrong.too", 12)]);
    let got = settle(&got, 2).await;
    assert_eq!(got.len(), 2, "{got:?}");
    assert_eq!(got[1]["failed"].as_array().unwrap().len(), 2, "{got:?}");
}

/// A table dropped and created again may have the old snapshot id. It is checked and reported as the
/// new table it is.
#[tokio::test]
async fn a_recreated_table_is_news() {
    let lake = Lake::new().await;
    let (hook, got) = receiver().await;
    let dir = tempfile::tempdir().unwrap();
    let c = scheduled(config(&lake, product(&dir, &hook)), &lake);
    tokio::spawn(berglens::server::schedule_checks(
        AppState::new(&c).unwrap(),
        std::time::Duration::from_millis(200),
    ));
    let wait = async |n: usize| {
        for _ in 0..100 {
            if got.lock().unwrap().len() >= n {
                break;
            }
            tokio::time::sleep(std::time::Duration::from_millis(50)).await;
        }
        // Two more ticks: nothing is said twice.
        tokio::time::sleep(std::time::Duration::from_millis(500)).await;
        got.lock().unwrap().clone()
    };
    assert_eq!(wait(1).await.len(), 1);
    let uuid = "11111111-2222-3333-4444-555555555555";
    lake.edit_metadata("sales", "orders", |m| m["table-uuid"] = json!(uuid));
    let got = wait(2).await;
    assert_eq!(got.len(), 2, "{got:?}");
    assert_eq!(got[0]["snapshot_id"], got[1]["snapshot_id"]);
    assert_ne!(got[0]["table_uuid"], got[1]["table_uuid"]);
    assert_eq!(got[1]["table_uuid"], uuid);
}
