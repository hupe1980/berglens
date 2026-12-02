//! Failure notices to a product's observability management port.

mod support;

use std::sync::{Arc, Mutex};

use axum::routing::post;
use berglens::config::Config;
use berglens::products::Products;
use berglens::server::{AppState, router};
use serde_json::{Value, json};
use support::{Lake, Policy};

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

    let got = got.lock().unwrap().clone();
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
    assert!(
        n["failed"]
            .as_array()
            .unwrap()
            .iter()
            .all(|x| x["blocking"] == true)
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
            r["reports"][0]["restricted"].clone()
        ),
        (json!(false), json!(true)),
        "{r}"
    );
    assert!(got.lock().unwrap().is_empty());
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
    assert!(got.lock().unwrap().is_empty());
}
