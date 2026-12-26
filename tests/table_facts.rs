//! GET /v1/tables/{ns}/{table}: the table page's facts, loaded under the caller's identity.

mod support;

use berglens::server::{AppState, router};
use serde_json::{Value, json};
use support::{Lake, Policy};

#[tokio::test]
async fn table_facts_under_the_callers_identity() {
    let lake = Lake::new().await;
    lake.policy("", Policy {
        restrictions: Some(json!({"required-row-filter": {"type": "eq", "left": {"type": "reference", "id": 2}, "right": "EU-SECRET"}, "required-column-projections": [{"field-id": 3, "action": "mask-alphanum"}]})),
        only_table: Some("sales.orders".into()),
        ..Default::default()
    });
    let mut c = lake.config(None);
    c.quality.contracts = vec![
        concat!(
            env!("CARGO_MANIFEST_DIR"),
            "/tests/support/orders.odcs.yaml"
        )
        .into(),
    ];
    let app = router(AppState::new(&c).unwrap());
    let l = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let base = format!("http://{}", l.local_addr().unwrap());
    tokio::spawn(async move { axum::serve(l, app).await.unwrap() });

    let t: Value = reqwest::get(format!("{base}/v1/tables/sales/orders"))
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    assert_eq!(t["table"], "sales.orders");
    assert_eq!(t["schema"].as_array().unwrap().len(), 9);
    assert!(
        t["snapshot"]["id"].is_string(),
        "64-bit ids travel as strings"
    );
    assert_eq!(t["restrictions"]["row_filter_columns"], json!(["region"]));
    assert_eq!(
        t["restrictions"]["masks"],
        json!([["email", "mask-alphanum"]])
    );
    assert!(!t.to_string().contains("EU-SECRET"), "no filter literals");
    assert_eq!(t["snapshot"]["summary"], Value::Null, "counts of all rows");
    assert_eq!(t["refs"][0]["records"], Value::Null);
    assert_eq!(t["contracts"][0]["id"], "orders-contract");
    assert_eq!(t["refs"][0]["name"], "main");

    let e: Value = reqwest::get(format!("{base}/v1/tables/sales/events"))
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    let refs: Vec<(&str, &str, &str)> = e["refs"]
        .as_array()
        .unwrap()
        .iter()
        .map(|r| {
            (
                r["name"].as_str().unwrap(),
                r["type"].as_str().unwrap(),
                r["records"].as_str().unwrap(),
            )
        })
        .collect();
    assert_eq!(
        refs,
        [
            ("main", "branch", "6"),
            ("audit", "branch", "9"),
            ("v1", "tag", "3")
        ],
        "main first, each with its row count"
    );
    assert!(e["refs"][1]["snapshot_id"].is_string());

    let r = reqwest::Client::new()
        .get(format!("{base}/v1/tables/sales/orders"))
        .bearer_auth("unknown-token")
        .send()
        .await
        .unwrap();
    assert_eq!(r.status(), 401);
    let body: Value = r.json().await.unwrap();
    assert!(
        body.get("schema").is_none(),
        "a refused caller gets no facts"
    );
}
