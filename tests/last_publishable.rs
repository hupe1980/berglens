//! The newest snapshot of main that passes its contract: found by walking history, bounded, and
//! never reported as if it were news.

mod support;

use std::sync::{Arc, Mutex};

use berglens::config::Config;
use berglens::quality::Contracts;
use berglens::server::{AppState, router};
use berglens::session::Lens;
use berglens::trace::Correlation;
use serde_json::{Value, json};
use support::Lake;

/// `main` (6 rows) fails, its parent (3 rows) passes; v1 is that parent.
const CONTRACT: &str = r#"
apiVersion: v3.2.0
kind: DataContract
id: events-small
version: 1.0.0
servers:
  - {server: lake, type: iceberg, namespace: sales}
schema:
  - name: events
    quality:
      - {id: events.small, metric: rowCount, mustBeLessOrEqualTo: 3}
"#;

fn config(lake: &Lake, dir: &tempfile::TempDir, hook: Option<&str>) -> Config {
    let contract = dir.path().join("c.odcs.yaml");
    std::fs::write(&contract, CONTRACT).unwrap();
    let mut c = lake.config(None);
    c.quality.contracts = vec![contract];
    if let Some(h) = hook {
        let product = dir.path().join("p.odps.yaml");
        std::fs::write(
            &product,
            format!("apiVersion: v1.1.0\nkind: DataProduct\nid: ev\noutputPorts:\n  - {{name: events, contractId: events-small}}\nmanagementPorts:\n  - {{name: alerts, content: observability, url: \"{h}\"}}\n"),
        )
        .unwrap();
        c.quality.products = vec![product];
    }
    c
}

async fn walk(c: &Config, depth: usize) -> berglens::quality::LastPublishable {
    let lens = Lens::new(c).unwrap();
    let corr = Correlation::new(None, None);
    let cred = lens.identity().for_cli(&corr).await.unwrap();
    let contracts = Contracts::load(&c.quality.contracts).unwrap();
    lens.last_publishable(&contracts, "sales.events", depth, cred, corr)
        .await
        .unwrap()
}

#[tokio::test]
async fn the_last_good_snapshot_and_how_far_behind_it_is() {
    let lake = Lake::new().await;
    let dir = tempfile::tempdir().unwrap();
    let c = config(&lake, &dir, None);
    let v = walk(&c, 20).await;
    assert_eq!((v.behind, v.checked, v.restricted), (1, 2, false), "{v:?}");
    let id = v.snapshot_id.expect("the parent passes");
    assert!(v.committed_at.is_some());

    // It is the snapshot the v1 tag points at, and it can be read.
    let lens = Lens::new(&c).unwrap();
    let corr = Correlation::new(None, None);
    let cred = lens.identity().for_cli(&corr).await.unwrap();
    let out = lens
        .query(
            cred,
            corr,
            &format!(
                r#"select count(*) from {}"#,
                berglens::output::pinned_name("sales.events", id)
            ),
        )
        .await
        .unwrap();
    assert_eq!(out.provenance.rows, 1);
    assert_eq!(out.provenance.tables[0].snapshot_id, Some(id));
    assert_eq!(out.provenance.tables[0].reference, None);

    // A check by explicit snapshot id agrees.
    let contracts = Contracts::load(&c.quality.contracts).unwrap();
    let corr = Correlation::new(None, None);
    let cred = lens.identity().for_cli(&corr).await.unwrap();
    let at = format!("snapshot-id={id}");
    let r = lens
        .check(&contracts, None, None, Some(&at), cred, corr)
        .await
        .unwrap();
    assert!(r[0].publishable && r[0].snapshot_id == Some(id));
}

/// Bounded: depth is clamped, and never more than the history is checked.
#[tokio::test]
async fn the_walk_is_bounded() {
    let lake = Lake::new().await;
    let dir = tempfile::tempdir().unwrap();
    let c = config(&lake, &dir, None);
    let v = walk(&c, 1).await;
    assert_eq!((v.snapshot_id, v.checked, v.behind), (None, 1, 1));
    let v = walk(&c, 500).await;
    assert!(v.checked <= 2, "{v:?}");
}

/// History is answered, never reported: no notice for the broken main it walks past.
#[tokio::test]
async fn walking_history_notifies_nobody() {
    let lake = Lake::new().await;
    let got: Arc<Mutex<Vec<Value>>> = Arc::default();
    let sink = got.clone();
    let hook_app = axum::Router::new().route(
        "/hook",
        axum::routing::post(move |axum::Json(v): axum::Json<Value>| {
            let sink = sink.clone();
            async move {
                sink.lock().unwrap().push(v);
                "ok"
            }
        }),
    );
    let hl = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let hook = format!("http://{}/hook", hl.local_addr().unwrap());
    tokio::spawn(async move { axum::serve(hl, hook_app).await.unwrap() });
    let dir = tempfile::tempdir().unwrap();
    let c = config(&lake, &dir, Some(&hook));
    let app = router(AppState::new(&c).unwrap());
    let l = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let base = format!("http://{}", l.local_addr().unwrap());
    tokio::spawn(async move { axum::serve(l, app).await.unwrap() });

    let v: Value = reqwest::get(format!(
        "{base}/v1/quality/last-publishable?table=sales.events"
    ))
    .await
    .unwrap()
    .json()
    .await
    .unwrap();
    assert_eq!(v["behind"], 1, "{v}");
    assert!(v["snapshot_id"].is_string(), "64-bit ids travel as strings");
    tokio::time::sleep(std::time::Duration::from_millis(300)).await;
    assert!(got.lock().unwrap().is_empty(), "the walk notified someone");

    // A regular check of the broken main does notify: the receiver works.
    reqwest::Client::new()
        .post(format!("{base}/v1/quality/check"))
        .json(&json!({"table": "sales.events"}))
        .send()
        .await
        .unwrap();
    for _ in 0..50 {
        if !got.lock().unwrap().is_empty() {
            break;
        }
        tokio::time::sleep(std::time::Duration::from_millis(20)).await;
    }
    assert_eq!(got.lock().unwrap().len(), 1);

    let r = reqwest::get(format!(
        "{base}/v1/quality/last-publishable?table=sales.orders"
    ))
    .await
    .unwrap();
    assert!(!r.status().is_success(), "no contract, nothing to pass");
}

#[tokio::test(flavor = "multi_thread")]
async fn the_cli_says_what_to_read() {
    let lake = Lake::new().await;
    let dir = tempfile::tempdir().unwrap();
    let c = config(&lake, &dir, None);
    let catalog = c.catalog.url.clone().unwrap();
    let contract = c.quality.contracts[0].clone();
    let out = tokio::task::spawn_blocking(move || {
        assert_cmd::Command::cargo_bin("berglens")
            .unwrap()
            .env("BERGLENS_CATALOG", catalog)
            .env("BERGLENS_CONTRACTS", contract)
            .args(["check", "--table", "sales.events", "--last-publishable"])
            .output()
            .unwrap()
    })
    .await
    .unwrap();
    let text = String::from_utf8(out.stdout).unwrap();
    assert!(out.status.success(), "{text}");
    assert!(
        text.contains("is the last publishable snapshot — 1 snapshot behind main"),
        "{text}"
    );
    assert!(text.contains(r#""sales"."events@snapshot-id="#), "{text}");
}

/// A config whose contract has `more` appended.
fn config_with(lake: &Lake, dir: &tempfile::TempDir, more: &str) -> Config {
    let c = config(lake, dir, None);
    std::fs::write(&c.quality.contracts[0], format!("{CONTRACT}{more}")).unwrap();
    c
}

/// How old data is now says nothing about whether an old snapshot was good.
#[tokio::test]
async fn freshness_does_not_judge_history() {
    let lake = Lake::new().await;
    let dir = tempfile::tempdir().unwrap();
    let c = config_with(
        &lake,
        &dir,
        "slaProperties:\n  - {property: latency, value: 1, unit: d, element: events.day}\n  - {property: frequency, value: 0, unit: s}\n",
    );
    let v = walk(&c, 20).await;
    assert!(v.snapshot_id.is_some(), "{v:?}");
    assert_eq!(v.behind, 1);
}

/// "None passed" is a claim about snapshots that were checked. A rule that cannot run checks none.
#[tokio::test]
async fn a_rule_that_cannot_run_stops_the_walk() {
    let lake = Lake::new().await;
    let dir = tempfile::tempdir().unwrap();
    let c = config_with(
        &lake,
        &dir,
        "      - {id: events.broken, type: sql, query: \"SELECT 'x' FROM {object}\", mustBe: 0}\n",
    );
    let lens = Lens::new(&c).unwrap();
    let corr = Correlation::new(None, None);
    let cred = lens.identity().for_cli(&corr).await.unwrap();
    let contracts = Contracts::load(&c.quality.contracts).unwrap();
    let e = lens
        .last_publishable(&contracts, "sales.events", 20, cred, corr)
        .await
        .unwrap_err()
        .to_string();
    assert!(e.contains("events.broken"), "{e}");
}

/// The snapshot is one of the named table; a walk that meets another table of the name fails.
#[tokio::test]
async fn the_walk_stays_in_one_table() {
    let lake = Lake::new().await;
    let dir = tempfile::tempdir().unwrap();
    let c = config(&lake, &dir, None);
    let first = walk(&c, 20).await.table_uuid;
    assert!(first.is_some());

    lake.replace_after("events", 1, "11111111-2222-3333-4444-555555555555");
    let lens = Lens::new(&c).unwrap();
    let corr = Correlation::new(None, None);
    let cred = lens.identity().for_cli(&corr).await.unwrap();
    let contracts = Contracts::load(&c.quality.contracts).unwrap();
    let e = lens
        .last_publishable(&contracts, "sales.events", 20, cred, corr)
        .await
        .unwrap_err();
    assert!(e.to_string().contains("was replaced"), "{e}");
}
