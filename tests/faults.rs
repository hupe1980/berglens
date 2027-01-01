//! When something around the server fails or hides: who is told what, and who is not kept waiting.

mod support;

use std::time::Duration;

use berglens::alerts::Alerts;
use berglens::config::{Config, IdentityMode};
use berglens::products::Products;
use berglens::quality::{Contracts, Coverage};
use berglens::secret::Secret;
use berglens::server::{AppState, router, watch_definitions};
use serde_json::{Value, json};
use support::{AUDIENCE, Lake, Policy, token};

fn support_file(name: &str) -> std::path::PathBuf {
    format!("{}/tests/support/{name}", env!("CARGO_MANIFEST_DIR")).into()
}

fn exchange(lake: &Lake) -> Config {
    let mut c = lake.config(None);
    c.identity.mode = Some(IdentityMode::Exchange);
    c.identity.issuer = Some(lake.issuer());
    c.identity.audience = Some(AUDIENCE.into());
    c.identity.client_id = Some("berglens".into());
    c.identity.client_secret = Some(Secret::new("s"));
    c.quality.contracts = vec![
        support_file("orders.odcs.yaml"),
        support_file("events.odcs.yaml"),
    ];
    c.quality.products = vec![support_file("sales.odps.yaml")];
    c
}

async fn spawn(cfg: &Config) -> String {
    let app = router(AppState::new(cfg).unwrap());
    let l = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = l.local_addr().unwrap();
    tokio::spawn(async move { axum::serve(l, app).await.unwrap() });
    format!("http://{addr}")
}

async fn send(r: reqwest::RequestBuilder, bearer: &str) -> (u16, Value) {
    let r = r.bearer_auth(bearer).send().await.unwrap();
    (r.status().as_u16(), r.json().await.unwrap_or(Value::Null))
}

fn http() -> reqwest::Client {
    reqwest::Client::new()
}

/// Some providers' issuers end in a slash, and their tokens carry it.
#[tokio::test]
async fn an_issuer_is_compared_as_the_provider_spells_it() {
    let lake = Lake::new().await;
    lake.policy("exchanged-ann", Policy::default());
    lake.stub.0.lock().unwrap().issuer_suffix = "/".into();
    let slashed = format!("{}/", lake.issuer());
    for configured in [slashed.clone(), lake.issuer()] {
        let mut c = exchange(&lake);
        c.identity.issuer = Some(configured);
        let base = spawn(&c).await;
        let q = || {
            http()
                .post(format!("{base}/v1/query"))
                .json(&json!({"sql": "select 1"}))
        };
        let (status, body) = send(q(), &token(&slashed, AUDIENCE, "ann", 300)).await;
        assert_eq!(status, 200, "{body}");
        let (status, _) = send(q(), &token(&lake.issuer(), AUDIENCE, "ann", 300)).await;
        assert_eq!(status, 401, "another spelling is another issuer");
    }
}

/// 401 sends the caller to sign in again: only right when their token was refused.
#[tokio::test]
async fn a_refused_client_is_not_the_callers_fault() {
    let lake = Lake::new().await;
    let base = spawn(&exchange(&lake)).await;
    let ann = token(&lake.issuer(), AUDIENCE, "ann", 300);
    for (status, code, want) in [
        (400, "invalid_grant", 401),
        (400, "invalid_request", 401),
        (401, "invalid_client", 502),
        (400, "invalid_scope", 502),
        (429, "slow_down", 502),
        (503, "", 502),
    ] {
        lake.stub.0.lock().unwrap().refuse_token = Some((status, code.into()));
        let q = http()
            .post(format!("{base}/v1/query"))
            .json(&json!({"sql": "select 1"}));
        let (got, body) = send(q, &ann).await;
        assert_eq!(got, want, "{status} {code}: {body}");
        assert!(body.to_string().contains(code), "{body}");
    }
}

/// A table the catalog hides is counted, not named; asked for by name, it is answered.
#[tokio::test]
async fn a_full_check_names_only_the_callers_tables() {
    let lake = Lake::new().await;
    lake.policy(
        "exchanged-hid",
        Policy {
            hidden: vec!["sales.events".into()],
            ..Default::default()
        },
    );
    let base = spawn(&exchange(&lake)).await;
    let hid = token(&lake.issuer(), AUDIENCE, "hid", 300);
    let check = |b: Value| http().post(format!("{base}/v1/quality/check")).json(&b);
    let (status, all) = send(check(json!({})), &hid).await;
    assert_eq!((status, &all["hidden"]), (200, &json!(1)), "{all}");
    assert_eq!(all["reports"].as_array().unwrap().len(), 1);
    assert!(!all.to_string().contains("sales.events"), "{all}");
    let (_, one) = send(check(json!({"table": "sales.events"})), &hid).await;
    assert_eq!(one["hidden"], 0);
    assert_eq!(one["reports"][0]["publishable"], false, "{one}");
}

/// A catalog that does not answer is an outage, not a table nobody may see.
#[tokio::test]
async fn an_outage_is_not_a_missing_permission() {
    let lake = Lake::new().await;
    lake.policy(
        "exchanged-ann",
        Policy {
            unavailable: vec!["sales.orders".into()],
            ..Default::default()
        },
    );
    let base = spawn(&exchange(&lake)).await;
    let ann = token(&lake.issuer(), AUDIENCE, "ann", 300);
    let (status, body) = send(http().get(format!("{base}/v1/products")), &ann).await;
    assert_eq!(status, 502, "{body}");
    let (_, all) = send(
        http()
            .post(format!("{base}/v1/quality/check"))
            .json(&json!({})),
        &ann,
    )
    .await;
    assert_eq!(all["hidden"], 0, "{all}");
    assert_eq!(all["reports"].as_array().unwrap().len(), 2);
}

/// A lineage receiver that hangs holds neither the caller nor the slot.
#[tokio::test]
async fn a_slow_lineage_receiver_holds_nobody() {
    let lake = Lake::new().await;
    let app = axum::Router::new().route(
        "/",
        axum::routing::post(|| async {
            tokio::time::sleep(Duration::from_secs(8)).await;
            "ok"
        }),
    );
    let l = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let url = format!("http://{}/", l.local_addr().unwrap());
    tokio::spawn(async move { axum::serve(l, app).await.unwrap() });
    lake.policy("exchanged-ann", Policy::default());
    let mut c = exchange(&lake);
    c.lineage.url = Some(url);
    let base = spawn(&c).await;
    let ann = token(&lake.issuer(), AUDIENCE, "ann", 300);
    let check = http()
        .post(format!("{base}/v1/quality/check"))
        .json(&json!({"table": "sales.orders"}));
    let (status, _) = tokio::time::timeout(Duration::from_secs(6), send(check, &ann))
        .await
        .expect("answered before the receiver did");
    assert_eq!(status, 200);
}

#[tokio::test]
async fn an_interval_of_zero_is_refused() {
    let lake = Lake::new().await;
    let mut c = exchange(&lake);
    c.quality.interval = Some(Duration::ZERO);
    let e = AppState::new(&c).err().unwrap().to_string();
    assert!(e.contains("quality.interval"), "{e}");
}

/// A reload that would leave an MCP server without its model is refused like any broken edit.
#[tokio::test]
async fn a_reload_keeps_the_models_mcp_servers_name() {
    let lake = Lake::new().await;
    let dir = tempfile::tempdir().unwrap();
    let file = dir.path().join("shop.ossie.yaml");
    let shop = std::fs::read_to_string(support_file("shop.ossie.yaml")).unwrap();
    std::fs::write(&file, &shop).unwrap();
    let mut c = exchange(&lake);
    c.metrics.models = vec![file.clone()];
    c.mcp.servers = vec![berglens::config::McpServer {
        name: "finance".into(),
        tools: vec![berglens::config::ToolGroup::Metrics],
        models: vec!["shop".into()],
        tables: vec![],
        scope: None,
        rows: None,
    }];
    let state = AppState::new(&c).unwrap();
    tokio::spawn(watch_definitions(state.clone(), Duration::from_millis(50)));
    tokio::time::sleep(Duration::from_millis(200)).await;
    let renamed = shop.replacen("name: shop", "name: store", 1);
    assert_ne!(renamed, shop);
    std::fs::write(&file, renamed).unwrap();
    tokio::time::sleep(Duration::from_millis(500)).await;
    assert!(state.defs.get().models.get(Some("shop")).is_ok());
}

/// A snapshot that failed on a branch and is published anyway is news a second time.
#[tokio::test]
async fn publishing_a_failing_branch_sends_its_own_notice() {
    let lake = Lake::new().await;
    let hits = std::sync::Arc::new(std::sync::atomic::AtomicUsize::new(0));
    let counter = hits.clone();
    let app = axum::Router::new().route(
        "/hook",
        axum::routing::post(move || {
            counter.fetch_add(1, std::sync::atomic::Ordering::SeqCst);
            async { "ok" }
        }),
    );
    let l = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let hook = format!("http://{}/hook", l.local_addr().unwrap());
    tokio::spawn(async move { axum::serve(l, app).await.unwrap() });
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("sales.odps.yaml");
    let text = std::fs::read_to_string(support_file("sales.odps.yaml")).unwrap();
    std::fs::write(&path, format!("{text}managementPorts:\n  - {{name: alerts, content: observability, type: rest, url: \"{hook}\"}}\n")).unwrap();
    let products = Products::load(&[path]).unwrap();
    let contracts = Contracts::load(&[support_file("orders.odcs.yaml")]).unwrap();

    let lens = berglens::session::Lens::new(&lake.config(None)).unwrap();
    let corr = berglens::trace::Correlation::new(None, None);
    let cred = lens.identity().for_cli(&corr).await.unwrap();
    let mut reports = lens
        .check(&contracts, None, None, None, cred, corr)
        .await
        .unwrap();
    assert!(!reports[0].publishable && reports[0].coverage == Coverage::Table);
    let alerts = Alerts::default();
    for (reference, sent) in [
        (Some("audit"), 1),
        (Some("audit"), 1),
        (None, 2),
        (Some("main"), 2),
    ] {
        reports[0].reference = reference.map(Into::into);
        assert_eq!(alerts.notify(&reports, &products, &contracts).await, 0);
        let n = hits.load(std::sync::atomic::Ordering::SeqCst);
        assert_eq!(n, sent, "{reference:?}");
    }
}
