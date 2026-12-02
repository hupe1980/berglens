//! MCP servers as configuration: several servers, each a few tools bound to models and table
//! patterns; tool lists filtered by what the caller can reach; models and contracts reloaded on
//! change.

mod support;

use std::time::Duration;

use berglens::config::{Config, IdentityMode, McpServer, ToolGroup};
use berglens::secret::Secret;
use berglens::server::{AppState, router};
use serde_json::{Value, json};
use support::{AUDIENCE, Lake, Policy, token, token_with_scope};

const SHOP: &str = concat!(env!("CARGO_MANIFEST_DIR"), "/tests/support/shop.ossie.yaml");

fn config(lake: &Lake) -> Config {
    let mut c = lake.config(None);
    c.identity.mode = Some(IdentityMode::Exchange);
    c.identity.issuer = Some(lake.issuer());
    c.identity.audience = Some(AUDIENCE.into());
    c.identity.client_id = Some("berglens".into());
    c.identity.client_secret = Some(Secret::new("s"));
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
    c.mcp.servers = vec![
        McpServer {
            name: "finance".into(),
            tools: vec![ToolGroup::Metrics],
            models: vec!["shop".into()],
            tables: vec![],
            scope: None,
            rows: None,
        },
        McpServer {
            name: "ops".into(),
            tools: vec![ToolGroup::Check, ToolGroup::Sql],
            models: vec![],
            tables: vec!["sales.*".into()],
            scope: Some("berglens:ops".into()),
            rows: Some(3),
        },
    ];
    c
}

async fn spawn_state(state: AppState) -> String {
    let app = router(state);
    let l = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = l.local_addr().unwrap();
    tokio::spawn(async move { axum::serve(l, app).await.unwrap() });
    format!("http://{addr}")
}

async fn rpc(
    base: &str,
    path: &str,
    bearer: &str,
    method: &str,
    params: Value,
) -> (u16, String, Value) {
    let mut params = params;
    params["_meta"] = json!({"io.modelcontextprotocol/protocolVersion": "2026-07-28", "io.modelcontextprotocol/clientCapabilities": {}});
    let mut r = reqwest::Client::new()
        .post(format!("{base}{path}"))
        .bearer_auth(bearer)
        .header("accept", "application/json, text/event-stream")
        .header("mcp-protocol-version", "2026-07-28")
        .header("mcp-method", method)
        .json(&json!({"jsonrpc": "2.0", "id": 1, "method": method, "params": params.clone()}));
    if let Some(name) = params.get("name").and_then(Value::as_str) {
        r = r.header("mcp-name", name);
    }
    let resp = r.send().await.unwrap();
    let status = resp.status().as_u16();
    let www = resp
        .headers()
        .get("www-authenticate")
        .map(|v| v.to_str().unwrap().to_string())
        .unwrap_or_default();
    let body = resp.json::<Value>().await.unwrap_or(Value::Null);
    (status, www, body)
}

fn names(list: &Value) -> Vec<String> {
    list["result"]["tools"]
        .as_array()
        .map(|a| {
            a.iter()
                .map(|t| t["name"].as_str().unwrap().to_string())
                .collect()
        })
        .unwrap_or_default()
}

fn call(name: &str, args: Value) -> Value {
    json!({"name": name, "arguments": args})
}

#[tokio::test]
async fn one_server_per_purpose() {
    let lake = Lake::new().await;
    lake.policy("exchanged-ann", Policy::default());
    let base = spawn_state(AppState::new(&config(&lake)).unwrap()).await;
    let ann = token_with_scope(
        &lake.issuer(),
        AUDIENCE,
        "ann",
        300,
        "berglens:ops berglens:sql",
    );

    let (status, _, _) = rpc(&base, "/mcp", &ann, "tools/list", json!({})).await;
    assert_eq!(status, 404, "configured servers replace /mcp");

    let (_, _, l) = rpc(&base, "/mcp/finance", &ann, "tools/list", json!({})).await;
    assert_eq!(
        names(&l),
        ["list_metrics", "search", "explain", "query_metric"],
        "{l}"
    );

    let (_, _, l) = rpc(&base, "/mcp/ops", &ann, "tools/list", json!({})).await;
    assert_eq!(names(&l), ["check_table", "query_sql"], "{l}");
    let check = &l["result"]["tools"][0]["inputSchema"]["properties"]["table"]["enum"];
    assert_eq!(check, &json!(["sales.events", "sales.orders"]));

    // Each server is its own protected resource.
    let meta: Value = reqwest::get(format!(
        "{base}/.well-known/oauth-protected-resource/mcp/ops"
    ))
    .await
    .unwrap()
    .json()
    .await
    .unwrap();
    assert!(meta["resource"].as_str().unwrap().ends_with("/mcp/ops"));
    assert_eq!(
        meta["scopes_supported"],
        json!(["berglens:ops", "berglens:sql"])
    );

    // A tool of another server is not here.
    let (_, _, r) = rpc(
        &base,
        "/mcp/finance",
        &ann,
        "tools/call",
        call("check_table", json!({"table": "sales.orders"})),
    )
    .await;
    assert_eq!(
        r["result"]["structuredContent"]["error"]["code"], "unknown-tool",
        "{r}"
    );
}

/// A server's scope is checked on every request.
#[tokio::test]
async fn a_server_scope_is_required() {
    let lake = Lake::new().await;
    lake.policy("exchanged-ann", Policy::default());
    let base = spawn_state(AppState::new(&config(&lake)).unwrap()).await;
    let plain = token(&lake.issuer(), AUDIENCE, "ann", 300);
    for method in ["tools/list", "tools/call"] {
        let (status, www, _) = rpc(
            &base,
            "/mcp/ops",
            &plain,
            method,
            call("check_table", json!({"table": "sales.orders"})),
        )
        .await;
        assert_eq!(status, 403, "{method}");
        assert!(
            www.contains("insufficient_scope")
                && www.contains("scope=\"berglens:ops\"")
                && www.contains("/.well-known/oauth-protected-resource/mcp/ops"),
            "{www}"
        );
    }
    let (status, _, _) = rpc(&base, "/mcp/finance", &plain, "tools/list", json!({})).await;
    assert_eq!(status, 200, "finance needs no extra scope");
}

/// SQL and checks stay inside the server's tables; answers stay under its row cap.
#[tokio::test]
async fn sql_and_checks_stay_inside_the_servers_tables() {
    let lake = Lake::new().await;
    lake.policy("exchanged-ann", Policy::default());
    let base = spawn_state(AppState::new(&config(&lake)).unwrap()).await;
    let ann = token_with_scope(
        &lake.issuer(),
        AUDIENCE,
        "ann",
        300,
        "berglens:ops berglens:sql",
    );
    let sql = |q: &str| call("query_sql", json!({"sql": q}));

    let (_, _, r) = rpc(
        &base,
        "/mcp/ops",
        &ann,
        "tools/call",
        sql("select count(*) from shop.orders"),
    )
    .await;
    let e = &r["result"]["structuredContent"]["error"];
    assert_eq!(e["code"], "forbidden", "{r}");
    assert!(e["message"].as_str().unwrap().contains("shop.orders"));
    assert!(
        r["result"]["structuredContent"]["rows"].is_null(),
        "no rows come back"
    );

    let (_, _, r) = rpc(
        &base,
        "/mcp/ops",
        &ann,
        "tools/call",
        sql("select o.id from sales.orders o join shop.customers c on true"),
    )
    .await;
    assert_eq!(
        r["result"]["structuredContent"]["error"]["code"], "forbidden",
        "a join reaching out is refused: {r}"
    );

    let (_, _, r) = rpc(
        &base,
        "/mcp/ops",
        &ann,
        "tools/call",
        sql("select id from sales.orders order by id"),
    )
    .await;
    let v = &r["result"]["structuredContent"];
    assert_eq!(v["rows"].as_array().unwrap().len(), 3, "{r}");
    assert_eq!(v["truncated"], true);

    let (_, _, r) = rpc(
        &base,
        "/mcp/ops",
        &ann,
        "tools/call",
        call("check_table", json!({"table": "shop.orders"})),
    )
    .await;
    assert_eq!(
        r["result"]["structuredContent"]["error"]["code"], "forbidden",
        "{r}"
    );
    let (_, _, r) = rpc(
        &base,
        "/mcp/ops",
        &ann,
        "tools/call",
        call("check_table", json!({"table": "sales.events"})),
    )
    .await;
    assert_eq!(r["result"]["structuredContent"]["publishable"], true, "{r}");
}

/// A caller sees only the tables they can load.
#[tokio::test]
async fn tool_lists_follow_the_callers_access() {
    let lake = Lake::new().await;
    lake.policy(
        "exchanged-hid",
        Policy {
            hidden: vec!["sales.events".into()],
            ..Default::default()
        },
    );
    let base = spawn_state(AppState::new(&config(&lake)).unwrap()).await;
    let hid = token_with_scope(&lake.issuer(), AUDIENCE, "hid", 300, "berglens:ops");
    let (_, _, l) = rpc(&base, "/mcp/ops", &hid, "tools/list", json!({})).await;
    assert_eq!(
        names(&l),
        ["check_table"],
        "no berglens:sql, no query_sql: {l}"
    );
    assert_eq!(
        l["result"]["tools"][0]["inputSchema"]["properties"]["table"]["enum"],
        json!(["sales.orders"])
    );
    assert!(!l.to_string().contains("sales.events"), "not even named");
}

/// Models reload when their file changes; an edit that does not load keeps the previous ones.
#[tokio::test]
async fn models_reload_and_broken_edits_are_ignored() {
    let lake = Lake::new().await;
    lake.policy("exchanged-ann", Policy::default());
    let dir = tempfile::tempdir().unwrap();
    let file = dir.path().join("shop.ossie.yaml");
    let original = std::fs::read_to_string(SHOP).unwrap();
    std::fs::write(&file, &original).unwrap();
    let mut c = config(&lake);
    c.metrics.models = vec![dir.path().to_path_buf()];
    let state = AppState::new(&c).unwrap();
    tokio::spawn(berglens::server::watch_definitions(
        state.clone(),
        Duration::from_millis(50),
    ));
    let base = spawn_state(state).await;
    let ann = token(&lake.issuer(), AUDIENCE, "ann", 300);
    let verified = || {
        let (base, ann) = (base.clone(), ann.clone());
        async move {
            let (_, _, r) = rpc(
                &base,
                "/mcp/finance",
                &ann,
                "tools/call",
                call("list_metrics", json!({})),
            )
            .await;
            r["result"]["structuredContent"]["verified_queries"]
                .as_array()
                .map_or(0, Vec::len)
        }
    };
    assert_eq!(verified().await, 2);

    let added = original.replace(
        "  verified_queries:\n",
        "  verified_queries:\n    - question: Customers by segment\n      query: {metrics: [customers.customer_count], dimensions: [customers.segment]}\n",
    );
    tokio::time::sleep(Duration::from_millis(20)).await;
    std::fs::write(&file, added).unwrap();
    tokio::time::sleep(Duration::from_millis(400)).await;
    assert_eq!(verified().await, 3, "the edit is live");

    std::fs::write(&file, "name: [broken").unwrap();
    tokio::time::sleep(Duration::from_millis(400)).await;
    assert_eq!(
        verified().await,
        3,
        "a broken edit keeps the previous model"
    );
}
