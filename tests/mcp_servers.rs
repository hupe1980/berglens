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
    assert_eq!(
        names(&l),
        ["check_table", "last_publishable", "query_sql"],
        "{l}"
    );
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
    assert_eq!(r["error"]["code"], -32602, "{r}");
    assert_eq!(r["error"]["message"], "Unknown tool: check_table");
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
    assert_eq!(
        e["code"], "not-found",
        "outside the server's tables, a table does not exist: {r}"
    );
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
        r["result"]["structuredContent"]["error"]["code"], "not-found",
        "a join reaching out finds nothing: {r}"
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
        ["check_table", "last_publishable"],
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

/// Outside a server's tables, a table does not exist: not in results, errors, plans, schemas or
/// suggestions.
#[tokio::test]
async fn other_tables_do_not_exist_for_a_limited_server() {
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
    for q in [
        // data smuggled through an error message
        "select cast(string_agg(concat(customer_id, ':', segment), ',') as int) from shop.customers",
        // schemas without a scan
        "select * from shop.customers limit 0",
        "select * from shop.customers where false",
        "describe shop.customers",
        "explain select * from shop.customers",
        "select nosuch from shop.customers",
        // a near miss suggests nothing outside
        "select * from shop.custmers",
    ] {
        let (_, _, r) = rpc(&base, "/mcp/ops", &ann, "tools/call", sql(q)).await;
        let text = r.to_string();
        assert_eq!(r["result"]["isError"], true, "{q}: {r}");
        // The error may echo the name the caller wrote; it must not add anything they did not.
        for secret in [
            "C1:",
            "SMB",
            "Valid fields",
            "customer_id",
            "shop.customers",
            "shop.orders",
        ] {
            assert!(
                !text.contains(secret) || q.contains(secret),
                "{q} leaks {secret}: {text}"
            );
        }
        assert!(text.contains("not found"), "{q}: {text}");
    }
    for (q, want) in [
        (
            "select distinct table_schema from information_schema.tables where table_schema <> 'information_schema'",
            json!([["sales"]]),
        ),
        (
            "select count(*) from information_schema.columns where table_schema = 'shop'",
            json!([[0]]),
        ),
        (
            "select count(*) from information_schema.tables where table_schema = 'sales'",
            json!([[3]]),
        ),
    ] {
        let (_, _, r) = rpc(&base, "/mcp/ops", &ann, "tools/call", sql(q)).await;
        assert_eq!(r["result"]["structuredContent"]["rows"], want, "{q}: {r}");
    }
    // Inside, everything still works — time travel included.
    let (_, _, r) = rpc(
        &base,
        "/mcp/ops",
        &ann,
        "tools/call",
        sql(r#"select count(*) as n from sales."events@audit""#),
    )
    .await;
    assert_eq!(
        r["result"]["structuredContent"]["rows"],
        json!([[9]]),
        "{r}"
    );
}

/// An unknown table's error names only what this caller may check on this server.
#[tokio::test]
async fn check_errors_name_only_checkable_tables() {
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
    let (_, _, r) = rpc(
        &base,
        "/mcp/ops",
        &hid,
        "tools/call",
        call("check_table", json!({"table": "sales.nope"})),
    )
    .await;
    let text = r.to_string();
    assert!(
        text.contains("no-contract") && text.contains("sales.orders"),
        "{text}"
    );
    assert!(!text.contains("sales.events"), "{text}");
}

/// A scope is only meaningful on inbound tokens: refused in service mode.
#[tokio::test]
async fn a_scope_needs_exchange_identity() {
    let lake = Lake::new().await;
    let mut c = config(&lake);
    c.identity.mode = Some(IdentityMode::Service);
    c.identity.token = Some(Secret::new("svc"));
    let e = AppState::new(&c).err().expect("refused").to_string();
    assert!(e.contains("scope needs exchange identity"), "{e}");
}

/// RFC 6750: a request without a token gets a challenge without an error code.
#[tokio::test]
async fn no_token_no_error_code() {
    let lake = Lake::new().await;
    let base = spawn_state(AppState::new(&config(&lake)).unwrap()).await;
    let r = reqwest::Client::new()
        .post(format!("{base}/mcp/finance"))
        .json(&json!({"jsonrpc": "2.0", "id": 1, "method": "tools/list"}))
        .send()
        .await
        .unwrap();
    assert_eq!(r.status(), 401);
    let www = r.headers()["www-authenticate"].to_str().unwrap();
    assert!(
        www.contains("resource_metadata=") && !www.contains("error="),
        "{www}"
    );
}

/// Arguments a tool does not know, or of another type, are refused: a verdict on `main` is no
/// answer to a question about a branch.
#[tokio::test]
async fn arguments_are_checked_before_a_tool_runs() {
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
    for (server, tool, args, says) in [
        (
            "ops",
            "check_table",
            json!({"table": "sales.events", "ref": 8227397038052490215i64}),
            "expected a string",
        ),
        (
            "ops",
            "check_table",
            json!({"table": "sales.events", "reference": "audit"}),
            "unknown field `reference`",
        ),
        (
            "ops",
            "query_sql",
            json!({"sql": "select 1", "limit": 1}),
            "unknown field `limit`",
        ),
        (
            "finance",
            "list_metrics",
            json!({"modle": "shop"}),
            "unknown field `modle`",
        ),
        ("finance", "search", json!({}), "missing field `query`"),
    ] {
        let (_, _, r) = rpc(
            &base,
            &format!("/mcp/{server}"),
            &ann,
            "tools/call",
            call(tool, args.clone()),
        )
        .await;
        assert_eq!(r["result"]["isError"], true, "{tool} {args}: {r}");
        let e = &r["result"]["structuredContent"]["error"];
        assert_eq!(e["code"], "invalid-arguments", "{r}");
        assert!(e["message"].as_str().unwrap().contains(says), "{r}");
    }
}

/// The newest passing snapshot is its own tool, whose answer has the shape it declares.
#[tokio::test]
async fn last_publishable_answers_in_its_declared_shape() {
    let lake = Lake::new().await;
    lake.policy("exchanged-ann", Policy::default());
    let base = spawn_state(AppState::new(&config(&lake)).unwrap()).await;
    let ann = token_with_scope(&lake.issuer(), AUDIENCE, "ann", 300, "berglens:ops");
    let (_, _, l) = rpc(&base, "/mcp/ops", &ann, "tools/list", json!({})).await;
    assert_eq!(names(&l), ["check_table", "last_publishable"], "{l}");
    let schema = &l["result"]["tools"][1]["outputSchema"];
    let (_, _, r) = rpc(
        &base,
        "/mcp/ops",
        &ann,
        "tools/call",
        call("last_publishable", json!({"table": "sales.events"})),
    )
    .await;
    let v = r["result"]["structuredContent"].as_object().unwrap();
    for k in schema["required"].as_array().unwrap() {
        assert!(v.contains_key(k.as_str().unwrap()), "{k}: {r}");
    }
    for k in v.keys() {
        assert!(schema["properties"][k].is_object(), "{k} is not declared");
    }
    assert!(
        v["read_as"]
            .as_str()
            .unwrap()
            .starts_with(r#""sales"."events@snapshot-id="#),
        "{r}"
    );
}

/// What `tools/list` hides, `tools/call` refuses.
#[tokio::test]
async fn hidden_metric_tools_tell_nothing_when_called() {
    let lake = Lake::new().await;
    let sources = ["customers", "orders", "returns", "visits"];
    lake.policy(
        "exchanged-out",
        Policy {
            hidden: sources.iter().map(|t| format!("shop.{t}")).collect(),
            ..Default::default()
        },
    );
    let base = spawn_state(AppState::new(&config(&lake)).unwrap()).await;
    let out = token(&lake.issuer(), AUDIENCE, "out", 300);
    let (_, _, l) = rpc(&base, "/mcp/finance", &out, "tools/list", json!({})).await;
    assert!(names(&l).is_empty(), "{l}");
    for (tool, args) in [
        ("list_metrics", json!({})),
        ("search", json!({"query": "revenue"})),
        ("explain", json!({"metrics": ["orders.total_revenue"]})),
    ] {
        let (_, _, r) = rpc(&base, "/mcp/finance", &out, "tools/call", call(tool, args)).await;
        assert_eq!(
            r["result"]["structuredContent"]["error"]["code"], "forbidden",
            "{tool}: {r}"
        );
        assert!(!r.to_string().contains("total_revenue"), "{tool}: {r}");
    }
}

/// A contract on a table the catalog hides is not confirmed by asking for that table.
#[tokio::test]
async fn a_hidden_table_has_no_contract() {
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
    for tool in ["check_table", "last_publishable"] {
        let ask = |table: &str| call(tool, json!({ "table": table }));
        let (_, _, r) = rpc(&base, "/mcp/ops", &hid, "tools/call", ask("sales.events")).await;
        let (_, _, none) = rpc(&base, "/mcp/ops", &hid, "tools/call", ask("sales.nope")).await;
        assert_eq!(
            r.to_string().replace("sales.events", "sales.nope"),
            none.to_string(),
            "the same answer as for a table that is not there"
        );
    }
}
