//! The MCP endpoint: authentication, scopes, origin checks, stateless isolation, structured tools.

mod support;

use berglens::config::{Config, IdentityMode};
use berglens::secret::Secret;
use berglens::server::{AppState, router};
use serde_json::{Value, json};
use support::{AUDIENCE, Lake, Policy, token, token_with_scope};

fn exchange(lake: &Lake) -> Config {
    let mut c = lake.config(None);
    c.identity.mode = Some(IdentityMode::Exchange);
    c.identity.issuer = Some(lake.issuer());
    c.identity.audience = Some(AUDIENCE.into());
    c.identity.client_id = Some("berglens".into());
    c.identity.client_secret = Some(Secret::new("s"));
    c
}

async fn spawn(cfg: &Config) -> String {
    let app = router(AppState::new(cfg).unwrap());
    let l = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = l.local_addr().unwrap();
    tokio::spawn(async move { axum::serve(l, app).await.unwrap() });
    format!("http://{addr}")
}

async fn rpc(
    base: &str,
    bearer: Option<&str>,
    method: &str,
    params: Value,
    origin: Option<&str>,
) -> (u16, reqwest::header::HeaderMap, Value) {
    let mut params = params;
    params["_meta"] = json!({"io.modelcontextprotocol/protocolVersion": "2026-07-28", "io.modelcontextprotocol/clientCapabilities": {}});
    let mut r = reqwest::Client::new()
        .post(format!("{base}/mcp"))
        .header("accept", "application/json, text/event-stream")
        .header("content-type", "application/json")
        .header("mcp-protocol-version", "2026-07-28")
        .header("mcp-method", method)
        .json(&json!({"jsonrpc": "2.0", "id": 1, "method": method, "params": params.clone()}));
    if let Some(name) = params.get("name").and_then(Value::as_str) {
        r = r.header("mcp-name", name);
    }
    if let Some(b) = bearer {
        r = r.bearer_auth(b);
    }
    if let Some(o) = origin {
        r = r.header("origin", o);
    }
    let resp = r.send().await.unwrap();
    let status = resp.status().as_u16();
    let h = resp.headers().clone();
    let text = resp.text().await.unwrap();
    let body = serde_json::from_str(&text).or_else(|_| {
        // SSE framing: take the last data: line.
        let data = text
            .lines()
            .rev()
            .find_map(|l| l.strip_prefix("data:"))
            .unwrap_or("null");
        serde_json::from_str(data.trim())
    });
    (status, h, body.unwrap_or(Value::String(text)))
}

fn call(name: &str, args: Value) -> Value {
    json!({"name": name, "arguments": args})
}

#[tokio::test]
async fn unauthenticated_requests_get_401_with_metadata() {
    let lake = Lake::new().await;
    let base = spawn(&exchange(&lake)).await;
    for bearer in [
        None,
        Some(token(&lake.issuer(), "someone-else", "eve", 300)),
    ] {
        let (status, h, _) = rpc(&base, bearer.as_deref(), "tools/list", json!({}), None).await;
        assert_eq!(status, 401);
        let www = h.get("www-authenticate").unwrap().to_str().unwrap();
        assert!(
            www.contains("resource_metadata=")
                && www.contains("/.well-known/oauth-protected-resource"),
            "{www}"
        );
    }
    let meta: Value = reqwest::get(format!("{base}/.well-known/oauth-protected-resource"))
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    assert_eq!(meta["authorization_servers"][0], lake.issuer());
    assert!(meta["resource"].as_str().unwrap().ends_with("/mcp"));
    assert!(lake.recorded().iter().all(|r| !r.path.starts_with("/v1/")));
}

#[tokio::test]
async fn sql_tool_needs_the_scope_on_every_call() {
    let lake = Lake::new().await;
    lake.policy("exchanged-ann", Policy::default());
    lake.policy("exchanged-sam", Policy::default());
    let base = spawn(&exchange(&lake)).await;
    let ann = token_with_scope(&lake.issuer(), AUDIENCE, "ann", 300, "berglens:metrics");
    let (status, _, list) = rpc(&base, Some(&ann), "tools/list", json!({}), None).await;
    assert_eq!(status, 200, "{list}");
    let names: Vec<&str> = list["result"]["tools"]
        .as_array()
        .unwrap()
        .iter()
        .map(|t| t["name"].as_str().unwrap())
        .collect();
    assert_eq!(
        names,
        vec!["list_metrics", "search", "explain", "query_metric"]
    );
    assert!(
        list["result"]["tools"]
            .as_array()
            .unwrap()
            .iter()
            .all(|t| t["annotations"]["readOnlyHint"] == true && t["outputSchema"].is_object())
    );
    let (_, _, r) = rpc(
        &base,
        Some(&ann),
        "tools/call",
        call(
            "query_sql",
            json!({"sql": "select count(*) from sales.orders"}),
        ),
        None,
    )
    .await;
    assert_eq!(r["result"]["isError"], true, "{r}");
    assert_eq!(
        r["result"]["structuredContent"]["error"]["code"],
        "forbidden"
    );
    assert!(
        !lake
            .recorded()
            .iter()
            .any(|x| x.path.ends_with("/namespaces/sales/tables/orders")),
        "no SQL ran"
    );
    let sam = token_with_scope(
        &lake.issuer(),
        AUDIENCE,
        "sam",
        300,
        "berglens:metrics berglens:sql",
    );
    let (_, _, list) = rpc(&base, Some(&sam), "tools/list", json!({}), None).await;
    assert_eq!(list["result"]["tools"].as_array().unwrap().len(), 5);
    let (_, _, r) = rpc(
        &base,
        Some(&sam),
        "tools/call",
        call(
            "query_sql",
            json!({"sql": "select count(*) as n from sales.orders"}),
        ),
        None,
    )
    .await;
    assert_eq!(
        r["result"]["structuredContent"]["rows"],
        json!([[10]]),
        "{r}"
    );
}

#[tokio::test]
async fn origin_not_allowed_is_refused() {
    let lake = Lake::new().await;
    let base = spawn(&exchange(&lake)).await;
    let t = token(&lake.issuer(), AUDIENCE, "ann", 300);
    let (status, _, _) = rpc(
        &base,
        Some(&t),
        "tools/list",
        json!({}),
        Some("https://evil.example"),
    )
    .await;
    assert_eq!(status, 403);
}

#[tokio::test]
async fn direct_mode_serves_no_mcp() {
    let lake = Lake::new().await;
    let base = spawn(&lake.config(None)).await;
    let (status, _, _) = rpc(&base, None, "tools/list", json!({}), None).await;
    assert_eq!(status, 404);
}

#[tokio::test]
async fn search_explain_query_in_three_calls_under_each_users_identity() {
    let lake = Lake::new().await;
    let east = json!({"required-row-filter": {"type": "eq", "left": {"type": "reference", "id": 2}, "right": "EAST"}});
    lake.policy("exchanged-ann", Policy::default());
    lake.policy(
        "exchanged-bob",
        Policy {
            restrictions: Some(east),
            only_table: Some("customers".into()),
            ..Default::default()
        },
    );
    let base = spawn(&exchange(&lake)).await;
    let ann = token(&lake.issuer(), AUDIENCE, "ann", 300);
    let bob = token(&lake.issuer(), AUDIENCE, "bob", 300);
    let (_, _, s) = rpc(
        &base,
        Some(&ann),
        "tools/call",
        call("search", json!({"query": "territory"})),
        None,
    )
    .await;
    let m = &s["result"]["structuredContent"]["matches"];
    assert!(
        m.as_array()
            .unwrap()
            .iter()
            .any(|x| x["name"] == "customers.region" && x["kind"] == "field"),
        "{s}"
    );
    let (_, _, s) = rpc(
        &base,
        Some(&ann),
        "tools/call",
        call("search", json!({"query": "Germany"})),
        None,
    )
    .await;
    assert!(
        s["result"]["structuredContent"]["matches"]
            .as_array()
            .unwrap()
            .iter()
            .any(|x| x["kind"] == "value" && x["values"][0] == "Germany shop"),
        "{s}"
    );
    let q = json!({"dimensions": ["customers.region"], "metrics": ["orders.total_revenue"]});
    let (_, _, e) = rpc(
        &base,
        Some(&ann),
        "tools/call",
        call("explain", q.clone()),
        None,
    )
    .await;
    assert!(
        e["result"]["structuredContent"]["sql"]
            .as_str()
            .unwrap()
            .contains("LEFT JOIN"),
        "{e}"
    );
    let (_, _, a) = rpc(
        &base,
        Some(&ann),
        "tools/call",
        call("query_metric", q.clone()),
        None,
    )
    .await;
    let rows = a["result"]["structuredContent"]["rows"]
        .as_array()
        .unwrap()
        .len();
    assert_eq!(rows, 2, "{a}");
    let (_, _, b) = rpc(
        &base,
        Some(&bob),
        "tools/call",
        call("query_metric", q),
        None,
    )
    .await;
    // Bob sees only EAST customers: WEST's orders land in the NULL group, never under WEST.
    let rows = b["result"]["structuredContent"]["rows"]
        .as_array()
        .unwrap()
        .clone();
    assert!(
        rows.contains(&json!(["EAST", 350.0])) && !rows.iter().any(|r| r[0] == "WEST"),
        "{b}"
    );
    let auth: Vec<String> = lake
        .recorded()
        .into_iter()
        .filter(|r| r.path.starts_with("/v1/"))
        .filter_map(|r| r.authorization)
        .collect();
    assert!(
        auth.iter()
            .all(|x| x == "Bearer exchanged-ann" || x == "Bearer exchanged-bob"),
        "{auth:?}"
    );
}

#[tokio::test]
async fn ossie_errors_are_tool_errors_with_codes() {
    let lake = Lake::new().await;
    lake.policy("exchanged-ann", Policy::default());
    let base = spawn(&exchange(&lake)).await;
    let ann = token(&lake.issuer(), AUDIENCE, "ann", 300);
    let (_, _, r) = rpc(
        &base,
        Some(&ann),
        "tools/call",
        call(
            "query_metric",
            json!({"dimensions": ["dates.day"], "metrics": ["sales.total"]}),
        ),
        None,
    )
    .await;
    assert_eq!(r["result"]["isError"], true);
    assert_eq!(
        r["result"]["structuredContent"]["error"]["code"], "E_AMBIGUOUS_PATH",
        "{r}"
    );
}

#[tokio::test]
async fn masked_values_are_not_searchable_and_budgets_apply() {
    let lake = Lake::new().await;
    lake.policy("exchanged-ann", Policy { restrictions: Some(json!({"required-column-projections": [{"field-id": 3, "action": "mask-alphanum"}]})), only_table: Some("visits".into()), ..Default::default() });
    let mut cfg = exchange(&lake);
    cfg.budget.rows = 1;
    let base = spawn(&cfg).await;
    let ann = token(&lake.issuer(), AUDIENCE, "ann", 300);
    // visits.channel is field id 3: masked for ann, so its raw values cannot be found.
    let (_, _, s) = rpc(
        &base,
        Some(&ann),
        "tools/call",
        call("search", json!({"query": "Germany"})),
        None,
    )
    .await;
    assert!(!s.to_string().contains("Germany shop"), "{s}");
    let (_, _, a) = rpc(
        &base,
        Some(&ann),
        "tools/call",
        call(
            "query_metric",
            json!({"dimensions": ["customers.region"], "metrics": ["orders.total_revenue"]}),
        ),
        None,
    )
    .await;
    assert_eq!(a["result"]["structuredContent"]["truncated"], true, "{a}");
    assert_eq!(
        a["result"]["structuredContent"]["rows"]
            .as_array()
            .unwrap()
            .len(),
        1
    );
}

fn names(list: &Value) -> Vec<String> {
    list["result"]["tools"]
        .as_array()
        .unwrap()
        .iter()
        .map(|t| t["name"].as_str().unwrap().to_string())
        .collect()
}

/// An agent asks whether a table can be trusted — as its user, on main or a staged branch.
#[tokio::test]
async fn check_table_gives_the_verdict_under_the_callers_identity() {
    let lake = Lake::new().await;
    lake.policy("exchanged-ann", Policy::default());
    lake.policy(
        "exchanged-sam",
        Policy {
            restrictions: Some(json!({"required-row-filter": {"type": "eq", "left": {"type": "reference", "id": 2}, "right": "a"}})),
            only_table: Some("events".into()),
            ..Default::default()
        },
    );
    let mut c = exchange(&lake);
    c.quality.contracts = vec![
        concat!(
            env!("CARGO_MANIFEST_DIR"),
            "/tests/support/events.odcs.yaml"
        )
        .into(),
    ];
    let base = spawn(&c).await;
    let ann = token(&lake.issuer(), AUDIENCE, "ann", 300);
    let (_, _, list) = rpc(&base, Some(&ann), "tools/list", json!({}), None).await;
    assert!(names(&list).contains(&"check_table".to_string()), "{list}");

    let (_, _, main) = rpc(
        &base,
        Some(&ann),
        "tools/call",
        call("check_table", json!({"table": "sales.events"})),
        None,
    )
    .await;
    let v = &main["result"]["structuredContent"];
    assert_eq!(v["publishable"], true, "{main}");
    assert!(
        v["results"]
            .as_array()
            .unwrap()
            .iter()
            .any(|r| r["rule"] == "events.fresh")
    );

    let (_, _, audit) = rpc(
        &base,
        Some(&ann),
        "tools/call",
        call(
            "check_table",
            json!({"table": "sales.events", "ref": "audit"}),
        ),
        None,
    )
    .await;
    let v = &audit["result"]["structuredContent"];
    assert_eq!(
        (v["publishable"].clone(), v["ref"].clone()),
        (json!(false), json!("audit")),
        "{audit}"
    );
    let failed: Vec<&str> = v["failed"]
        .as_array()
        .unwrap()
        .iter()
        .map(|f| f["rule"].as_str().unwrap())
        .collect();
    assert_eq!(failed, ["events.rows", "events.max_id"]);
    assert_eq!(v["coverage"], "table");

    // Sam's catalog shows only kind = 'a': the counts are Sam's.
    let sam = token(&lake.issuer(), AUDIENCE, "sam", 300);
    let (_, _, r) = rpc(
        &base,
        Some(&sam),
        "tools/call",
        call(
            "check_table",
            json!({"table": "sales.events", "ref": "audit"}),
        ),
        None,
    )
    .await;
    let v = &r["result"]["structuredContent"];
    assert_eq!(v["coverage"], "restricted", "{r}");
    let rows = v["results"]
        .as_array()
        .unwrap()
        .iter()
        .find(|x| x["rule"] == "events.rows")
        .unwrap();
    assert_eq!(
        (rows["actual"].clone(), rows["source"].clone()),
        (json!(3.0), json!("scan"))
    );

    let (_, _, r) = rpc(
        &base,
        Some(&ann),
        "tools/call",
        call("check_table", json!({"table": "sales.orders"})),
        None,
    )
    .await;
    assert_eq!(r["result"]["isError"], true);
    assert_eq!(
        r["result"]["structuredContent"]["error"]["code"], "no-contract",
        "{r}"
    );
    assert!(
        r.to_string().contains("sales.events"),
        "names what is covered"
    );
}

#[tokio::test]
async fn check_table_is_not_listed_without_contracts() {
    let lake = Lake::new().await;
    lake.policy("exchanged-ann", Policy::default());
    let base = spawn(&exchange(&lake)).await;
    let ann = token(&lake.issuer(), AUDIENCE, "ann", 300);
    let (_, _, list) = rpc(&base, Some(&ann), "tools/list", json!({}), None).await;
    assert!(!names(&list).contains(&"check_table".to_string()));
}

/// Agents find the verified question first, run its query, and get the mark with the answer.
#[tokio::test]
async fn verified_questions_come_first_and_answers_say_so() {
    let lake = Lake::new().await;
    lake.policy("exchanged-ann", Policy::default());
    let base = spawn(&exchange(&lake)).await;
    let ann = token(&lake.issuer(), AUDIENCE, "ann", 300);
    let (_, _, r) = rpc(
        &base,
        Some(&ann),
        "tools/call",
        call("search", json!({"query": "revenue region"})),
        None,
    )
    .await;
    let first = &r["result"]["structuredContent"]["matches"][0];
    assert_eq!(
        (first["kind"].clone(), first["name"].clone()),
        (json!("verified"), json!("Revenue by region")),
        "{r}"
    );
    let query = first["query"].clone();
    let (_, _, a) = rpc(
        &base,
        Some(&ann),
        "tools/call",
        call("query_metric", query),
        None,
    )
    .await;
    let v = &a["result"]["structuredContent"]["verified"];
    assert_eq!(v["question"], "Revenue by region", "{a}");
    assert_eq!(v["verified_by"], "finance@example.com");
    let (_, _, a) = rpc(
        &base,
        Some(&ann),
        "tools/call",
        call("query_metric", json!({"metrics": ["orders.total_revenue"]})),
        None,
    )
    .await;
    assert!(
        a["result"]["structuredContent"]["verified"].is_null(),
        "{a}"
    );
    let (_, _, l) = rpc(
        &base,
        Some(&ann),
        "tools/call",
        call("list_metrics", json!({})),
        None,
    )
    .await;
    assert_eq!(
        l["result"]["structuredContent"]["verified_queries"]
            .as_array()
            .unwrap()
            .len(),
        2
    );
}

/// MCP Apps: answers and verdicts name a view, and the view is one self-contained page.
#[cfg(feature = "ui")]
#[tokio::test]
async fn answers_come_with_an_app_view() {
    let lake = Lake::new().await;
    lake.policy("exchanged-ann", Policy::default());
    let mut c = exchange(&lake);
    c.quality.contracts = vec![
        concat!(
            env!("CARGO_MANIFEST_DIR"),
            "/tests/support/events.odcs.yaml"
        )
        .into(),
    ];
    let base = spawn(&c).await;
    let ann = token_with_scope(
        &lake.issuer(),
        AUDIENCE,
        "ann",
        300,
        "berglens:metrics berglens:sql",
    );
    let (_, _, list) = rpc(&base, Some(&ann), "tools/list", json!({}), None).await;
    let ui = |name: &str| {
        list["result"]["tools"]
            .as_array()
            .unwrap()
            .iter()
            .find(|t| t["name"] == name)
            .map(|t| t["_meta"]["ui"]["resourceUri"].clone())
            .unwrap()
    };
    if ui("query_metric").is_null() {
        eprintln!("the UI is not built: no app view to check");
        return;
    }
    for t in ["query_metric", "query_sql", "check_table"] {
        assert_eq!(ui(t), json!("ui://berglens/answer"), "{t}");
    }
    assert!(
        ui("list_metrics").is_null(),
        "only tools whose result the view renders"
    );

    let (_, _, r) = rpc(&base, Some(&ann), "resources/list", json!({}), None).await;
    let res = &r["result"]["resources"][0];
    assert_eq!(
        (res["uri"].clone(), res["mimeType"].clone()),
        (
            json!("ui://berglens/answer"),
            json!("text/html;profile=mcp-app")
        ),
        "{r}"
    );

    let (_, _, r) = rpc(
        &base,
        Some(&ann),
        "resources/read",
        json!({"uri": "ui://berglens/answer", "name": "ui://berglens/answer"}),
        None,
    )
    .await;
    let page = &r["result"]["contents"][0];
    assert_eq!(page["mimeType"], "text/html;profile=mcp-app", "{r}");
    assert_eq!(page["_meta"]["ui"]["prefersBorder"], true);
    let html = page["text"].as_str().unwrap();
    assert!(
        html.starts_with("<!doctype html>")
            && html.contains("<script>")
            && html.contains("ui/initialize")
    );
    assert!(
        !html.contains(" src=") && !html.contains("<link"),
        "self-contained: no network"
    );

    let (_, _, r) = rpc(
        &base,
        Some(&ann),
        "resources/read",
        json!({"uri": "ui://berglens/nope", "name": "ui://berglens/nope"}),
        None,
    )
    .await;
    assert!(r["error"].is_object(), "{r}");
}
