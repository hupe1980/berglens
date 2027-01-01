//! The HTTP surface: who may call it from where, requests that say something it does not know, and
//! values that arrive exactly as the engine computed them.

mod support;

use berglens::config::{Config, IdentityMode, McpServer, ToolGroup};
use berglens::secret::Secret;
use berglens::server::{AppState, router};
use serde_json::{Value, json};
use support::{AUDIENCE, Lake, Policy, token};

async fn spawn(cfg: &Config) -> String {
    let app = router(AppState::new(cfg).unwrap());
    let l = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = l.local_addr().unwrap();
    tokio::spawn(async move { axum::serve(l, app).await.unwrap() });
    format!("http://{addr}")
}

fn contracts(c: &mut Config) {
    c.quality.contracts = vec![
        concat!(
            env!("CARGO_MANIFEST_DIR"),
            "/tests/support/events.odcs.yaml"
        )
        .into(),
    ];
}

fn service(lake: &Lake) -> Config {
    lake.policy("svc", Policy::default());
    let mut c = lake.config(None);
    c.identity.mode = Some(IdentityMode::Service);
    c.identity.token = Some(Secret::new("svc"));
    contracts(&mut c);
    c
}

async fn body(r: reqwest::Response) -> (u16, String, Value) {
    let status = r.status().as_u16();
    let kind = r
        .headers()
        .get("content-type")
        .map(|v| v.to_str().unwrap().to_string())
        .unwrap_or_default();
    let text = r.text().await.unwrap();
    (
        status,
        kind,
        serde_json::from_str(&text).unwrap_or(Value::String(text)),
    )
}

fn sql(base: &str, q: &str) -> reqwest::RequestBuilder {
    reqwest::Client::new()
        .post(format!("{base}/v1/query"))
        .json(&json!({"sql": q}))
}

/// A page whose name was rebound to this address sends its own name as `Host`.
#[tokio::test]
async fn a_foreign_host_reads_nothing_and_is_told_the_setting() {
    let lake = Lake::new().await;
    let base = spawn(&service(&lake)).await;
    let (status, kind, v) = body(
        sql(&base, "select id from sales.orders")
            .header("host", "evil.example:7070")
            .send()
            .await
            .unwrap(),
    )
    .await;
    assert_eq!(status, 403, "{v}");
    assert_eq!(kind, "application/problem+json");
    let detail = v["detail"].as_str().unwrap();
    assert!(
        detail.contains("evil.example") && detail.contains("server.allowed_hosts"),
        "{detail}"
    );
    assert!(
        lake.recorded().is_empty(),
        "nothing reached the catalog as the service"
    );
    // Probes name the pod's address; they learn nothing.
    let r = reqwest::Client::new()
        .get(format!("{base}/healthz"))
        .header("host", "10.1.2.3:7070")
        .send()
        .await
        .unwrap();
    assert_eq!(r.status(), 200);
}

#[tokio::test]
async fn another_sites_page_cannot_start_checks() {
    let lake = Lake::new().await;
    let base = spawn(&service(&lake)).await;
    let c = reqwest::Client::new();
    let post = || c.post(format!("{base}/v1/quality/check"));
    // `fetch(url, {method: "POST", mode: "no-cors"})`: no body, no content type.
    let (status, _, v) = body(
        post()
            .header("origin", "https://evil.example")
            .send()
            .await
            .unwrap(),
    )
    .await;
    assert_eq!(status, 403, "{v}");
    assert!(
        v["detail"]
            .as_str()
            .unwrap()
            .contains("server.allowed_origins"),
        "{v}"
    );
    // An <img> or a no-cors GET carries no Origin, only fetch metadata.
    let r = c
        .get(format!("{base}/v1/quality/verdict?table=sales.events"))
        .header("sec-fetch-site", "cross-site")
        .send()
        .await
        .unwrap();
    assert_eq!(r.status(), 403);
    // And a check always says what it checks.
    let (status, kind, v) = body(post().send().await.unwrap()).await;
    assert_eq!(
        (status, kind.as_str()),
        (415, "application/problem+json"),
        "{v}"
    );
    assert!(lake.recorded().is_empty());
}

#[tokio::test]
async fn the_ui_and_configured_names_are_accepted() {
    let lake = Lake::new().await;
    let mut cfg = service(&lake);
    cfg.server.allowed_hosts = vec!["berglens".into()];
    cfg.server.allowed_origins = vec!["https://app.example".into()];
    cfg.server.public_url = Some("https://lens.example.com".into());
    let base = spawn(&cfg).await;
    let own = base.clone();
    for (host, origin) in [
        (None, Some(own.as_str())),
        (Some("localhost:7070"), Some("http://localhost:7070")),
        (Some("berglens:7070"), None),
        // TLS ends at a proxy, which may keep the public name or send its upstream's.
        (Some("lens.example.com"), Some("https://lens.example.com")),
        (Some("berglens:7070"), Some("https://lens.example.com")),
        (None, Some("https://app.example")),
    ] {
        let mut r = sql(&base, "select 1");
        if let Some(h) = host {
            r = r.header("host", h);
        }
        if let Some(o) = origin {
            r = r.header("origin", o);
        }
        let (status, _, v) = body(r.send().await.unwrap()).await;
        assert_eq!(status, 200, "{host:?} {origin:?}: {v}");
    }
    for origin in [
        "null",
        "http://127.0.0.1:1",
        "https://lens.example.com.evil",
    ] {
        let r = sql(&base, "select 1").header("origin", origin);
        assert_eq!(r.send().await.unwrap().status(), 403, "{origin}");
    }
    // A link to the UI from another site is a navigation, not an attack.
    #[cfg(feature = "ui")]
    {
        let r = reqwest::Client::new()
            .get(format!("{base}/ui/"))
            .header("sec-fetch-site", "cross-site")
            .send()
            .await
            .unwrap();
        assert_eq!(r.status(), 200);
    }
}

/// A key the server does not know must never quietly answer another question.
#[tokio::test]
async fn unknown_keys_are_refused() {
    let lake = Lake::new().await;
    let mut cfg = lake.config(None);
    contracts(&mut cfg);
    let base = spawn(&cfg).await;
    let c = reqwest::Client::new();
    // `branch` for `ref` must not answer about main.
    for q in [
        "/v1/quality/verdict?table=sales.events&branch=audit",
        "/v1/quality/last-publishable?table=sales.events&deep=3",
        "/v1/tables?ns=sales",
        "/v1/metrics?modle=shop",
    ] {
        let (status, kind, v) = body(c.get(format!("{base}{q}")).send().await.unwrap()).await;
        assert_eq!(
            (status, kind.as_str()),
            (400, "application/problem+json"),
            "{q}: {v}"
        );
        assert!(
            v["detail"].as_str().unwrap().contains("unknown field"),
            "{v}"
        );
    }
    for (path, b) in [
        ("/v1/quality/check", json!({"tabel": "sales.events"})),
        ("/v1/query", json!({"sql": "select 1", "limit": 5})),
        (
            "/v1/erasure",
            json!({"table": "t", "where": "x = 1", "ref": "a"}),
        ),
        (
            "/v1/metrics/query",
            json!({"model": 5, "metrics": ["orders.total_revenue"]}),
        ),
    ] {
        let (status, kind, v) = body(
            c.post(format!("{base}{path}"))
                .json(&b)
                .send()
                .await
                .unwrap(),
        )
        .await;
        assert_eq!(
            (status, kind.as_str()),
            (422, "application/problem+json"),
            "{path}: {v}"
        );
        assert!(v["request_id"].is_string());
    }
}

#[tokio::test]
async fn values_arrive_exactly() {
    let lake = Lake::new().await;
    let base = spawn(&lake.config(None)).await;
    let rows = |q: &'static str| {
        let base = base.clone();
        async move {
            let (status, _, v) = body(sql(&base, q).send().await.unwrap()).await;
            assert_eq!(status, 200, "{q}: {v}");
            v["rows"].clone()
        }
    };
    assert_eq!(
        rows("select cast('12345678901234567.80' as decimal(38, 2)) as d, 9007199254740993 as big, -9007199254740993 as low, 9007199254740991 as safe, 0.1 as f, null as n").await,
        json!([["12345678901234567.80", "9007199254740993", "-9007199254740993", 9007199254740991i64, 0.1, null]])
    );
    // Inside a list and a struct too.
    assert_eq!(
        rows("select [9007199254740993, 1] as l, named_struct('d', cast('1.50' as decimal(5, 2))) as s").await,
        json!([[["9007199254740993", 1], {"d": "1.50"}]])
    );
    // Two columns, one name.
    assert_eq!(
        rows("select a.id, b.id from sales.orders a join sales.orders b on b.id = a.id + 1 where a.id = 1").await,
        json!([[1, 2]])
    );
    // Not a number, and not a NULL either.
    assert_eq!(
        rows("select cast('NaN' as double) as x, cast('-inf' as double) as y").await,
        json!([["NaN", "-Infinity"]])
    );
    // A type JSON has no form for is text, never a missing row.
    let v = rows("select interval '1 day' as i").await;
    assert!(v[0][0].is_string(), "{v}");
}

/// Definitions name metrics, owners and physical tables: they need a caller like any answer.
#[tokio::test]
async fn definitions_need_a_caller() {
    let lake = Lake::new().await;
    lake.policy("exchanged-ann", Policy::default());
    let mut c = lake.config(None);
    c.identity.mode = Some(IdentityMode::Exchange);
    c.identity.issuer = Some(lake.issuer());
    c.identity.audience = Some(AUDIENCE.into());
    c.identity.client_id = Some("berglens".into());
    c.identity.client_secret = Some(Secret::new("s"));
    let base = spawn(&c).await;
    let http = reqwest::Client::new();
    let ann = token(&lake.issuer(), AUDIENCE, "ann", 300);
    let q = json!({"metrics": ["orders.total_revenue"]});
    let list = || http.get(format!("{base}/v1/metrics"));
    let explain = || http.post(format!("{base}/v1/metrics/explain")).json(&q);
    for (r, name) in [(list(), "list"), (explain(), "explain")] {
        let (status, _, v) = body(r.send().await.unwrap()).await;
        assert_eq!(status, 401, "{name}: {v}");
        assert!(!v.to_string().contains("finance@example.com"));
    }
    for r in [list(), explain()] {
        assert_eq!(r.bearer_auth(&ann).send().await.unwrap().status(), 200);
    }
}

/// A binding that would bind nothing is a mistake, not a limit.
#[tokio::test]
async fn mcp_bindings_that_do_not_apply_are_refused() {
    let lake = Lake::new().await;
    let server = |tools: &[ToolGroup], models: &[&str], tables: &[&str]| McpServer {
        name: "s".into(),
        tools: tools.to_vec(),
        models: models.iter().map(|s| s.to_string()).collect(),
        tables: tables.iter().map(|s| s.to_string()).collect(),
        scope: None,
        rows: None,
    };
    use ToolGroup::{Check, Metrics, Sql};
    for (srv, says) in [
        (server(&[Metrics], &["shop"], &["sales.*"]), "tables"),
        (server(&[Metrics, Sql], &[], &["sales.*"]), "models"),
        (server(&[Check], &["shop"], &[]), "models"),
        (server(&[Sql], &[], &["orders"]), "orders"),
    ] {
        let mut c = service(&lake);
        c.mcp.servers = vec![srv.clone()];
        let e = AppState::new(&c)
            .err()
            .unwrap_or_else(|| panic!("accepted {srv:?}"))
            .to_string();
        assert!(e.contains(says), "{e}");
    }
    for srv in [
        server(&[Metrics], &["shop"], &[]),
        server(&[Metrics, Sql], &["shop"], &["sales.**"]),
    ] {
        let mut c = service(&lake);
        c.mcp.servers = vec![srv];
        assert!(AppState::new(&c).is_ok());
    }
}

/// Everything that asks the catalog waits for one of `max_concurrent` slots.
#[tokio::test]
async fn listings_wait_for_a_slot() {
    let lake = Lake::new().await;
    let mut cfg = service(&lake);
    cfg.server.max_concurrent = 1;
    cfg.budget.timeout = std::time::Duration::from_millis(300);
    let state = AppState::new(&cfg).unwrap();
    let busy = state.slot().await.unwrap();
    let l = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let base = format!("http://{}", l.local_addr().unwrap());
    let app = router(state);
    tokio::spawn(async move { axum::serve(l, app).await.unwrap() });
    for path in ["/v1/tables", "/v1/products", "/v1/tables/sales/orders"] {
        let r = reqwest::get(format!("{base}{path}")).await.unwrap();
        assert_eq!(r.status(), 503, "{path}");
    }
    assert!(lake.recorded().is_empty(), "nothing asked the catalog");
    drop(busy);
    let r = reqwest::get(format!("{base}/v1/tables")).await.unwrap();
    assert_ne!(r.status(), 503);
}

#[tokio::test]
async fn parameters_are_values_never_sql() {
    let lake = Lake::new().await;
    let base = spawn(&service(&lake)).await;
    let ask = |sql: &str, params: Value| {
        let r = reqwest::Client::new()
            .post(format!("{base}/v1/query"))
            .json(&json!({"sql": sql, "params": params}));
        async move { body(r.send().await.unwrap()).await }
    };
    let (status, _, v) = ask("select id from sales.orders where id = $1", json!([2])).await;
    assert_eq!((status, &v["rows"]), (200, &json!([[2]])), "{v}");
    let hostile = "EU' or 1 = 1 --";
    let (status, _, v) = ask(
        "select id from sales.orders where region = $region",
        json!({"region": hostile}),
    )
    .await;
    assert_eq!((status, &v["rows"]), (200, &json!([])), "{v}");
    for (params, says) in [
        (json!([]), "$1 has no value"),
        (json!("x"), "params is an array"),
        (json!([[1]]), "parameter"),
    ] {
        let (status, _, v) = ask("select id from sales.orders where id = $1", params).await;
        assert_eq!(status, 400, "{v}");
        assert!(v["detail"].as_str().unwrap().contains(says), "{v}");
    }
}

/// JSON that hides its depth inside the marker of a raw value. A parser that follows it overflows the
/// stack, which ends the process and not only the request.
#[tokio::test]
async fn deeply_nested_values_do_not_stop_the_server() {
    let lake = Lake::new().await;
    let base = spawn(&service(&lake)).await;
    let mut nested = "1".to_string();
    for _ in 0..200 {
        let text = format!("{}{nested}{}", "[".repeat(120), "]".repeat(120))
            .replace('\\', "\\u005c")
            .replace('"', "\\u0022");
        nested = format!(r#"{{"$serde_json::private::RawValue":"{text}"}}"#);
    }
    let send = |params: String| {
        let r = reqwest::Client::new()
            .post(format!("{base}/v1/query"))
            .header("content-type", "application/json")
            .body(format!(
                r#"{{"sql":"select id from sales.orders where id = $1","params":{params}}}"#
            ));
        async move { r.send().await.unwrap().status().as_u16() }
    };
    for hostile in [
        format!("[{nested}]"),
        format!("{}1{}", "[".repeat(5000), "]".repeat(5000)),
    ] {
        let status = send(hostile).await;
        assert!((400..500).contains(&status) && status != 413, "{status}");
    }
    assert_eq!(send("[2]".into()).await, 200);
}

/// Every read surface, then: only reads reached the catalog, and no table file changed.
#[tokio::test]
async fn nothing_is_written() {
    fn files(
        dir: &std::path::Path,
        out: &mut Vec<(std::path::PathBuf, u64, std::time::SystemTime)>,
    ) {
        for e in std::fs::read_dir(dir).unwrap() {
            let p = e.unwrap().path();
            let m = p.metadata().unwrap();
            if m.is_dir() {
                files(&p, out);
            } else {
                out.push((p, m.len(), m.modified().unwrap()));
            }
        }
        out.sort();
    }
    let lake = Lake::new().await;
    let base = spawn(&service(&lake)).await;
    let mut before = Vec::new();
    files(lake.dir.path(), &mut before);
    assert!(!before.is_empty());

    let http = reqwest::Client::new();
    for path in [
        "/v1/tables",
        "/v1/tables/sales/orders",
        "/v1/quality/verdict?table=sales.events",
    ] {
        let (status, _, v) = body(http.get(format!("{base}{path}")).send().await.unwrap()).await;
        assert_eq!(status, 200, "{path}: {v}");
    }
    for (path, request) in [
        (
            "/v1/query",
            json!({"sql": "select count(*) from sales.orders"}),
        ),
        ("/v1/quality/check", json!({"table": "sales.events"})),
        (
            "/v1/erasure",
            json!({"table": "sales.orders", "where": "id = 1"}),
        ),
    ] {
        let r = http.post(format!("{base}{path}")).json(&request).send();
        let (status, _, v) = body(r.await.unwrap()).await;
        assert_eq!(status, 200, "{path}: {v}");
    }
    for refused in [
        "insert into sales.orders select * from sales.orders",
        "copy (select 1) to '/tmp/x.csv'",
        "drop table sales.orders",
    ] {
        let (status, _, v) = body(sql(&base, refused).send().await.unwrap()).await;
        assert_eq!(status, 400, "{refused}: {v}");
    }

    let mut after = Vec::new();
    files(lake.dir.path(), &mut after);
    assert_eq!(before, after);
    for r in lake.recorded() {
        assert!(
            r.method == "GET" || r.path.ends_with("/plan"),
            "{} {}",
            r.method,
            r.path
        );
    }
}
