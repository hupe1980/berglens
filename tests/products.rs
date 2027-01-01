//! Data products (ODPS 1.1): listing, owners, ports resolved to contracts and tables, tables shown
//! only to callers who can load them, MCP tools and the CLI.

mod support;

use berglens::config::{Config, IdentityMode};
use berglens::products::Products;
use berglens::secret::Secret;
use berglens::server::{AppState, router};
use serde_json::{Value, json};
use support::{AUDIENCE, Lake, Policy, token};

const PRODUCT: &str = concat!(env!("CARGO_MANIFEST_DIR"), "/tests/support/sales.odps.yaml");

fn config(lake: &Lake) -> Config {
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
    c.quality.products = vec![PRODUCT.into()];
    c
}

async fn spawn(c: &Config) -> String {
    let app = router(AppState::new(c).unwrap());
    let l = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let base = format!("http://{}", l.local_addr().unwrap());
    tokio::spawn(async move { axum::serve(l, app).await.unwrap() });
    base
}

async fn get(base: &str, path: &str, bearer: Option<&str>) -> (u16, Value) {
    let mut r = reqwest::Client::new().get(format!("{base}{path}"));
    if let Some(b) = bearer {
        r = r.bearer_auth(b);
    }
    let resp = r.send().await.unwrap();
    (
        resp.status().as_u16(),
        resp.json().await.unwrap_or(Value::Null),
    )
}

fn port<'a>(p: &'a Value, name: &str) -> &'a Value {
    p["output_ports"]
        .as_array()
        .unwrap()
        .iter()
        .find(|x| x["name"] == name)
        .unwrap()
}

#[tokio::test]
async fn products_with_owners_ports_and_tables() {
    let lake = Lake::new().await;
    let base = spawn(&config(&lake)).await;
    let (_, v) = get(&base, "/v1/products", None).await;
    let p = &v["products"][0];
    assert_eq!(p["id"], "sales", "{v}");
    assert_eq!(p["owners"], json!(["Ann"]));
    assert_eq!(p["support"][0]["channel"], "#sales-data");
    assert!(
        p["description"]["purpose"]
            .as_str()
            .unwrap()
            .starts_with("Orders")
    );
    assert_eq!(port(p, "orders")["tables"], json!(["sales.orders"]));
    assert_eq!(port(p, "events")["tables"], json!(["sales.events"]));
    assert_eq!(port(p, "events")["contract_version"], "1.0.0");
    let archive = port(p, "archive");
    assert_eq!(
        (
            archive["contract_status"].clone(),
            archive["tables"].clone()
        ),
        (json!("not-loaded"), json!([]))
    );

    let (status, one) = get(&base, "/v1/products/sales", None).await;
    assert_eq!((status, one["id"].clone()), (200, json!("sales")));
    let (status, _) = get(&base, "/v1/products/nope", None).await;
    assert_eq!(status, 404);

    // The table page names the product that offers it.
    let (_, t) = get(&base, "/v1/tables/sales/events", None).await;
    assert_eq!(t["products"], json!([{"id": "sales", "name": "Sales"}]));
}

/// A table the caller's catalog hides is never named.
#[tokio::test]
async fn hidden_tables_are_not_named() {
    let lake = Lake::new().await;
    lake.policy(
        "hid",
        Policy {
            hidden: vec!["sales.events".into()],
            ..Default::default()
        },
    );
    let base = spawn(&config(&lake)).await;
    let (_, v) = get(&base, "/v1/products", Some("hid")).await;
    let p = &v["products"][0];
    assert_eq!(port(p, "events")["tables"], json!([]), "{v}");
    assert_eq!(port(p, "orders")["tables"], json!(["sales.orders"]));
    assert!(!v.to_string().contains("sales.events"));
}

#[tokio::test]
async fn agents_list_and_describe_products() {
    let lake = Lake::new().await;
    lake.policy("exchanged-ann", Policy::default());
    lake.policy(
        "exchanged-hid",
        Policy {
            hidden: vec!["sales.events".into()],
            ..Default::default()
        },
    );
    let mut c = config(&lake);
    c.identity.mode = Some(IdentityMode::Exchange);
    c.identity.issuer = Some(lake.issuer());
    c.identity.audience = Some(AUDIENCE.into());
    c.identity.client_id = Some("berglens".into());
    c.identity.client_secret = Some(Secret::new("s"));
    let base = spawn(&c).await;
    let call = |who: &'static str, method: &'static str, params: Value| {
        let base = base.clone();
        let t = token(&lake.issuer(), AUDIENCE, who, 300);
        async move {
            let mut params = params;
            params["_meta"] = json!({"io.modelcontextprotocol/protocolVersion": "2026-07-28", "io.modelcontextprotocol/clientCapabilities": {}});
            let mut r = reqwest::Client::new()
                .post(format!("{base}/mcp"))
                .bearer_auth(t)
                .header("accept", "application/json, text/event-stream")
                .header("mcp-protocol-version", "2026-07-28")
                .header("mcp-method", method)
                .json(
                    &json!({"jsonrpc": "2.0", "id": 1, "method": method, "params": params.clone()}),
                );
            if let Some(n) = params.get("name").and_then(Value::as_str) {
                r = r.header("mcp-name", n);
            }
            r.send().await.unwrap().json::<Value>().await.unwrap()
        }
    };
    let l = call("ann", "tools/list", json!({})).await;
    let names: Vec<&str> = l["result"]["tools"]
        .as_array()
        .unwrap()
        .iter()
        .map(|t| t["name"].as_str().unwrap())
        .collect();
    assert!(
        names.contains(&"list_products") && names.contains(&"describe_product"),
        "{names:?}"
    );

    let r = call(
        "ann",
        "tools/call",
        json!({"name": "describe_product", "arguments": {"id": "sales"}}),
    )
    .await;
    let p = &r["result"]["structuredContent"];
    assert_eq!(p["owners"], json!(["Ann"]), "{r}");
    assert_eq!(port(p, "events")["tables"], json!(["sales.events"]));

    let r = call(
        "hid",
        "tools/call",
        json!({"name": "list_products", "arguments": {}}),
    )
    .await;
    assert!(!r.to_string().contains("sales.events"), "{r}");

    let r = call(
        "ann",
        "tools/call",
        json!({"name": "describe_product", "arguments": {"id": "nope"}}),
    )
    .await;
    let e = &r["result"]["structuredContent"]["error"];
    assert_eq!(e["code"], "not-found");
    assert!(
        e["message"].as_str().unwrap().contains("sales"),
        "names what exists"
    );
}

/// A file that is not a data product, or repeats an id, does not load.
#[test]
fn invalid_products_do_not_load() {
    let dir = tempfile::tempdir().unwrap();
    let text = std::fs::read_to_string(PRODUCT).unwrap();
    std::fs::write(dir.path().join("a.odps.yaml"), &text).unwrap();
    std::fs::write(dir.path().join("b.odps.yaml"), &text).unwrap();
    let e = Products::load(&[dir.path().to_path_buf()])
        .unwrap_err()
        .to_string();
    assert!(e.contains("product sales is defined twice"), "{e}");

    let other = dir.path().join("c.yaml");
    std::fs::write(
        &other,
        text.replace("kind: DataProduct", "kind: DataContract"),
    )
    .unwrap();
    let e = Products::load(&[other]).unwrap_err().to_string();
    assert!(e.contains("not DataProduct"), "{e}");
}

#[tokio::test(flavor = "multi_thread")]
async fn the_cli_lists_products() {
    let lake = Lake::new().await;
    let c = config(&lake);
    let out = tokio::task::spawn_blocking(move || {
        assert_cmd::Command::cargo_bin("berglens")
            .unwrap()
            .env(
                "BERGLENS_CATALOG",
                lake.config(None).catalog.url.clone().unwrap(),
            )
            .env("BERGLENS_PRODUCTS", PRODUCT)
            .env(
                "BERGLENS_CONTRACTS",
                std::env::join_paths(&c.quality.contracts).unwrap(),
            )
            .arg("products")
            .output()
            .unwrap()
    })
    .await
    .unwrap();
    let text = String::from_utf8(out.stdout).unwrap();
    assert!(
        text.contains("📦 Sales (sales) · active · commerce · owner Ann"),
        "{text}"
    );
    assert!(
        text.contains("↳ events · events-contract → sales.events"),
        "{text}"
    );
    assert!(
        text.contains("archive-contract (contract not loaded)"),
        "{text}"
    );
}

/// ODPS: a port's version is the version of its contract.
#[test]
fn a_port_gets_the_contract_of_its_version() {
    use berglens::products::{ContractStatus, Product};
    use berglens::quality::Contracts;
    let contract = |version: &str, table: &str| {
        serde_json::from_value(json!({
            "id": "c", "version": version, "schema": [{"name": table}],
            "servers": [{"type": "iceberg", "namespace": "ns"}],
        }))
        .unwrap()
    };
    let product: Product = serde_json::from_value(json!({
        "kind": "DataProduct", "id": "p",
        "outputPorts": [
            {"name": "one", "contractId": "c", "version": "1.0.0"},
            {"name": "two", "contractId": "c", "version": "2.0.0"},
            {"name": "other", "contractId": "c", "version": "1.0.1"},
            {"name": "any", "contractId": "c"},
            {"name": "gone", "contractId": "x", "version": "1.0.0"},
            {"name": "bare"},
        ],
    }))
    .unwrap();
    let contracts =
        Contracts::from_contracts(vec![contract("1.0.0", "old"), contract("2.0.0", "new")]);
    let got: Vec<_> = product
        .resolve(&contracts)
        .into_iter()
        .map(|p| (p.contract_status, p.contract_version, p.tables.join(",")))
        .collect();
    let v = |s: &str| Some(s.to_string());
    assert_eq!(
        got,
        [
            (ContractStatus::Matched, v("1.0.0"), "ns.old".into()),
            (ContractStatus::Matched, v("2.0.0"), "ns.new".into()),
            (ContractStatus::VersionMismatch, v("1.0.0"), "ns.old".into()),
            (ContractStatus::Unversioned, v("1.0.0"), "ns.old".into()),
            (ContractStatus::NotLoaded, None, String::new()),
            (ContractStatus::None, None, String::new()),
        ]
    );
}
