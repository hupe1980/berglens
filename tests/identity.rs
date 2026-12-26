//! `serve` with the three identity modes: validation, exchange-only forwarding, isolation,
//! correlation, redaction.

mod support;

use std::sync::{Arc, Mutex};

use berglens::config::{Config, IdentityMode};
use berglens::secret::Secret;
use berglens::server::{AppState, check_listen, router};
use serde_json::{Value, json};
use support::{AUDIENCE, Lake, Policy, token};

fn exchange_config(lake: &Lake) -> Config {
    let mut c = lake.config(None);
    c.identity.mode = Some(IdentityMode::Exchange);
    c.identity.issuer = Some(lake.issuer());
    c.identity.audience = Some(AUDIENCE.into());
    c.identity.client_id = Some("berglens".into());
    c.identity.client_secret = Some(Secret::new("CLIENT-SECRET-VALUE"));
    c.identity.exchange.audience = Some("catalog".into());
    c
}

async fn spawn(cfg: &Config) -> String {
    let app = router(AppState::new(cfg).unwrap());
    let l = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = l.local_addr().unwrap();
    tokio::spawn(async move { axum::serve(l, app).await.unwrap() });
    format!("http://{addr}")
}

async fn query(
    base: &str,
    bearer: Option<&str>,
    sql: &str,
    headers: &[(&str, &str)],
) -> (u16, reqwest::header::HeaderMap, Value) {
    let mut r = reqwest::Client::new()
        .post(format!("{base}/v1/query"))
        .json(&json!({"sql": sql}));
    if let Some(b) = bearer {
        r = r.bearer_auth(b);
    }
    for (k, v) in headers {
        r = r.header(*k, *v);
    }
    let resp = r.send().await.unwrap();
    let status = resp.status().as_u16();
    let h = resp.headers().clone();
    (status, h, resp.json().await.unwrap_or(Value::Null))
}

fn b64(v: &Value) -> String {
    const A: &[u8] = b"ABCDEFGHIJKLMNOPQRSTUVWXYZabcdefghijklmnopqrstuvwxyz0123456789-_";
    let bytes = v.to_string().into_bytes();
    let mut out = String::new();
    for chunk in bytes.chunks(3) {
        let n = chunk
            .iter()
            .enumerate()
            .fold(0u32, |a, (i, b)| a | (*b as u32) << (16 - 8 * i));
        for i in 0..=chunk.len() {
            out.push(A[((n >> (18 - 6 * i)) & 63) as usize] as char);
        }
    }
    out
}

#[tokio::test]
async fn bad_tokens_are_refused_before_any_catalog_call() {
    let lake = Lake::new().await;
    let base = spawn(&exchange_config(&lake)).await;
    let iss = lake.issuer();
    let now = support::chrono_now();
    let claims = json!({"iss": iss, "aud": AUDIENCE, "sub": "mallory", "exp": now + 300});
    let unsigned = format!(
        "{}.{}.",
        b64(&json!({"alg": "none", "typ": "JWT"})),
        b64(&claims)
    );
    let hs = jsonwebtoken::encode(
        &jsonwebtoken::Header::new(jsonwebtoken::Algorithm::HS256),
        &claims,
        &jsonwebtoken::EncodingKey::from_secret(support::N.as_bytes()).unwrap(),
    )
    .unwrap();
    let bad = [
        unsigned,
        hs,
        token("https://evil.example", AUDIENCE, "mallory", 300),
        token(&iss, "someone-else", "mallory", 300),
        token(&iss, AUDIENCE, "mallory", -3600),
    ];
    for t in &bad {
        let (status, h, body) = query(&base, Some(t), "select 1", &[]).await;
        assert_eq!(status, 401, "{body}");
        assert_eq!(h.get("www-authenticate").unwrap(), "Bearer");
    }
    let (status, _, _) = query(&base, None, "select 1", &[]).await;
    assert_eq!(status, 401);
    assert!(
        lake.recorded()
            .iter()
            .all(|r| !r.path.starts_with("/v1/") && r.path != "/idp/token"),
        "{:?}",
        lake.recorded()
    );
}

#[tokio::test]
async fn exchange_forwards_only_the_exchanged_token_and_isolates_callers() {
    let lake = Lake::new().await;
    let f = |r: &str| json!({"required-row-filter": {"type": "eq", "left": {"type": "reference", "id": 2}, "right": r}});
    lake.policy(
        "exchanged-alice",
        Policy {
            restrictions: Some(f("EU")),
            ..Default::default()
        },
    );
    lake.policy(
        "exchanged-bob",
        Policy {
            restrictions: Some(f("US")),
            ..Default::default()
        },
    );
    let base = spawn(&exchange_config(&lake)).await;
    let alice = token(&lake.issuer(), AUDIENCE, "alice", 300);
    let bob = token(&lake.issuer(), AUDIENCE, "bob", 300);
    let sql = "select distinct region from sales.orders";
    for (t, want) in [(&alice, "EU"), (&bob, "US"), (&alice, "EU")] {
        let (status, _, body) = query(&base, Some(t), sql, &[]).await;
        assert_eq!(status, 200, "{body}");
        assert_eq!(body["rows"], json!([[want]]));
        assert_eq!(body["provenance"]["identity"], "exchange");
    }
    let rec = lake.recorded();
    let catalog_auth: Vec<String> = rec
        .iter()
        .filter(|r| r.path.starts_with("/v1/"))
        .filter_map(|r| r.authorization.clone())
        .collect();
    assert!(!catalog_auth.is_empty());
    assert!(
        catalog_auth
            .iter()
            .all(|a| a == "Bearer exchanged-alice" || a == "Bearer exchanged-bob"),
        "{catalog_auth:?}"
    );
    assert!(
        catalog_auth
            .iter()
            .all(|a| !a.contains(&alice) && !a.contains(&bob))
    );
    let loads = rec
        .iter()
        .filter(|r| r.path.ends_with("/tables/orders"))
        .count();
    assert_eq!(
        loads, 3,
        "one load per request: nothing is cached across identities"
    );
    let exchanged = rec.iter().filter(|r| r.path == "/idp/token").count();
    assert_eq!(exchanged, 2, "one exchange per inbound token");
}

#[tokio::test]
async fn correlation_reaches_the_catalog() {
    let lake = Lake::new().await;
    let base = spawn(&lake.config(None)).await;
    let tp = "00-4bf92f3577b34da6a3ce929d0e0e4736-00f067aa0ba902b7-01";
    let (status, h, body) = query(
        &base,
        None,
        "select count(*) from sales.orders",
        &[("traceparent", tp), ("x-request-id", "bad\tid")],
    )
    .await;
    assert_eq!(status, 200, "{body}");
    let rid = h.get("x-request-id").unwrap().to_str().unwrap().to_string();
    assert_eq!(body["provenance"]["request_id"], rid);
    let calls: Vec<_> = lake
        .recorded()
        .into_iter()
        .filter(|r| r.path.starts_with("/v1/"))
        .collect();
    assert!(
        calls
            .iter()
            .all(|r| r.request_id.as_deref() == Some(rid.as_str()))
    );
    assert!(calls.iter().all(|r| {
        r.traceparent
            .as_deref()
            .unwrap()
            .contains("4bf92f3577b34da6a3ce929d0e0e4736")
    }));
}

#[tokio::test]
async fn serve_refuses_public_address_without_identity_mode() {
    let lake = Lake::new().await;
    let mut c = lake.config(None);
    c.identity.mode = None;
    c.server.listen = "0.0.0.0:7070".parse().unwrap();
    let e = check_listen(&c).unwrap_err();
    assert!(e.to_string().contains("identity mode"), "{e}");
    c.server.listen = "127.0.0.1:7070".parse().unwrap();
    assert!(check_listen(&c).is_ok());
}

#[tokio::test]
async fn rejected_catalog_token_fails_without_changing_identity() {
    let lake = Lake::new().await;
    let base = spawn(&lake.config(None)).await;
    let (status, _, body) = query(
        &base,
        Some("expired-catalog-token"),
        "select 1 from sales.orders",
        &[],
    )
    .await;
    assert_eq!(status, 401, "{body}");
    let auths: Vec<_> = lake
        .recorded()
        .into_iter()
        .filter(|r| r.path.starts_with("/v1/"))
        .map(|r| r.authorization)
        .collect();
    assert!(
        auths
            .iter()
            .all(|a| a.as_deref() == Some("Bearer expired-catalog-token")),
        "{auths:?}"
    );
}

#[derive(Clone, Default)]
struct Capture(Arc<Mutex<Vec<u8>>>);
impl std::io::Write for Capture {
    fn write(&mut self, b: &[u8]) -> std::io::Result<usize> {
        self.0.lock().unwrap().extend_from_slice(b);
        Ok(b.len())
    }
    fn flush(&mut self) -> std::io::Result<()> {
        Ok(())
    }
}

#[tokio::test]
async fn secrets_never_reach_logs_errors_or_provenance() {
    let cap = Capture::default();
    let c2 = cap.clone();
    let sub = tracing_subscriber::fmt()
        .with_max_level(tracing::Level::TRACE)
        .with_writer(move || c2.clone())
        .finish();
    let _g = tracing::subscriber::set_default(sub);
    let lake = Lake::new().await;
    lake.policy(
        "exchanged-alice",
        Policy {
            server_planning: true,
            presign: true,
            ..Default::default()
        },
    );
    let cfg = exchange_config(&lake);
    let base = spawn(&cfg).await;
    let alice = token(&lake.issuer(), AUDIENCE, "alice", 300);
    let mut bodies = String::new();
    for sql in [
        "select count(*) from sales.orders",
        "select * from sales.nope",
        "select cast(email as int) from sales.orders",
    ] {
        let (_, _, b) = query(&base, Some(&alice), sql, &[]).await;
        bodies.push_str(&b.to_string());
    }
    let (_, _, b) = query(&base, Some("not-a-jwt"), "select 1", &[]).await;
    bodies.push_str(&b.to_string());
    let logs = String::from_utf8(cap.0.lock().unwrap().clone()).unwrap();
    for secret in [
        alice.as_str(),
        "CLIENT-SECRET-VALUE",
        "SECRETSIG",
        "exchanged-alice",
        "not-a-jwt",
    ] {
        assert!(!logs.contains(secret), "log leaks {secret}");
        assert!(
            !bodies.contains(secret),
            "response leaks {secret}: {bodies}"
        );
    }
    assert!(!format!("{cfg:?}").contains("CLIENT-SECRET-VALUE"));
}
