//! Operational telemetry: what `/metrics` says after queries and checks — and what it never says.

mod support;

use berglens::server::{AppState, router};
use serde_json::json;
use support::{Lake, Policy};

/// The registry is process-wide, so everything is checked in one test.
#[tokio::test]
async fn metrics_after_queries_and_checks() {
    let lake = Lake::new().await;
    lake.policy(
        "hid",
        Policy {
            hidden: vec!["sales.events".into()],
            ..Default::default()
        },
    );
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
    let tl = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let listen = tl.local_addr().unwrap();
    tokio::spawn(async move {
        axum::serve(tl, berglens::telemetry::router())
            .await
            .unwrap()
    });
    let app = router(AppState::new(&c).unwrap());
    let l = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let base = format!("http://{}", l.local_addr().unwrap());
    tokio::spawn(async move { axum::serve(l, app).await.unwrap() });
    let http = reqwest::Client::new();
    let scrape = || async {
        let r = reqwest::get(format!("http://{listen}/metrics"))
            .await
            .unwrap();
        assert!(
            r.headers()["content-type"]
                .to_str()
                .unwrap()
                .starts_with("text/plain; version=0.0.4")
        );
        r.text().await.unwrap()
    };
    let value = |text: &str, series: &str| -> f64 {
        text.lines()
            .find(|l| l.starts_with(series) && l[series.len()..].starts_with(' '))
            .and_then(|l| l.rsplit(' ').next())
            .and_then(|v| v.parse().ok())
            .unwrap_or(0.0)
    };
    let before = scrape().await;
    for sql in [
        "select count(*) from sales.orders where email = 'very-secret-value'",
        "select region from sales.orders",
    ] {
        let r = http
            .post(format!("{base}/v1/query"))
            .json(&json!({"sql": sql}))
            .send()
            .await
            .unwrap();
        assert!(r.status().is_success());
    }
    let r = http
        .post(format!("{base}/v1/query"))
        .json(&json!({"sql": "delete from sales.orders"}))
        .send()
        .await
        .unwrap();
    assert!(!r.status().is_success());
    for (table, bearer) in [
        ("sales.orders", None),
        ("sales.events", None),
        ("sales.events", Some("hid")),
    ] {
        let mut r = http
            .post(format!("{base}/v1/quality/check"))
            .json(&json!({"table": table}));
        if let Some(b) = bearer {
            r = r.bearer_auth(b);
        }
        r.send().await.unwrap();
    }
    let after = scrape().await;
    let delta = |series: &str| value(&after, series) - value(&before, series);
    assert!(
        delta(r#"berglens_queries_total{outcome="ok"}"#) >= 2.0,
        "{after}"
    );
    assert!(
        delta(r#"berglens_queries_total{outcome="refused"}"#) >= 1.0,
        "the delete (and the contract's own DELETE rule)"
    );
    assert!(delta("berglens_query_duration_seconds_count") >= 3.0);
    assert!(delta("berglens_rows_returned_total") >= 11.0);
    assert!(delta("berglens_files_read_total") >= 1.0);
    assert_eq!(
        delta(r#"berglens_checks_total{verdict="not_publishable"}"#),
        2.0,
        "orders, and events for a caller who cannot load it"
    );
    assert_eq!(
        value(
            &after,
            r#"berglens_table_publishable{table="sales.orders",contract="orders-contract"}"#
        ),
        0.0
    );
    // The caller who could not load sales.events did not flip its gauge.
    assert_eq!(
        value(
            &after,
            r#"berglens_table_publishable{table="sales.events",contract="events-contract"}"#
        ),
        1.0,
        "{after}"
    );
    assert!(after.contains(&format!(
        "berglens_build_info{{version=\"{}\"}} 1",
        env!("CARGO_PKG_VERSION")
    )));
    for secret in ["very-secret-value", "select", "email", "hid"] {
        assert!(!after.contains(secret), "telemetry shows {secret}");
    }
}
