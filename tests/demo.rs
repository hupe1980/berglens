//! `just shots` starts this: the example lake behind a real berglens on a fixed port, with an analyst
//! whose view the catalog restricts, so screenshots show enforcement rather than a mock.

mod support;

use berglens::config::IdentityMode;
use berglens::server::{AppState, router};
use serde_json::json;
use support::{Lake, Policy};

#[tokio::test]
#[ignore = "runs until killed; used by `just shots`"]
async fn demo_server() {
    let lake = Lake::new().await;
    lake.policy("demo-analyst", Policy {
        restrictions: Some(json!({
            "required-row-filter": {"type": "eq", "left": {"type": "reference", "id": 2}, "right": "EU"},
            "required-column-projections": [{"field-id": 3, "action": "mask-alphanum"}, {"field-id": 4, "action": "show-last-4"}]
        })),
        only_table: Some("sales.orders".into()),
        ..Default::default()
    });
    let dir = tempfile::tempdir().unwrap();
    let mut c = lake.config(None);
    c.identity.mode = Some(IdentityMode::Direct);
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
    c.quality.products =
        vec![concat!(env!("CARGO_MANIFEST_DIR"), "/tests/support/sales.odps.yaml").into()];
    c.lineage.jsonl = Some(dir.path().join("lineage.jsonl"));
    let state = AppState::new(&c).unwrap();
    // One recorded run so the table page has lineage to show.
    let lens = state.lens.clone();
    let corr = berglens::trace::Correlation::new(None, None);
    let cred = lens
        .identity()
        .for_request(Some("demo-analyst"), &corr)
        .await
        .unwrap();
    let reports = lens
        .check(&state.defs.get().contracts, None, None, None, cred, corr)
        .await
        .unwrap();
    state.sinks.emit(&reports, "demo").await;
    let port = std::env::var("BERGLENS_DEMO_PORT").unwrap_or_else(|_| "7071".into());
    let l = tokio::net::TcpListener::bind(format!("127.0.0.1:{port}"))
        .await
        .unwrap();
    eprintln!("demo ready on http://127.0.0.1:{port}");
    axum::serve(l, router(state)).await.unwrap();
}
