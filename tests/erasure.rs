//! Erasure check: where rows matching a predicate are still readable, and what keeps them.
//!
//! `sales.events`: main has ids 1–6, branch `audit` 1–9, tag `v1` 1–3.

mod support;

use berglens::session::Lens;
use berglens::trace::Correlation;
use serde_json::json;
use support::{Lake, Policy};

async fn erasure(lake: &Lake, token: Option<&str>, predicate: &str) -> berglens::erasure::Erasure {
    let lens = Lens::new(&lake.config(token)).unwrap();
    let corr = Correlation::new(None, None);
    let cred = lens.identity().for_request(token, &corr).await.unwrap();
    lens.erasure("sales.events", predicate, cred, corr)
        .await
        .unwrap()
}

#[tokio::test]
async fn where_a_subject_is_still_readable() {
    let lake = Lake::new().await;
    // id 8 exists only in the audit branch's snapshot.
    let e = erasure(&lake, None, "id = 8").await;
    assert_eq!(e.main_rows, Some(0));
    assert!(!e.erased, "{e:?}");
    assert_eq!(e.present_in.len(), 1);
    assert_eq!(e.present_in[0].held_by, "branch audit");
    assert_eq!(e.present_in[0].rows, 1);
    assert_eq!(
        e.present_in[0].expires_after, None,
        "a branch without an age limit holds it"
    );

    // id 2 is on main, in every snapshot since the first: held by main, the tag and expiry.
    let e = erasure(&lake, None, "id = 2").await;
    assert_eq!(e.main_rows, Some(1));
    let held: Vec<&str> = e.present_in.iter().map(|h| h.held_by.as_str()).collect();
    assert!(
        held.contains(&"main") && held.contains(&"tag v1") && held.contains(&"branch audit"),
        "{held:?}"
    );

    // id 99 never existed: erased, everything scanned.
    let e = erasure(&lake, None, "id = 99").await;
    assert!(
        e.erased && e.present_in.is_empty() && e.caveat.is_none(),
        "{e:?}"
    );
    assert_eq!(e.scanned, e.retained);
    assert_eq!(e.predicate, "id = 99");
}

/// Counts over a restricted view prove nothing about the table.
#[tokio::test]
async fn a_restricted_view_is_no_proof() {
    let lake = Lake::new().await;
    lake.policy(
        "analyst",
        Policy {
            restrictions: Some(json!({"required-row-filter": {"type": "eq", "left": {"type": "reference", "id": 2}, "right": "a"}})),
            only_table: Some("events".into()),
            ..Default::default()
        },
    );
    // id 2 has kind b: the analyst sees no match — yet it is not erased.
    let e = erasure(&lake, Some("analyst"), "id = 2").await;
    assert!(e.present_in.is_empty() && e.restricted, "{e:?}");
    assert!(!e.erased);
    assert!(e.caveat.as_deref().unwrap().contains("restricted"));
}

/// One condition on the table: no statements, subqueries, aggregates or windows.
#[tokio::test]
async fn the_predicate_is_one_condition() {
    let lake = Lake::new().await;
    let lens = Lens::new(&lake.config(None)).unwrap();
    for bad in [
        "id = 1; drop table x",
        "id in (select id from shop.orders)",
        "count(*) > 0",
    ] {
        let corr = Correlation::new(None, None);
        let cred = lens.identity().for_cli(&corr).await.unwrap();
        assert!(
            lens.erasure("sales.events", bad, cred, corr).await.is_err(),
            "{bad}"
        );
    }
    assert!(
        lake.recorded()
            .iter()
            .all(|r| !r.path.contains("/tables/events")),
        "refused before the table was even loaded"
    );
}

#[tokio::test]
async fn over_http_and_from_the_cli() {
    let lake = Lake::new().await;
    let c = lake.config(None);
    let app = berglens::server::router(berglens::server::AppState::new(&c).unwrap());
    let l = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let base = format!("http://{}", l.local_addr().unwrap());
    tokio::spawn(async move { axum::serve(l, app).await.unwrap() });
    let v: serde_json::Value = reqwest::Client::new()
        .post(format!("{base}/v1/erasure"))
        .json(&json!({"table": "sales.events", "where": "id = 8"}))
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    assert_eq!(v["erased"], false, "{v}");
    assert!(v["present_in"][0]["snapshot_id"].is_string());

    let catalog = c.catalog.url.clone().unwrap();
    let out = tokio::task::spawn_blocking(move || {
        assert_cmd::Command::cargo_bin("berglens")
            .unwrap()
            .env("BERGLENS_CATALOG", catalog)
            .args(["erasure", "--table", "sales.events", "--where", "id = 8"])
            .output()
            .unwrap()
    })
    .await
    .unwrap();
    let text = String::from_utf8(out.stdout).unwrap();
    assert_eq!(out.status.code(), Some(1), "not erased: exit 1\n{text}");
    assert!(
        text.contains("❌ not erased") && text.contains("held by branch audit until it is removed"),
        "{text}"
    );
}

/// A snapshot stays until the last branch whose history holds it lets it go — with that branch's
/// own retention, not only the table's.
#[tokio::test]
async fn branch_retention_decides_expiry() {
    let lake = Lake::new().await;
    lake.edit_metadata("sales", "events", |md| {
        md["refs"].as_object_mut().unwrap().remove("v1");
        md["refs"]["audit"]["max-snapshot-age-ms"] = json!(10 * 86_400_000i64);
        md["properties"] = json!({"history.expire.max-snapshot-age-ms": "1000"});
    });
    // id 1 is in every snapshot; the first is neither main's nor audit's head.
    let e = erasure(&lake, None, "id = 1").await;
    let first = e.present_in.last().unwrap();
    assert_eq!(first.held_by, "expiry", "{e:?}");
    let until: jiff::Timestamp = first.expires_after.as_deref().unwrap().parse().unwrap();
    assert!(
        until > jiff::Timestamp::now() + jiff::SignedDuration::from_hours(9 * 24),
        "audit keeps it ten days, not the table's one second: {until}"
    );
}

/// A delete file hides rows from queries; the data files still hold them.
#[tokio::test]
async fn delete_files_are_no_erasure() {
    let lake = Lake::new().await;
    lake.set_summary("sales", "events", "total-delete-files", "1");
    let e = erasure(&lake, None, "id = 99").await;
    assert!(e.present_in.is_empty() && !e.erased, "{e:?}");
    assert!(
        e.caveat.as_deref().unwrap().contains("delete files"),
        "{e:?}"
    );

    // Neither is a snapshot that does not say whether it has any.
    let lake = Lake::new().await;
    lake.edit_metadata("sales", "events", |md| {
        md["snapshots"][0]["summary"]
            .as_object_mut()
            .unwrap()
            .remove("total-delete-files");
    });
    let e = erasure(&lake, None, "id = 99").await;
    assert!(!e.erased && e.caveat.is_some(), "{e:?}");
}

/// The proof names its table, and never counts in one created meanwhile under the name.
#[tokio::test]
async fn the_proof_is_about_one_table() {
    let lake = Lake::new().await;
    let e = erasure(&lake, None, "id = 99").await;
    assert!(e.erased && e.table_uuid.is_some(), "{e:?}");

    lake.replace_after("events", 1, "11111111-2222-3333-4444-555555555555");
    let lens = Lens::new(&lake.config(None)).unwrap();
    let corr = Correlation::new(None, None);
    let cred = lens.identity().for_cli(&corr).await.unwrap();
    let e = lens
        .erasure("sales.events", "id = 99", cred, corr)
        .await
        .unwrap_err();
    assert!(e.to_string().contains("was replaced"), "{e}");
}
