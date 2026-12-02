//! Branches, tags and snapshot ids (`events@audit`), the write-audit-publish verdict, and
//! pruning for unrestricted tables.
//!
//! `sales.events`: three appends of three rows, one file each. `main` is at the second append
//! (ids 1–6), branch `audit` at the third (ids 1–9), tag `v1` at the first (ids 1–3).

mod support;

use arrow::array::Int64Array;
use arrow::util::pretty::pretty_format_batches;
use berglens::config::Config;
use berglens::error::Error;
use berglens::quality::{Contracts, Status};
use berglens::server::{AppState, router};
use berglens::session::{Lens, QueryOutput};
use berglens::trace::Correlation;
use serde_json::{Value, json};
use support::{Lake, Policy};

async fn run(lake: &Lake, token: Option<&str>, sql: &str) -> Result<QueryOutput, Error> {
    let lens = Lens::new(&lake.config(token)).unwrap();
    let corr = Correlation::new(None, None);
    let cred = lens.identity().for_cli(&corr).await.unwrap();
    lens.query(cred, corr, sql).await
}

fn count(out: &QueryOutput) -> i64 {
    out.batches[0]
        .column(0)
        .as_any()
        .downcast_ref::<Int64Array>()
        .unwrap()
        .value(0)
}

fn rows(out: &QueryOutput) -> String {
    pretty_format_batches(&out.batches).unwrap().to_string()
}

#[tokio::test]
async fn branches_tags_and_snapshot_ids() {
    let lake = Lake::new().await;
    let main = run(&lake, None, "select count(*) from sales.events")
        .await
        .unwrap();
    assert_eq!(count(&main), 6);
    assert_eq!(main.provenance.tables[0].reference, None);

    let audit = run(&lake, None, r#"select count(*) from sales."events@audit""#)
        .await
        .unwrap();
    assert_eq!(count(&audit), 9);
    let t = &audit.provenance.tables[0];
    assert_eq!(t.reference.as_deref(), Some("audit"));
    assert_ne!(t.snapshot_id, main.provenance.tables[0].snapshot_id);
    let json = serde_json::to_value(t).unwrap();
    assert_eq!(json["ref"], "audit", "provenance names the ref: {json}");

    let v1 = run(&lake, None, r#"select count(*) from sales."events@v1""#)
        .await
        .unwrap();
    assert_eq!(count(&v1), 3);

    let id = t.snapshot_id.unwrap();
    let by_id = run(
        &lake,
        None,
        &format!(r#"select count(*) from sales."events@{id}""#),
    )
    .await
    .unwrap();
    assert_eq!(count(&by_id), 9);
    assert_eq!(by_id.provenance.tables[0].snapshot_id, Some(id));

    let err = run(&lake, None, r#"select * from sales."events@nope""#)
        .await
        .unwrap_err()
        .to_string();
    assert!(
        err.contains("no branch, tag or snapshot 'nope'") && err.contains("audit, main, v1"),
        "{err}"
    );
}

/// A server-planned table: the snapshot goes to the catalog with the plan request.
#[tokio::test]
async fn server_planning_reads_the_ref() {
    let lake = Lake::new().await;
    lake.policy(
        "planned",
        Policy {
            server_planning: true,
            ..Default::default()
        },
    );
    for (sql, n) in [
        ("select count(*) from sales.events", 6),
        (r#"select count(*) from sales."events@audit""#, 9),
        (r#"select count(*) from sales."events@v1""#, 3),
    ] {
        let out = run(&lake, Some("planned"), sql).await.unwrap();
        assert_eq!(count(&out), n, "{sql}");
        assert_eq!(out.provenance.tables[0].planning, "server");
    }
}

/// The caller's restrictions apply to every snapshot, not only the current one.
#[tokio::test]
async fn restrictions_apply_to_every_ref() {
    let lake = Lake::new().await;
    lake.policy(
        "analyst",
        Policy {
            restrictions: Some(json!({
                "required-row-filter": {"type": "eq", "left": {"type": "reference", "id": 2}, "right": "a"},
                "required-column-projections": [{"field-id": 3, "action": "replace-with-null"}],
            })),
            only_table: Some("events".into()),
            ..Default::default()
        },
    );
    for (sql, n) in [
        ("select id, day from sales.events", 2),
        (r#"select id, day from sales."events@audit""#, 3),
        (r#"select id, day from sales."events@v1""#, 2),
    ] {
        let out = run(&lake, Some("analyst"), sql).await.unwrap();
        assert_eq!(out.provenance.rows, n, "{sql}");
        let r = &out.provenance.tables[0].restrictions;
        assert!(r.row_filter && !r.masks.is_empty(), "{sql}");
        assert!(
            !rows(&out).contains("2026"),
            "{sql}: day is masked\n{}",
            rows(&out)
        );
    }
    let audit = run(
        &lake,
        Some("analyst"),
        r#"select id from sales."events@audit" order by id"#,
    )
    .await
    .unwrap();
    assert!(rows(&audit).contains("| 8  |"), "{}", rows(&audit));
}

/// What pruning returns equals what a full read returns.
#[tokio::test]
async fn pruned_equals_unpruned() {
    let lake = Lake::new().await;
    // Each filter next to an equivalent the converter leaves alone (`id + 0`, `concat`).
    let pairs = [
        ("id > 4", "id + 0 > 4"),
        ("id <= 2", "id + 0 <= 2"),
        ("4 < id", "4 < id + 0"),
        ("id = 5", "id + 0 = 5"),
        ("id <> 5", "id + 0 <> 5"),
        ("id in (1, 6)", "id + 0 in (1, 6)"),
        ("id not in (1, 6)", "id + 0 not in (1, 6)"),
        ("kind = 'c'", "concat(kind, '') = 'c'"),
        ("kind like 'b%'", "concat(kind, '') like 'b%'"),
        ("kind is null", "concat(kind, '') is null"),
        (
            "day >= date '2026-01-11'",
            "day + interval '0 days' >= date '2026-01-11'",
        ),
        (
            "not (id > 4 or kind = 'a')",
            "not (id + 0 > 4 or concat(kind, '') = 'a')",
        ),
        (
            "id > 4 and kind = 'b'",
            "id + 0 > 4 and concat(kind, '') = 'b'",
        ),
    ];
    for (pushed, kept) in pairs {
        for table in ["sales.events", r#"sales."events@audit""#] {
            let a = run(
                &lake,
                None,
                &format!("select * from {table} where {pushed} order by id"),
            )
            .await
            .unwrap();
            let b = run(
                &lake,
                None,
                &format!("select * from {table} where {kept} order by id"),
            )
            .await
            .unwrap();
            assert_eq!(rows(&a), rows(&b), "{table} where {pushed}");
        }
    }
    // And pruning does skip files: ids 5–6 live only in the second file.
    let all = run(&lake, None, "select * from sales.events where id + 0 > 4")
        .await
        .unwrap();
    let pruned = run(&lake, None, "select * from sales.events where id > 4")
        .await
        .unwrap();
    assert_eq!(all.provenance.files(), 2);
    assert_eq!(pruned.provenance.files(), 1);
}

/// A restricted table never gets a user filter below the scan, so nothing is pruned.
#[tokio::test]
async fn restricted_tables_are_not_pruned() {
    let lake = Lake::new().await;
    lake.policy(
        "analyst",
        Policy {
            restrictions: Some(json!({
                "required-row-filter": {"type": "not-eq", "left": {"type": "reference", "id": 2}, "right": "zzz"},
            })),
            only_table: Some("events".into()),
            ..Default::default()
        },
    );
    let out = run(
        &lake,
        Some("analyst"),
        "select * from sales.events where id > 4",
    )
    .await
    .unwrap();
    assert_eq!(out.provenance.rows, 2);
    assert_eq!(out.provenance.files(), 2, "every file read: no pruning");
    let plan = run(
        &lake,
        Some("analyst"),
        "explain select * from sales.events where id > 4",
    )
    .await
    .unwrap();
    let text = rows(&plan);
    assert!(!text.contains("pruned"), "{text}");
    let open = run(
        &lake,
        None,
        "explain select * from sales.events where id > 4",
    )
    .await
    .unwrap();
    assert!(rows(&open).contains("pruned"), "{}", rows(&open));
}

fn wap_config(lake: &Lake) -> Config {
    let mut c = lake.config(None);
    c.quality.contracts = vec![
        concat!(
            env!("CARGO_MANIFEST_DIR"),
            "/tests/support/events.odcs.yaml"
        )
        .into(),
    ];
    c
}

/// The verdict is about the snapshot the ref names, and every rule reads that snapshot.
#[tokio::test]
async fn write_audit_publish_verdict() {
    let lake = Lake::new().await;
    let c = wap_config(&lake);
    let lens = Lens::new(&c).unwrap();
    let contracts = Contracts::load(&c.quality.contracts).unwrap();
    let check = |reference: Option<&'static str>| {
        let lens = &lens;
        let contracts = &contracts;
        async move {
            let corr = Correlation::new(None, None);
            let cred = lens.identity().for_cli(&corr).await.unwrap();
            lens.check(contracts, None, Some("sales.events"), reference, cred, corr)
                .await
                .unwrap()
                .remove(0)
        }
    };
    let main = check(None).await;
    assert!(main.publishable, "{main:?}");
    assert_eq!(main.reference, None);

    let audit = check(Some("audit")).await;
    assert!(!audit.publishable, "{audit:?}");
    assert_eq!(audit.reference.as_deref(), Some("audit"));
    assert_ne!(audit.snapshot_id, main.snapshot_id);
    let rows = audit
        .results
        .iter()
        .find(|r| r.rule == "events.rows")
        .unwrap();
    assert_eq!(
        (rows.source, rows.actual),
        ("metadata", Some(9.0)),
        "the ref's own summary"
    );
    let max = audit
        .results
        .iter()
        .find(|r| r.rule == "events.max_id")
        .unwrap();
    assert_eq!((max.status, max.actual), (Status::Failed, Some(9.0)));

    let missing = check(Some("nope")).await;
    assert!(!missing.publishable, "an unknown ref is never publishable");
    assert!(missing.results.iter().all(|r| r.status == Status::Error));

    // Over HTTP.
    let app = router(AppState::new(&c).unwrap());
    let l = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let base = format!("http://{}", l.local_addr().unwrap());
    tokio::spawn(async move { axum::serve(l, app).await.unwrap() });
    let verdict = |q: &'static str| {
        let base = base.clone();
        async move {
            reqwest::get(format!("{base}/v1/quality/verdict?table=sales.events{q}"))
                .await
                .unwrap()
                .json::<Value>()
                .await
                .unwrap()
        }
    };
    assert_eq!(verdict("").await["publishable"], true);
    let v = verdict("&ref=audit").await;
    assert_eq!(
        (v["publishable"].clone(), v["ref"].clone()),
        (json!(false), json!("audit")),
        "{v}"
    );
    assert_eq!(
        v["snapshot_id"],
        json!(audit.snapshot_id.unwrap().to_string())
    );
    let r: Value = reqwest::Client::new()
        .post(format!("{base}/v1/quality/check"))
        .json(&json!({"table": "sales.events", "ref": "v1"}))
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    assert_eq!(r["reports"][0]["ref"], "v1", "{r}");
    assert_eq!(r["reports"][0]["publishable"], true, "{r}");
}

/// `IS [NOT] NULL` on a nested column is evaluated above the scan, never sent to Iceberg.
#[tokio::test]
async fn nested_columns_are_not_pruned_on() {
    let lake = Lake::new().await;
    let out = run(
        &lake,
        None,
        "select count(*) from sales.orders where customer is not null and id > 0",
    )
    .await
    .unwrap();
    assert_eq!(count(&out), 10);
}

/// A column Iceberg's reader may fill in for files that do not store it (an identity partition
/// source, a v3 initial default) is never pruned on.
#[tokio::test]
async fn columns_filled_in_by_the_reader_are_not_pruned_on() {
    let lake = Lake::new().await;
    lake.edit_metadata("sales", "events", |md| {
        md["partition-specs"]
            .as_array_mut()
            .unwrap()
            .push(json!({"spec-id": 1, "fields": [{"source-id": 2, "field-id": 1000, "name": "kind", "transform": "identity"}]}));
    });
    let plan = run(
        &lake,
        None,
        "explain select * from sales.events where kind = 'b'",
    )
    .await
    .unwrap();
    assert!(!rows(&plan).contains("pruned"), "{}", rows(&plan));
    let out = run(&lake, None, "select * from sales.events where kind = 'b'")
        .await
        .unwrap();
    assert_eq!(out.provenance.rows, 3);
    let plan = run(
        &lake,
        None,
        "explain select * from sales.events where id > 4",
    )
    .await
    .unwrap();
    assert!(rows(&plan).contains("pruned"), "other columns still prune");
}

/// A ref named like a snapshot id cannot redirect a pinned check: every rule reads the snapshot
/// the report names.
#[tokio::test]
async fn a_ref_named_like_a_snapshot_id_cannot_redirect_a_check() {
    let lake = Lake::new().await;
    let mut main = 0;
    lake.edit_metadata("sales", "events", |md| {
        main = md["current-snapshot-id"].as_i64().unwrap();
        let v1 = md["refs"]["v1"]["snapshot-id"].clone();
        md["refs"][main.to_string()] = json!({"snapshot-id": v1, "type": "tag"});
    });
    let c = wap_config(&lake);
    let lens = Lens::new(&c).unwrap();
    let corr = Correlation::new(None, None);
    let cred = lens.identity().for_cli(&corr).await.unwrap();
    let contracts = Contracts::load(&c.quality.contracts).unwrap();
    let r = lens
        .check(&contracts, None, None, None, cred, corr)
        .await
        .unwrap()
        .remove(0);
    assert_eq!(r.snapshot_id, Some(main));
    let max = r
        .results
        .iter()
        .find(|x| x.rule == "events.max_id")
        .unwrap();
    assert_eq!(max.actual, Some(6.0), "main's rows, not the tag's");
    // Users may name the snapshot explicitly, too.
    let out = run(
        &lake,
        None,
        &format!(r#"select max(id) from sales."events@snapshot-id={main}""#),
    )
    .await
    .unwrap();
    assert_eq!(count(&out), 6);
}

/// On a ref, a SQL rule that names its table directly would read main: it is an error.
#[tokio::test]
async fn sql_rules_must_use_the_placeholder_on_a_ref() {
    let lake = Lake::new().await;
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("c.odcs.yaml");
    std::fs::write(
        &path,
        r#"
apiVersion: v3.2.0
kind: DataContract
id: direct
servers:
  - {server: lake, type: iceberg, namespace: sales}
schema:
  - name: events
    quality:
      - {id: direct, type: sql, query: "SELECT MAX(id) FROM sales.events", mustBeLessOrEqualTo: 6}
"#,
    )
    .unwrap();
    let mut c = lake.config(None);
    c.quality.contracts = vec![path];
    let lens = Lens::new(&c).unwrap();
    let contracts = Contracts::load(&c.quality.contracts).unwrap();
    for (at, status) in [(None, Status::Passed), (Some("audit"), Status::Error)] {
        let corr = Correlation::new(None, None);
        let cred = lens.identity().for_cli(&corr).await.unwrap();
        let r = lens
            .check(&contracts, None, None, at, cred, corr)
            .await
            .unwrap()
            .remove(0);
        assert_eq!(r.results[0].status, status, "{at:?}: {:?}", r.results[0]);
    }
}
