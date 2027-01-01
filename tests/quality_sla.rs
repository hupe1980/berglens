//! Freshness, update frequency and retention (ODCS `slaProperties`) and the row-count change
//! from the parent snapshot (`type: custom, engine: berglens`).
//!
//! `sales.events`: `main` has 6 rows (parent: 3), branch `audit` 9 (parent: `main`); every file
//! was committed when the test started, and `day` holds dates in January 2026.

mod support;

use std::collections::HashMap;
use std::time::Duration;

use berglens::config::{Config, IdentityMode};
use berglens::quality::{Contracts, Coverage, RuleResult, Source, Status, TableReport};
use berglens::secret::Secret;
use berglens::server::AppState;
use berglens::session::Lens;
use berglens::trace::Correlation;
use serde_json::json;
use support::{Col, Lake, Policy};

const CONTRACT: &str = r#"
apiVersion: v3.2.0
kind: DataContract
id: events-sla
version: 1.0.0
servers:
  - {server: lake, type: iceberg, namespace: sales}
schema:
  - name: events
    quality:
      - {id: volume, type: custom, engine: berglens, implementation: rowCountChange, unit: percent, mustBeBetween: [-10, 60]}
      - {id: volume.strict, type: custom, engine: berglens, implementation: rowCountChange, unit: percent, mustBeLessOrEqualTo: 20}
      - {id: volume.rows, type: custom, engine: berglens, implementation: rowCountChange, mustBeGreaterOrEqualTo: 0}
slaProperties:
  - {id: fresh.commit, property: latency, value: 1, unit: h}
  - {id: fresh.data, property: latency, value: 1, unit: d, element: events.day}
  - {id: fresh.data.loose, property: freshness, value: 100, unit: y, element: day}
  - {id: updated, property: frequency, value: 1, unit: d}
  - {id: kept, property: retention, value: 100, unit: years, element: events.day}
  - {id: kept.strict, property: re, value: 1, unit: d, element: events.day}
  - {property: availability, value: 99.9}
"#;

fn config(lake: &Lake, dir: &tempfile::TempDir, yaml: &str) -> Config {
    let path = dir.path().join("c.odcs.yaml");
    std::fs::write(&path, yaml).unwrap();
    let mut c = lake.config(None);
    c.quality.contracts = vec![path];
    c
}

async fn check(c: &Config, token: Option<&str>, at: Option<&str>) -> Vec<TableReport> {
    let lens = Lens::new(c).unwrap();
    let corr = Correlation::new(None, None);
    let cred = lens.identity().for_request(token, &corr).await.unwrap();
    let contracts = Contracts::load(&c.quality.contracts).unwrap();
    lens.check(&contracts, None, None, at, cred, corr)
        .await
        .unwrap()
}

fn by_rule(r: &TableReport) -> HashMap<&str, &RuleResult> {
    r.results.iter().map(|x| (x.rule.as_str(), x)).collect()
}

#[tokio::test]
async fn freshness_frequency_and_retention() {
    let lake = Lake::new().await;
    let dir = tempfile::tempdir().unwrap();
    let c = config(&lake, &dir, CONTRACT);
    let reports = check(&c, None, None).await;
    let r = by_rule(&reports[0]);
    assert!(
        !r.contains_key("events.availability"),
        "availability is not a data check"
    );

    let commit = r["fresh.commit"];
    assert_eq!(
        (commit.status, commit.source, commit.unit.as_deref()),
        (Status::Passed, Source::Metadata, Some("h"))
    );
    assert!(commit.actual.unwrap() < 0.1, "just committed: {commit:?}");
    assert_eq!(commit.expected, "≤ 1 h");
    assert_eq!(commit.dimension.as_deref(), Some("timeliness"));
    assert!(commit.blocking);

    // The newest `day` is in January 2026: older than a day, younger than a century.
    let data = r["fresh.data"];
    assert_eq!((data.status, data.source), (Status::Failed, Source::Scan));
    assert!(data.actual.unwrap() > 300.0, "{data:?}");
    assert_eq!(data.property.as_deref(), Some("day"));
    assert_eq!(r["fresh.data.loose"].status, Status::Passed);
    assert_eq!(r["updated"].status, Status::Passed);
    assert_eq!(r["kept"].status, Status::Passed);
    assert_eq!(r["kept.strict"].status, Status::Failed);
    assert_eq!(r["kept.strict"].dimension.as_deref(), Some("retention"));
    assert!(!reports[0].publishable);
}

#[tokio::test]
async fn a_table_that_stopped_committing_goes_stale() {
    let lake = Lake::new().await;
    let dir = tempfile::tempdir().unwrap();
    let c = config(
        &lake,
        &dir,
        &CONTRACT.replace("value: 1, unit: h}", "value: 1, unit: s}"),
    );
    tokio::time::sleep(Duration::from_millis(1200)).await;
    let reports = check(&c, None, None).await;
    let commit = by_rule(&reports[0])["fresh.commit"];
    assert_eq!(commit.status, Status::Failed, "{commit:?}");
    assert!(commit.actual.unwrap() >= 1.0);
}

#[tokio::test]
async fn volume_change_from_the_parent_snapshot() {
    let lake = Lake::new().await;
    let dir = tempfile::tempdir().unwrap();
    let c = config(&lake, &dir, CONTRACT);

    // main: 3 → 6 rows.
    let main = check(&c, None, None).await;
    let r = by_rule(&main[0]);
    assert_eq!(
        (r["volume"].actual, r["volume"].status, r["volume"].source),
        (Some(100.0), Status::Failed, Source::Metadata)
    );
    assert_eq!(r["volume"].unit.as_deref(), Some("percent"));
    assert_eq!(r["volume.rows"].actual, Some(3.0));

    // The staged write on `audit`: 6 → 9 rows, +50 %.
    let audit = check(&c, None, Some("audit")).await;
    let r = by_rule(&audit[0]);
    assert_eq!(
        (r["volume"].actual, r["volume"].status),
        (Some(50.0), Status::Passed)
    );
    assert_eq!(r["volume.strict"].status, Status::Failed);

    // `v1` is the first snapshot: nothing to compare with.
    let first = check(&c, None, Some("v1")).await;
    let v = by_rule(&first[0])["volume"];
    assert_eq!(v.status, Status::Skipped, "{v:?}");
    assert!(!v.blocking);
}

/// A restricted caller's change is counted over their own rows, never from metadata.
#[tokio::test]
async fn volume_change_counts_only_the_callers_rows() {
    let lake = Lake::new().await;
    lake.policy(
        "analyst",
        Policy {
            restrictions: Some(json!({
                "required-row-filter": {"type": "eq", "left": {"type": "reference", "id": 2}, "right": "a"},
            })),
            only_table: Some("events".into()),
            ..Default::default()
        },
    );
    let dir = tempfile::tempdir().unwrap();
    let c = config(&lake, &dir, CONTRACT);
    // kind = 'a': two rows on main and its parent, three on audit.
    let main = check(&c, Some("analyst"), None).await;
    let rows = by_rule(&main[0])["volume.rows"];
    assert_eq!((rows.actual, rows.source), (Some(0.0), Source::Scan));
    let audit = check(&c, Some("analyst"), Some("audit")).await;
    let rows = by_rule(&audit[0])["volume.rows"];
    assert_eq!((rows.actual, rows.source), (Some(1.0), Source::Scan));
    assert_eq!(audit[0].coverage, Coverage::Restricted);
}

/// Nothing that cannot be measured passes.
#[tokio::test]
async fn unmeasurable_rules_are_errors() {
    let lake = Lake::new().await;
    let dir = tempfile::tempdir().unwrap();
    let c = config(
        &lake,
        &dir,
        r#"
apiVersion: v3.2.0
kind: DataContract
id: broken
version: 1.0.0
servers:
  - {server: lake, type: iceberg, namespace: sales}
schema:
  - name: events
    quality:
      - {id: bad.change, type: custom, engine: berglens, implementation: rowCountChange}
      - {id: bad.impl, type: custom, engine: berglens, implementation: magic, mustBe: 0}
      - {id: other.custom, type: custom, engine: soda, implementation: "checks: []"}
  - name: t
    physicalName: a.b.t
slaProperties:
  - {id: bad.unit, property: latency, value: 1, unit: fortnight, element: events.day}
  - {id: bad.retention, property: retention, value: 1, unit: y, element: events}
  - {id: bad.object, property: latency, value: 1, unit: d, element: orders.day}
  - {id: bad.bare, property: latency, value: 1, unit: d, element: day}
  - {id: bad.value, property: frequency, value: soon, unit: d, element: events.day}
  - {id: bad.no.unit, property: latency, value: 1, element: events.day}
"#,
    );
    let reports = check(&c, None, None).await;
    let events = reports.iter().find(|r| r.table == "sales.events").unwrap();
    let r = by_rule(events);
    for id in [
        "bad.change",
        "bad.impl",
        "bad.unit",
        "bad.object",
        "bad.bare",
        "bad.value",
        "bad.no.unit",
    ] {
        assert_eq!(r[id].status, Status::Error, "{id}: {:?}", r[id]);
        assert!(r[id].message.is_some(), "{id}");
    }
    // `element: events` names the object but no column: the scan of a missing column fails.
    assert_eq!(r["bad.retention"].status, Status::Error);
    assert_eq!(
        r["other.custom"].status,
        Status::Skipped,
        "another engine's rule"
    );
    assert!(!events.publishable);
    assert!(
        r["bad.unit"]
            .message
            .as_ref()
            .unwrap()
            .contains("fortnight")
    );
    // An element of `events` does not apply to `t`.
    let t = reports.iter().find(|r| r.table == "a.b.t").unwrap();
    assert!(!t.results.iter().any(|x| x.rule == "bad.unit"));
}

/// A table with a freshness SLA is re-checked on every tick: staleness happens without commits.
#[tokio::test]
async fn scheduler_rechecks_freshness_every_interval() {
    let lake = Lake::new().await;
    lake.policy("svc", Policy::default());
    let dir = tempfile::tempdir().unwrap();
    let jsonl = dir.path().join("l.jsonl");
    let mut c = config(&lake, &dir, CONTRACT);
    c.identity.mode = Some(IdentityMode::Service);
    c.identity.token = Some(Secret::new("svc"));
    c.lineage.jsonl = Some(jsonl.clone());
    let state = AppState::new(&c).unwrap();
    tokio::spawn(berglens::server::schedule_checks(
        state,
        Duration::from_millis(300),
    ));
    tokio::time::sleep(Duration::from_millis(1100)).await;
    let n = std::fs::read_to_string(&jsonl).unwrap().lines().count();
    assert!(n >= 3, "one run per tick, not one per snapshot: {n}");
}

/// Freshness counts commits that added data, not compactions.
#[tokio::test]
async fn maintenance_commits_are_not_fresh_data() {
    let lake = Lake::new().await;
    lake.edit_metadata("sales", "events", |md| {
        let v1 = md["refs"]["v1"]["snapshot-id"].clone();
        for s in md["snapshots"].as_array_mut().unwrap() {
            if s["snapshot-id"] == v1 {
                s["summary"]["operation"] = json!("replace");
            }
        }
    });
    let dir = tempfile::tempdir().unwrap();
    let c = config(&lake, &dir, CONTRACT);
    let r = check(&c, None, Some("v1")).await;
    let commit = by_rule(&r[0])["fresh.commit"];
    assert_eq!(commit.status, Status::Error, "{commit:?}");
    assert!(commit.message.as_ref().unwrap().contains("added data"));
    // main's own commit is an append: fresh.
    assert_eq!(
        by_rule(&check(&c, None, None).await[0])["fresh.commit"].status,
        Status::Passed
    );
}

/// A masked column's age is not measured from masked values.
#[tokio::test]
async fn masked_columns_have_no_age() {
    let lake = Lake::new().await;
    lake.policy(
        "analyst",
        Policy {
            restrictions: Some(json!({"required-column-projections": [{"field-id": 3, "action": "replace-with-null"}]})),
            only_table: Some("events".into()),
            ..Default::default()
        },
    );
    let dir = tempfile::tempdir().unwrap();
    let c = config(&lake, &dir, CONTRACT);
    let r = check(&c, Some("analyst"), None).await;
    let r = by_rule(&r[0]);
    for id in ["fresh.data", "kept", "kept.strict"] {
        assert_eq!(r[id].status, Status::Error, "{id}: {:?}", r[id]);
        assert!(r[id].message.as_ref().unwrap().contains("masked"), "{id}");
    }
}

/// Nor are its values: the mask would be judged, not the data.
#[tokio::test]
async fn rules_do_not_judge_masked_values() {
    let lake = Lake::new().await;
    lake.policy(
        "analyst",
        Policy {
            restrictions: Some(json!({"required-column-projections": [{"field-id": 3, "action": "replace-with-null"}]})),
            only_table: Some("events".into()),
            ..Default::default()
        },
    );
    let dir = tempfile::tempdir().unwrap();
    let contract = r#"
apiVersion: v3.1.0
kind: DataContract
id: masks
version: 1.0.0
servers:
  - {server: lake, type: iceberg, namespace: sales}
schema:
  - name: events
    properties:
      - name: id
        quality:
          - {id: open, metric: nullValues, mustBe: 0}
      - name: when
        physicalName: day
        quality:
          - {id: nulls, metric: nullValues, mustBe: 0}
          - {id: sql, type: sql, query: "select count(*) from {object} where {property} is null", mustBe: 0}
    quality:
      - {id: rows, metric: rowCount, mustBeGreaterThan: 0}
      - {id: pair, metric: duplicateValues, arguments: {properties: [id, when]}, mustBe: 0}
"#;
    let c = config(&lake, &dir, contract);
    let all = check(&c, None, None).await;
    assert!(
        all[0].results.iter().all(|x| x.status == Status::Passed),
        "{:?}",
        all[0]
    );
    let r = check(&c, Some("analyst"), None).await;
    let r = by_rule(&r[0]);
    for id in ["open", "rows"] {
        assert_eq!(r[id].status, Status::Passed, "{id}: {:?}", r[id]);
    }
    for id in ["nulls", "sql", "pair"] {
        assert_eq!(r[id].status, Status::Error, "{id}: {:?}", r[id]);
        assert!(
            r[id].message.as_ref().unwrap().contains("day is masked"),
            "{id}"
        );
    }
}

/// A date typed wrong must not make a dead table look fresh for years.
#[tokio::test]
async fn data_from_the_future_is_not_fresh() {
    let lake = Lake::new().await;
    let today = (support::chrono_now() / 86_400) as i32;
    lake.add_rows(
        "sales",
        "typo",
        vec![("day", Col::Date(vec![today, today + 30]))],
    )
    .await;
    lake.add_rows("sales", "fine", vec![("day", Col::Date(vec![today]))])
        .await;
    let dir = tempfile::tempdir().unwrap();
    let c = config(
        &lake,
        &dir,
        r#"
apiVersion: v3.2.0
kind: DataContract
id: future
version: 1.0.0
servers:
  - {server: lake, type: iceberg, namespace: sales}
schema:
  - {name: typo}
  - {name: fine}
slaProperties:
  - {id: typo.fresh, property: latency, value: 2, unit: d, element: typo.day}
  - {id: fine.fresh, property: latency, value: 2, unit: d, element: fine.day}
"#,
    );
    let r = check(&c, None, None).await;
    let typo = by_rule(&r[0])["typo.fresh"];
    assert_eq!(typo.status, Status::Error, "{typo:?}");
    assert!(typo.message.as_ref().unwrap().contains("in the future"));
    assert_eq!(by_rule(&r[1])["fine.fresh"].status, Status::Passed);
}

/// A compaction rewrites files, not rows: the change is the one of the write before it.
#[tokio::test]
async fn volume_change_looks_past_maintenance() {
    let lake = Lake::new().await;
    let replace = |lake: &Lake, reference: &'static str| {
        lake.edit_metadata("sales", "events", |md| {
            let id = md["refs"][reference]["snapshot-id"].clone();
            for s in md["snapshots"].as_array_mut().unwrap() {
                if s["snapshot-id"] == id {
                    s["summary"]["operation"] = json!("replace");
                }
            }
        });
    };
    let dir = tempfile::tempdir().unwrap();
    let c = config(&lake, &dir, CONTRACT);
    // `audit` compacts what `main` wrote: 3 → 6 rows.
    replace(&lake, "audit");
    let r = check(&c, None, Some("audit")).await;
    assert_eq!(by_rule(&r[0])["volume"].actual, Some(100.0), "{:?}", r[0]);
    // Only maintenance since the first snapshot: nothing to compare with.
    replace(&lake, "main");
    let r = check(&c, None, None).await;
    assert_eq!(by_rule(&r[0])["volume"].status, Status::Skipped);
}
