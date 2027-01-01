//! `nullValues` (and `required`) from manifest statistics, when those are exact for the caller.
//!
//! `sales.events.note` has two NULLs in each data file: 4 of 6 rows on `main`, 6 of 9 on `audit`.

mod support;

use std::collections::HashMap;

use berglens::config::Config;
use berglens::quality::{Contracts, RuleResult, Source, Status, TableReport};
use berglens::session::Lens;
use berglens::trace::Correlation;
use serde_json::json;
use support::{Lake, Policy};

const CONTRACT: &str = r#"
apiVersion: v3.2.0
kind: DataContract
id: events-nulls
version: 1.0.0
servers:
  - {server: lake, type: iceberg, namespace: sales}
schema:
  - name: events
    properties:
      - {name: id, required: true}
      - name: note
        quality:
          - {id: note.nulls, metric: nullValues, mustBeLessOrEqualTo: 10}
          - {id: note.nulls.pct, metric: nullValues, unit: percent, mustBeLessOrEqualTo: 50}
"#;

fn config(lake: &Lake, dir: &tempfile::TempDir) -> Config {
    let path = dir.path().join("c.odcs.yaml");
    std::fs::write(&path, CONTRACT).unwrap();
    let mut c = lake.config(None);
    c.quality.contracts = vec![path];
    c
}

async fn check(c: &Config, token: Option<&str>, at: Option<&str>) -> TableReport {
    let lens = Lens::new(c).unwrap();
    let corr = Correlation::new(None, None);
    let cred = lens.identity().for_request(token, &corr).await.unwrap();
    let contracts = Contracts::load(&c.quality.contracts).unwrap();
    lens.check(&contracts, None, None, at, cred, corr)
        .await
        .unwrap()
        .remove(0)
}

fn by_rule(r: &TableReport) -> HashMap<&str, &RuleResult> {
    r.results.iter().map(|x| (x.rule.as_str(), x)).collect()
}

fn measured(r: &TableReport) -> Vec<(String, Option<f64>, Status)> {
    let mut v: Vec<_> = r
        .results
        .iter()
        .map(|x| {
            (
                x.rule.clone(),
                x.actual.map(|a| (a * 100.0).round() / 100.0),
                x.status,
            )
        })
        .collect();
    v.sort_by(|a, b| a.0.cmp(&b.0));
    v
}

#[tokio::test]
async fn null_counts_come_from_manifests_and_equal_a_scan() {
    let lake = Lake::new().await;
    // A row filter every row passes: the same rows, but the caller is restricted, so it scans.
    lake.policy(
        "all-rows",
        Policy {
            restrictions: Some(json!({"required-row-filter": {"type": "not-null", "term": {"type": "reference", "id": 1}}})),
            only_table: Some("events".into()),
            ..Default::default()
        },
    );
    let dir = tempfile::tempdir().unwrap();
    let c = config(&lake, &dir);
    for at in [None, Some("audit"), Some("v1")] {
        let meta = check(&c, None, at).await;
        assert!(
            meta.results.iter().all(|x| x.source == Source::Metadata),
            "{at:?}: every completeness rule from manifests: {:?}",
            meta.results
        );
        let scan = check(&c, Some("all-rows"), at).await;
        assert!(
            scan.results.iter().all(|x| x.source == Source::Scan),
            "{at:?}"
        );
        assert_eq!(measured(&meta), measured(&scan), "{at:?}");
    }
    let main = check(&c, None, None).await;
    let r = by_rule(&main);
    assert_eq!(
        (r["note.nulls"].actual, r["note.nulls"].status),
        (Some(4.0), Status::Passed)
    );
    let pct = r["note.nulls.pct"];
    assert_eq!(pct.status, Status::Failed);
    assert!((pct.actual.unwrap() - 66.67).abs() < 0.01, "{pct:?}");
    assert_eq!(r["events.id.required"].actual, Some(0.0));
}

/// A restricted caller counts their own rows: never the manifests' totals.
#[tokio::test]
async fn restricted_callers_scan_their_rows() {
    let lake = Lake::new().await;
    lake.policy(
        "analyst",
        Policy {
            restrictions: Some(json!({"required-row-filter": {"type": "eq", "left": {"type": "reference", "id": 2}, "right": "a"}})),
            only_table: Some("events".into()),
            ..Default::default()
        },
    );
    let dir = tempfile::tempdir().unwrap();
    let r = check(&config(&lake, &dir), Some("analyst"), None).await;
    let n = by_rule(&r)["note.nulls"];
    // kind = 'a' on main: ids 1 and 3, both with a NULL note.
    assert_eq!((n.actual, n.source), (Some(2.0), Source::Scan));
}

/// Delete files or server-side planning: the manifests are not the answer.
#[tokio::test]
async fn deletes_and_server_planning_fall_back_to_a_scan() {
    let lake = Lake::new().await;
    let dir = tempfile::tempdir().unwrap();
    let c = config(&lake, &dir);
    lake.set_summary("sales", "events", "total-delete-files", "1");
    let r = check(&c, None, None).await;
    assert!(
        r.results.iter().all(|x| x.source == Source::Scan),
        "{:?}",
        r.results
    );
    assert_eq!(by_rule(&r)["note.nulls"].actual, Some(4.0));

    let lake = Lake::new().await;
    lake.policy(
        "planned",
        Policy {
            server_planning: true,
            ..Default::default()
        },
    );
    let c = config(&lake, &dir);
    let r = check(&c, Some("planned"), None).await;
    assert!(
        r.results.iter().all(|x| x.source == Source::Scan),
        "{:?}",
        r.results
    );
}
