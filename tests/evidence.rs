//! Positive evidence: a requirement is met only by a report that covers the whole table it names,
//! at its contract version and snapshot, with every required rule passed exactly once.

mod support;

use berglens::config::Config;
use berglens::evidence::{Gap, Requirement};
use berglens::quality::{Contracts, Coverage, Status, TableReport};
use berglens::session::Lens;
use berglens::trace::Correlation;
use serde_json::{Value, json};
use support::{Lake, Policy};

const CONTRACT: &str = r#"
kind: DataContract
id: orders-contract
version: 1.2.0
servers: [{type: iceberg, namespace: sales}]
schema:
  - name: orders
    quality:
      - {id: key, metric: duplicateValues, arguments: {properties: [id]}}
      - {id: settled, type: text, description: Verify settlement}
      - {id: few, metric: rowCount, mustBeLessThan: 2}
      - {id: direct, type: sql, query: "SELECT COUNT(*) FROM sales.orders", mustBeGreaterThan: 0}
      - {id: many, type: sql, query: "SELECT id FROM {object}", mustBeGreaterThan: 0}
      - {id: wide, type: sql, query: "SELECT COUNT(*), 1 FROM {object}", mustBeGreaterThan: 0}
      - {id: dollar, type: sql, query: "SELECT COUNT(*) FROM ${object}", mustBeGreaterThan: 0}
      - {id: joined, type: sql, query: "SELECT (SELECT COUNT(*) FROM sales.events) + COUNT(*) FROM {object}", mustBeGreaterThan: 0}
    properties:
      - {name: id, required: true}
slaProperties:
  - {property: latency, value: 1, unit: d}
  - {property: latency, value: 100, unit: y, element: day}
"#;

async fn check_as(lake: &Lake, token: &str, at: Option<&str>, yaml: &str) -> TableReport {
    let cfg = Config {
        ..lake.config(Some(token).filter(|t| !t.is_empty()))
    };
    check_with(&cfg, at, yaml).await
}

async fn check_with(cfg: &Config, at: Option<&str>, yaml: &str) -> TableReport {
    let lens = Lens::new(cfg).unwrap();
    let corr = Correlation::new(None, None);
    let cred = lens.identity().for_cli(&corr).await.unwrap();
    let contracts = Contracts::from_contracts(vec![serde_saphyr::from_str(yaml).unwrap()]);
    lens.check(&contracts, None, None, at, cred, corr)
        .await
        .unwrap()
        .remove(0)
}

fn needs(r: &TableReport, rules: &[&str]) -> Requirement {
    Requirement {
        table: "sales.orders".into(),
        table_uuid: None,
        contract: "orders-contract".into(),
        contract_version: "1.2.0".into(),
        snapshot_id: r.snapshot_id.unwrap_or(1),
        rules: rules.iter().map(|r| r.to_string()).collect(),
    }
}

fn status(r: &TableReport, rule: &str) -> Status {
    r.results.iter().find(|x| x.rule == rule).unwrap().status
}

#[tokio::test]
async fn a_full_report_proves_the_rules_that_passed_and_nothing_else() {
    let lake = Lake::new().await;
    let r = check_as(&lake, "", None, CONTRACT).await;
    assert_eq!(r.coverage, Coverage::Table);

    let good = needs(&r, &["key", "orders.id.required", "dollar"]);
    let e = good.verify(&r).unwrap();
    assert_eq!(e.rules.len(), 3);
    assert_eq!(
        (Some(&e.table_uuid), &e.run_id),
        (r.table_uuid.as_ref(), &r.run_id)
    );
    // A failed rule nobody asked for blocks the verdict, not the evidence.
    assert!(!r.publishable);

    let gaps = needs(
        &r,
        &["key", "settled", "few", "gone", "orders.latency", "direct"],
    )
    .verify(&r)
    .unwrap_err();
    let text: Vec<String> = gaps.iter().map(Gap::to_string).collect();
    assert_eq!(gaps.len(), 5, "{text:?}");
    for part in [
        "settled: skipped",
        "few: 10 (expected < 2)",
        "gone: not in the report",
        "orders.latency: several rules have this id",
        "direct: a sql rule must name its table as {object}",
    ] {
        assert!(text.iter().any(|t| t.starts_with(part)), "{part}: {text:?}");
    }
    assert_eq!(needs(&r, &[]).verify(&r).unwrap_err(), [Gap::NoRules]);
}

#[tokio::test]
async fn every_identity_must_match() {
    let lake = Lake::new().await;
    let r = check_as(&lake, "", None, CONTRACT).await;
    let good = needs(&r, &["key"]);
    type Change = fn(&mut Requirement);
    let changes: [(&str, Change); 5] = [
        ("table", |q| q.table = "sales.events".into()),
        ("table_uuid", |q| q.table_uuid = Some("another".into())),
        ("contract", |q| q.contract = "other".into()),
        ("contract_version", |q| q.contract_version = "1.2.1".into()),
        ("snapshot_id", |q| q.snapshot_id += 1),
    ];
    for (name, change) in changes {
        let mut q = good.clone();
        change(&mut q);
        let gaps = q.verify(&r).unwrap_err();
        assert!(
            matches!(&gaps[..], [Gap::Mismatch { field, .. }] if field == name),
            "{name}: {gaps:?}"
        );
    }
    let mut same = good.clone();
    same.table_uuid = r.table_uuid.clone();
    assert!(same.verify(&r).is_ok());

    // Another table under the old name.
    lake.edit_metadata("sales", "orders", |m| {
        m["table-uuid"] = json!("11111111-2222-3333-4444-555555555555");
    });
    let recreated = check_as(&lake, "", None, CONTRACT).await;
    assert!(same.verify(&recreated).is_err());

    // A v1 table without a UUID proves nothing about itself.
    lake.edit_metadata("sales", "orders", |m| {
        m["table-uuid"] = json!("00000000-0000-0000-0000-000000000000");
    });
    let nameless = check_as(&lake, "", None, CONTRACT).await;
    assert_eq!(nameless.table_uuid, None);
    assert_eq!(
        good.verify(&nameless).unwrap_err()[0].to_string(),
        "table_uuid: not in the report"
    );
}

#[tokio::test]
async fn an_unknown_snapshot_or_ref_proves_nothing() {
    let lake = Lake::new().await;
    let r = check_as(&lake, "", Some("snapshot-id=1"), CONTRACT).await;
    assert_eq!((r.coverage, r.snapshot_id), (Coverage::None, None));
    let gaps = needs(&r, &["key"]).verify(&r).unwrap_err();
    assert!(gaps.contains(&Gap::Coverage {
        found: Coverage::None
    }));
}

/// Coverage follows what the rules read, not only the contract's own table.
#[tokio::test]
async fn a_restricted_read_is_no_evidence() {
    let lake = Lake::new().await;
    let filter = json!({"required-row-filter": {"type": "eq", "left": {"type": "reference", "id": 1}, "right": 1}});
    for (token, table) in [("own", "orders"), ("second", "events")] {
        lake.policy(
            token,
            Policy {
                restrictions: Some(filter.clone()),
                only_table: Some(table.into()),
                ..Default::default()
            },
        );
        let r = check_as(&lake, token, None, CONTRACT).await;
        assert_eq!(status(&r, "joined"), Status::Passed, "{token}");
        assert_eq!(r.coverage, Coverage::Restricted, "{token}");
        assert_eq!(
            needs(&r, &["key"]).verify(&r).unwrap_err(),
            [Gap::Coverage {
                found: Coverage::Restricted
            }]
        );
    }
}

#[tokio::test]
async fn a_sql_rule_returns_one_value_even_when_the_row_limit_hides_the_rest() {
    let lake = Lake::new().await;
    let mut cfg = lake.config(None);
    cfg.budget.rows = 1;
    for c in [lake.config(None), cfg] {
        let r = check_with(&c, None, CONTRACT).await;
        for rule in ["many", "wide", "direct"] {
            assert_eq!(status(&r, rule), Status::Error, "{rule}");
        }
    }
}

#[tokio::test]
async fn reports_requirements_and_gaps_survive_json() {
    let lake = Lake::new().await;
    let r = check_as(&lake, "", None, CONTRACT).await;
    let wire = serde_json::to_string(&r).unwrap();
    let back: TableReport = serde_json::from_str(&wire).unwrap();
    let q = needs(&r, &["key"]);
    let q: Requirement = serde_json::from_value(json!(q)).unwrap();
    assert_eq!(q.verify(&back).unwrap(), q.verify(&r).unwrap());
    let gaps = needs(&r, &["settled", "gone"]).verify(&back).unwrap_err();
    assert_eq!(
        serde_json::from_value::<Vec<Gap>>(json!(gaps)).unwrap(),
        gaps
    );
    // A report that does not say what it covers is not read as a full one.
    let mut v: Value = serde_json::from_str(&wire).unwrap();
    v.as_object_mut().unwrap().remove("coverage");
    assert!(serde_json::from_value::<TableReport>(v).is_err());
}

#[test]
fn a_contract_version_is_defined_once() {
    let dir = tempfile::tempdir().unwrap();
    let one = dir.path().join("a.odcs.yaml");
    std::fs::write(&one, CONTRACT).unwrap();
    let two = dir.path().join("b.odcs.yaml");
    std::fs::write(&two, CONTRACT.replace("1.2.0", "1.3.0")).unwrap();
    assert_eq!(
        Contracts::load(&[dir.path().into()]).unwrap().all().len(),
        2
    );
    std::fs::write(&two, CONTRACT).unwrap();
    let e = Contracts::load(&[dir.path().into()])
        .unwrap_err()
        .to_string();
    assert!(e.contains("orders-contract 1.2.0 is defined twice"), "{e}");
    std::fs::write(&two, CONTRACT.replace("version: 1.2.0\n", "")).unwrap();
    assert!(Contracts::load(&[dir.path().into()]).is_err());
}

/// Rules load the table again, by name: one replaced after the check began is not what was checked.
#[tokio::test]
async fn a_rule_never_judges_another_table() {
    let lake = Lake::new().await;
    lake.replace_after("orders", 1, "11111111-2222-3333-4444-555555555555");
    let r = check_as(&lake, "", None, CONTRACT).await;
    assert_ne!(
        r.table_uuid.as_deref(),
        Some("11111111-2222-3333-4444-555555555555")
    );
    let key = r.results.iter().find(|x| x.rule == "key").unwrap();
    assert_eq!(key.status, Status::Error);
    assert!(key.retry, "the next check may pass");
    assert!(key.message.as_deref().unwrap().contains("was replaced"));
    assert!(!r.publishable);
    assert!(needs(&r, &["key"]).verify(&r).is_err());
}
