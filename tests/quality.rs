//! ODCS checks against the lake, the verdict, OpenLineage output and the scheduler.

mod support;

use std::collections::HashMap;
use std::sync::Arc;
use std::time::Duration;

use arrow::array::{
    ArrayRef, BooleanArray, Date32Array, Decimal128Array, Float32Array, Float64Array, Int64Array,
    RecordBatch, StringArray,
};
use arrow::datatypes::{Field, Schema as ArrowSchema};

use berglens::config::{Config, IdentityMode};
use berglens::quality::{Contracts, Coverage, Source, Status, TableReport};
use berglens::secret::Secret;
use berglens::server::{AppState, router};
use berglens::session::Lens;
use berglens::trace::Correlation;
use iceberg::spec::{NestedField, PrimitiveType, Schema, Struct, Type};
use parquet::file::properties::WriterProperties;
use serde_json::{Value, json};
use support::{Lake, Policy, fid};

const CONTRACT: &str = concat!(
    env!("CARGO_MANIFEST_DIR"),
    "/tests/support/orders.odcs.yaml"
);

fn cfg(lake: &Lake) -> Config {
    let mut c = lake.config(None);
    c.quality.contracts = vec![CONTRACT.into()];
    c
}

async fn check(c: &Config) -> TableReport {
    let lens = Lens::new(c).unwrap();
    let corr = Correlation::new(None, None);
    let cred = lens.identity().for_cli(&corr).await.unwrap();
    let contracts = Contracts::load(&c.quality.contracts).unwrap();
    lens.check(&contracts, None, None, None, cred, corr)
        .await
        .unwrap()
        .remove(0)
}

#[tokio::test]
async fn contract_matrix() {
    let lake = Lake::new().await;
    let r = check(&cfg(&lake)).await;
    let by: HashMap<&str, &berglens::quality::RuleResult> =
        r.results.iter().map(|x| (x.rule.as_str(), x)).collect();
    let st = |id: &str| {
        by.get(id)
            .unwrap_or_else(|| panic!("no {id}: {:?}", by.keys()))
            .status
    };
    assert_eq!(r.table, "sales.orders");
    assert_eq!(st("orders.id.required"), Status::Passed);
    assert_eq!(st("orders.id.unique"), Status::Passed);
    assert_eq!(st("orders.rows"), Status::Passed);
    assert_eq!(
        by["orders.rows"].source,
        Source::Metadata,
        "rowCount from the snapshot summary"
    );
    assert_eq!(by["orders.rows"].actual, Some(10.0));
    assert_eq!(st("orders.region.valid"), Status::Passed);
    assert_eq!(st("orders.region.eu_only"), Status::Failed);
    assert!(!by["orders.region.eu_only"].blocking);
    assert_eq!(by["orders.region.eu_only"].actual, Some(50.0));
    assert_eq!(st("orders.email.pattern"), Status::Passed);
    assert_eq!(st("orders.region.duplicates"), Status::Failed);
    assert_eq!(by["orders.region.duplicates"].actual, Some(8.0));
    assert_eq!(st("orders.amount.max"), Status::Passed);
    for bad in [
        "orders.amount.string",
        "orders.amount.delete",
        "orders.amount.file",
    ] {
        assert_eq!(st(bad), Status::Error, "{bad}: {:?}", by[bad].message);
    }
    assert_eq!(st("orders.text"), Status::Skipped);
    assert!(!r.publishable);
}

#[tokio::test]
async fn restricted_caller_counts_by_scan() {
    let lake = Lake::new().await;
    lake.policy("", Policy { restrictions: Some(json!({"required-row-filter": {"type": "eq", "left": {"type": "reference", "id": 2}, "right": "EU"}})), only_table: Some("orders".into()), ..Default::default() });
    let r = check(&cfg(&lake)).await;
    let rows = r.results.iter().find(|x| x.rule == "orders.rows").unwrap();
    assert_eq!((rows.source, rows.actual), (Source::Scan, Some(5.0)));
    assert_eq!(r.coverage, Coverage::Restricted);
}

#[tokio::test]
async fn verdict_and_lineage_events() {
    let lake = Lake::new().await;
    let dir = tempfile::tempdir().unwrap();
    let jsonl = dir.path().join("lineage.jsonl");
    let mut c = cfg(&lake);
    c.lineage.jsonl = Some(jsonl.clone());
    let app = router(AppState::new(&c).unwrap());
    let l = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let base = format!("http://{}", l.local_addr().unwrap());
    tokio::spawn(async move { axum::serve(l, app).await.unwrap() });
    let v: Value = reqwest::get(format!("{base}/v1/quality/verdict?table=sales.orders"))
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    assert_eq!(v["publishable"], false, "{v}");
    assert!(
        v["failed"]
            .as_array()
            .unwrap()
            .iter()
            .any(|f| f["rule"] == "orders.region.duplicates")
    );
    assert!(
        !v["failed"]
            .as_array()
            .unwrap()
            .iter()
            .any(|f| f["rule"] == "orders.region.eu_only"),
        "warnings do not block"
    );
    let line = std::fs::read_to_string(&jsonl).unwrap();
    let ev: Value = serde_json::from_str(line.lines().next().unwrap()).unwrap();
    for k in [
        "eventType",
        "eventTime",
        "producer",
        "schemaURL",
        "run",
        "job",
        "inputs",
    ] {
        assert!(ev.get(k).is_some(), "missing {k}: {ev}");
    }
    assert_eq!(ev["eventType"], "FAIL", "rules errored");
    let input = &ev["inputs"][0];
    assert_eq!(input["name"], "sales.orders");
    assert!(input["facets"]["version"]["datasetVersion"].is_string());
    let a = input["inputFacets"]["dataQualityAssertions"]["assertions"]
        .as_array()
        .unwrap();
    assert!(
        a.iter()
            .any(|x| x["assertion"] == "orders.region.duplicates"
                && x["success"] == false
                && x["actual"] == "8")
    );
    assert!(!line.contains("user1@example.org"), "no sample values");
}

#[tokio::test]
async fn remote_plain_http_lineage_url_is_refused() {
    let lake = Lake::new().await;
    let mut c = cfg(&lake);
    c.lineage.url = Some("http://marquez.example/api/v1/lineage".into());
    assert!(berglens::lineage::Sinks::new(&c.lineage).is_err());
}

#[tokio::test]
async fn scheduler_checks_only_when_the_snapshot_changes() {
    let lake = Lake::new().await;
    lake.policy("svc", Policy::default());
    let dir = tempfile::tempdir().unwrap();
    let jsonl = dir.path().join("l.jsonl");
    let mut c = cfg(&lake);
    c.identity.mode = Some(IdentityMode::Service);
    c.identity.token = Some(Secret::new("svc"));
    c.lineage.jsonl = Some(jsonl.clone());
    let state = AppState::new(&c).unwrap();
    tokio::spawn(berglens::server::schedule_checks(
        state,
        Duration::from_millis(300),
    ));
    tokio::time::sleep(Duration::from_millis(1200)).await;
    let n = std::fs::read_to_string(&jsonl).unwrap().lines().count();
    assert_eq!(
        n, 1,
        "one run for the one table; later ticks see the same snapshot"
    );
}

/// Checking everything (the Health page) runs live for each caller: no caller sees another's
/// aggregates.
#[tokio::test]
async fn check_all_is_computed_per_caller() {
    let lake = Lake::new().await;
    lake.policy(
        "eu",
        Policy {
            restrictions: Some(json!({"required-row-filter": {"type": "eq", "left": {"type": "reference", "id": 2}, "right": "EU"}})),
            only_table: Some("sales.orders".into()),
            ..Default::default()
        },
    );
    let mut c = cfg(&lake);
    c.quality.contracts.push(
        concat!(
            env!("CARGO_MANIFEST_DIR"),
            "/tests/support/events.odcs.yaml"
        )
        .into(),
    );
    let app = router(AppState::new(&c).unwrap());
    let l = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let base = format!("http://{}", l.local_addr().unwrap());
    tokio::spawn(async move { axum::serve(l, app).await.unwrap() });
    let all = |token: Option<&'static str>| {
        let base = base.clone();
        async move {
            let mut r = reqwest::Client::new()
                .post(format!("{base}/v1/quality/check"))
                .json(&json!({}));
            if let Some(t) = token {
                r = r.bearer_auth(t);
            }
            r.send().await.unwrap().json::<Value>().await.unwrap()
        }
    };
    let rows = |v: &Value| -> (bool, Value) {
        let orders = v["reports"]
            .as_array()
            .unwrap()
            .iter()
            .find(|r| r["table"] == "sales.orders")
            .unwrap();
        let n = orders["results"]
            .as_array()
            .unwrap()
            .iter()
            .find(|x| x["rule"] == "orders.rows")
            .unwrap()["actual"]
            .clone();
        (orders["coverage"] == "restricted", n)
    };
    let everyone = all(None).await;
    assert_eq!(
        everyone["reports"].as_array().unwrap().len(),
        2,
        "{everyone}"
    );
    assert_eq!(rows(&everyone), (false, json!(10.0)));
    assert_eq!(rows(&all(Some("eu")).await), (true, json!(5.0)));
    assert_eq!(
        rows(&all(None).await),
        (false, json!(10.0)),
        "nothing carried over"
    );
}

/// A config whose only contract is `yaml`.
fn with_contract(lake: &Lake, dir: &tempfile::TempDir, yaml: &str) -> Config {
    let path = dir.path().join("c.odcs.yaml");
    std::fs::write(&path, yaml).unwrap();
    let mut c = lake.config(None);
    c.quality.contracts = vec![path];
    c
}

fn statuses(r: &TableReport) -> HashMap<&str, Status> {
    r.results
        .iter()
        .map(|x| (x.rule.as_str(), x.status))
        .collect()
}

/// A comparison berglens cannot read is an error, never a different comparison.
#[tokio::test]
async fn comparisons_are_read_or_refused() {
    let lake = Lake::new().await;
    let dir = tempfile::tempdir().unwrap();
    let c = with_contract(
        &lake,
        &dir,
        r#"
apiVersion: v3.2.0
kind: DataContract
id: comparisons
version: 1.0.0
servers:
  - {server: lake, type: iceberg, namespace: sales}
schema:
  - name: orders
    quality:
      - {id: text.number, metric: rowCount, mustBe: "10"}
      - {id: text.other, metric: rowCount, mustBe: "11"}
      - {id: words, metric: rowCount, mustBe: ten}
      - {id: words.not, metric: rowCount, mustNotBe: ten}
      - {id: misspelt, metric: rowCount, mustBeAtMost: 5}
      - {id: misspelt.library, type: library, metric: rowCount, mustBeLess: 5}
      - {id: sql.bare, type: sql, query: "SELECT COUNT(*) FROM {object}"}
      - {id: all.of.them, metric: rowCount, mustBe: 10, mustBeLessThan: 5}
      - {id: between.and, metric: rowCount, mustBeBetween: [5, 20], mustNotBe: 10}
      - {id: default, metric: rowCount}
"#,
    );
    let r = check(&c).await;
    let s = statuses(&r);
    let mut wrong = Vec::new();
    for (rule, want) in [
        ("text.number", Status::Passed),
        ("text.other", Status::Failed),
        ("words", Status::Error),
        ("words.not", Status::Error),
        ("misspelt", Status::Error),
        ("misspelt.library", Status::Error),
        ("sql.bare", Status::Error),
        ("all.of.them", Status::Failed),
        ("between.and", Status::Failed),
        ("default", Status::Passed),
    ] {
        if s[rule] != want {
            wrong.push((rule, s[rule]));
        }
    }
    assert!(wrong.is_empty(), "{wrong:?}");
    let of = |id: &str| r.results.iter().find(|x| x.rule == id).unwrap();
    assert_eq!(of("text.number").expected, "= 10");
    assert_eq!(of("all.of.them").expected, "= 10 and < 5");
    assert!(
        of("misspelt")
            .message
            .as_ref()
            .unwrap()
            .contains("mustBeAtMost")
    );
}

/// A list that allows nothing never means that everything is allowed.
#[tokio::test]
async fn lists_of_values_are_read_or_refused() {
    let lake = Lake::new().await;
    let dir = tempfile::tempdir().unwrap();
    let c = with_contract(
        &lake,
        &dir,
        r#"
apiVersion: v3.2.0
kind: DataContract
id: lists
version: 1.0.0
servers:
  - {server: lake, type: iceberg, namespace: sales}
schema:
  - name: orders
    properties:
      - name: region
        quality:
          - {id: empty, metric: invalidValues, arguments: {validValues: []}}
          - {id: only.null, metric: invalidValues, arguments: {validValues: [null]}}
          - {id: nested, metric: invalidValues, arguments: {validValues: [EU, US, {a: 1}]}}
          - {id: missing.nested, metric: missingValues, arguments: {missingValues: [[n/a]]}}
          - {id: missing.null, metric: missingValues, arguments: {missingValues: [null, "n/a"]}}
      - name: id
        quality:
          - {id: ints, metric: invalidValues, arguments: {validValues: [1, 2, 3, 4, 5, 6, 7, 8, 9]}, mustBe: 1}
"#,
    );
    let r = check(&c).await;
    let s = statuses(&r);
    assert_eq!(s["empty"], Status::Error, "{:?}", r.results);
    let only = r.results.iter().find(|x| x.rule == "only.null").unwrap();
    assert_eq!((only.status, only.actual), (Status::Failed, Some(10.0)));
    assert_eq!(s["nested"], Status::Error);
    assert_eq!(s["missing.nested"], Status::Error);
    assert_eq!(s["missing.null"], Status::Passed);
    assert_eq!(s["ints"], Status::Passed, "{:?}", r.results);
}

/// `1`, `1.0` and `"1"` are one number, whatever the column's type; a value the column cannot hold is
/// a mistake in the contract.
#[tokio::test]
async fn listed_values_are_compared_in_the_columns_type() {
    let lake = Lake::new().await;
    let decimal = PrimitiveType::Decimal {
        precision: 30,
        scale: 2,
    };
    let big = 1234567890123456789012345678i128;
    let columns: Vec<(&str, PrimitiveType, ArrayRef)> = vec![
        (
            "l",
            PrimitiveType::Long,
            Arc::new(Int64Array::from(vec![9007199254740993, 2, -1])),
        ),
        (
            "d",
            PrimitiveType::Double,
            Arc::new(Float64Array::from(vec![1.0, 2.5, f64::NAN])),
        ),
        (
            "f",
            PrimitiveType::Float,
            Arc::new(Float32Array::from(vec![0.1, 2.0, -0.0])),
        ),
        (
            "m",
            decimal,
            Arc::new(
                Decimal128Array::from(vec![big, 150, 100])
                    .with_precision_and_scale(30, 2)
                    .unwrap(),
            ),
        ),
        (
            "b",
            PrimitiveType::Boolean,
            Arc::new(BooleanArray::from(vec![true, false, true])),
        ),
        (
            "s",
            PrimitiveType::String,
            Arc::new(StringArray::from(vec!["1", "1.0", "x"])),
        ),
        (
            "day",
            PrimitiveType::Date,
            Arc::new(Date32Array::from(vec![0, 1, 2])),
        ),
    ];
    let id = |i: usize| i as i32 + 1;
    let schema = Schema::builder()
        .with_fields(columns.iter().enumerate().map(|(i, (n, t, _))| {
            NestedField::optional(id(i), *n, Type::Primitive(t.clone())).into()
        }))
        .build()
        .unwrap();
    let fields: Vec<Field> = columns
        .iter()
        .enumerate()
        .map(|(i, (n, _, a))| fid(Field::new(*n, a.data_type().clone(), true), id(i)))
        .collect();
    let batch = RecordBatch::try_new(
        Arc::new(ArrowSchema::new(fields)),
        columns.iter().map(|(_, _, a)| a.clone()).collect(),
    )
    .unwrap();
    lake.add_table(
        "typed",
        schema,
        None,
        vec![(batch, Struct::empty())],
        WriterProperties::builder().build(),
    )
    .await;
    let mut rules = String::new();
    let mut want = Vec::new();
    for (i, (col, metric, list, bad)) in [
        (
            "l",
            "validValues",
            "[9007199254740993, 2.0, \"-1\"]",
            Some(0.0),
        ),
        ("l", "validValues", "[9007199254740992, 2, -1]", Some(1.0)),
        ("d", "validValues", "[1, 2.5]", Some(1.0)),
        ("d", "validValues", "[\"1\", \"2.50\", \"NaN\"]", Some(0.0)),
        ("f", "validValues", "[0.1, 2, 0]", Some(0.0)),
        (
            "m",
            "validValues",
            "[\"12345678901234567890123456.78\", 1.5, 1]",
            Some(0.0),
        ),
        ("m", "validValues", "[1.505, 1, 1e0]", Some(2.0)),
        ("b", "validValues", "[true]", Some(1.0)),
        ("s", "validValues", "[1, x]", Some(1.0)),
        (
            "day",
            "validValues",
            "[\"1970-01-01\", \"1970-01-02\"]",
            Some(1.0),
        ),
        ("l", "validValues", "[1, \"many\"]", None),
        ("l", "validValues", "[1.5]", None),
        ("b", "validValues", "[1]", None),
        ("l", "missingValues", "[\"n/a\", -1]", Some(1.0)),
        ("d", "missingValues", "[\"n/a\"]", Some(0.0)),
        ("s", "missingValues", "[x, \"\"]", Some(1.0)),
    ]
    .into_iter()
    .enumerate()
    {
        let kind = if metric == "validValues" {
            "invalidValues"
        } else {
            "missingValues"
        };
        rules.push_str(&format!(
            "      - name: {col}\n        quality:\n          - {{id: r{i}, metric: {kind}, arguments: {{{metric}: {list}}}}}\n"
        ));
        want.push((format!("r{i} {col} {list}"), bad));
    }
    let dir = tempfile::tempdir().unwrap();
    let c = with_contract(
        &lake,
        &dir,
        &format!(
            "apiVersion: v3.2.0\nkind: DataContract\nid: typed\nversion: 1.0.0\nservers:\n  - {{server: lake, type: iceberg, namespace: sales}}\nschema:\n  - name: typed\n    properties:\n{rules}"
        ),
    );
    let r = check(&c).await;
    let got: Vec<_> = r
        .results
        .iter()
        .zip(&want)
        .map(|(x, (what, _))| (what.clone(), x.actual))
        .collect();
    assert_eq!(got, want, "{:#?}", r.results);
    let many = r.results.iter().find(|x| x.rule == "r10").unwrap();
    assert_eq!(many.status, Status::Error);
    let says = many.message.as_deref().unwrap();
    assert!(says.contains("\"many\"") && says.contains("long"), "{says}");
}

/// A writer that does not record its delete files says nothing about them: rows are counted.
#[tokio::test]
async fn an_unknown_number_of_delete_files_is_not_zero() {
    let lake = Lake::new().await;
    lake.edit_metadata("sales", "orders", |md| {
        for s in md["snapshots"].as_array_mut().unwrap() {
            s["summary"]
                .as_object_mut()
                .unwrap()
                .remove("total-delete-files");
        }
    });
    let r = check(&cfg(&lake)).await;
    for id in ["orders.rows", "orders.id.required"] {
        let x = r.results.iter().find(|x| x.rule == id).unwrap();
        assert_eq!(
            (x.source, x.status),
            (Source::Scan, Status::Passed),
            "{x:?}"
        );
    }
}

/// Lineage describes tables: a restricted caller's run is no event, a rule that did not run is no
/// assertion, and a run on a branch says so.
#[tokio::test]
async fn lineage_describes_the_table() {
    let lake = Lake::new().await;
    lake.policy(
        "eu",
        Policy {
            restrictions: Some(json!({"required-row-filter": {"type": "eq", "left": {"type": "reference", "id": 2}, "right": "EU"}})),
            only_table: Some("sales.orders".into()),
            ..Default::default()
        },
    );
    lake.policy(
        "hid",
        Policy {
            hidden: vec!["sales.orders".into()],
            ..Default::default()
        },
    );
    let dir = tempfile::tempdir().unwrap();
    let jsonl = dir.path().join("l.jsonl");
    let mut c = cfg(&lake);
    c.quality.contracts.push(
        concat!(
            env!("CARGO_MANIFEST_DIR"),
            "/tests/support/events.odcs.yaml"
        )
        .into(),
    );
    c.lineage.jsonl = Some(jsonl.clone());
    let app = router(AppState::new(&c).unwrap());
    let l = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let base = format!("http://{}", l.local_addr().unwrap());
    tokio::spawn(async move { axum::serve(l, app).await.unwrap() });
    let post = |token: Option<&'static str>, body: Value| {
        let base = base.clone();
        async move {
            let mut r = reqwest::Client::new()
                .post(format!("{base}/v1/quality/check"))
                .json(&body);
            if let Some(t) = token {
                r = r.bearer_auth(t);
            }
            assert!(r.send().await.unwrap().status().is_success());
        }
    };
    let events = || -> Vec<Value> {
        std::fs::read_to_string(&jsonl)
            .unwrap_or_default()
            .lines()
            .map(|l| serde_json::from_str(l).unwrap())
            .collect()
    };
    for token in ["eu", "hid"] {
        post(Some(token), json!({"table": "sales.orders"})).await;
        assert!(events().is_empty(), "{token}: {:?}", events());
    }
    post(None, json!({"table": "sales.orders"})).await;
    let ev = events().remove(0);
    assert_eq!(ev["eventType"], "FAIL", "some rules could not run");
    let facets = &ev["inputs"][0]["facets"];
    let assertions = ev["inputs"][0]["inputFacets"]["dataQualityAssertions"]["assertions"]
        .as_array()
        .unwrap();
    let status = |rule: &str| {
        let a = assertions.iter().find(|a| a["assertion"] == rule).unwrap();
        (a["status"].as_str().unwrap(), a["success"] == true)
    };
    assert_eq!(status("orders.rows"), ("pass", true));
    assert_eq!(status("orders.region.duplicates"), ("fail", false));
    assert_eq!(
        status("orders.amount.string"),
        ("error", false),
        "could not run"
    );
    assert_eq!(status("orders.text"), ("skip", false), "nothing to run");
    assert!(facets["version"].get("ref").is_none());
    post(None, json!({"table": "sales.events", "ref": "audit"})).await;
    assert_eq!(
        events()[1]["inputs"][0]["facets"]["version"]["ref"],
        "audit"
    );
}
