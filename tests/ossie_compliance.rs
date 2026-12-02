//! Apache Ossie's relational query compliance cases (compliance/query, Apache-2.0), run against
//! the SCOTT schema in the test lake. Each case's query is expanded and executed through the
//! governed session and compared with the expected table.
//!
//! The bar: every case is either answered exactly as expected or refused with an error code —
//! never a wrong number. The pass count is pinned so coverage can only grow.

mod support;

use arrow::util::pretty::pretty_format_batches;
use berglens::semantic::{Models, relational};
use berglens::session::{CATALOG_NAME, Lens};
use berglens::trace::Correlation;
use support::Lake;

const CASES: &str = concat!(env!("CARGO_MANIFEST_DIR"), "/tests/support/ossie");

/// (file, query, expected rows) for every `executeExpand` in the case files.
fn cases() -> Vec<(String, String, Vec<Vec<String>>)> {
    let mut out = Vec::new();
    let mut files: Vec<_> = std::fs::read_dir(CASES)
        .unwrap()
        .flatten()
        .map(|e| e.path())
        .filter(|p| p.extension().is_some_and(|x| x == "ost"))
        .collect();
    files.sort();
    for f in files {
        let text = std::fs::read_to_string(&f).unwrap();
        let name = f.file_name().unwrap().to_string_lossy().into_owned();
        let mut rest = text.as_str();
        while let Some(at) = rest.find("executeExpand(") {
            rest = &rest[at + "executeExpand(".len()..];
            let end = rest.find(");\n").unwrap();
            let query = rest[..end].trim().to_string();
            rest = &rest[end..];
            let table_at = rest.find("|_} : string").unwrap();
            let table: Vec<&str> = rest[table_at..]
                .lines()
                .skip(1)
                .take_while(|l| l.starts_with('+') || l.starts_with('|'))
                .filter(|l| l.starts_with('|'))
                .collect();
            let rows = table
                .iter()
                .skip(1)
                .map(|l| {
                    l.trim_matches('|')
                        .split('|')
                        .map(|c| c.trim().to_string())
                        .collect()
                })
                .collect();
            out.push((name.clone(), query, rows));
        }
    }
    out
}

fn same(expected: &str, actual: &str) -> bool {
    match (expected.parse::<f64>(), actual.parse::<f64>()) {
        (Ok(a), Ok(b)) => (a - b).abs() < 0.006,
        _ => expected == actual,
    }
}

#[tokio::test]
async fn relational_compliance_cases() {
    let lake = Lake::new().await;
    let mut cfg = lake.config(None);
    cfg.metrics.models = vec![format!("{CASES}/scott_model.ossie.yaml").into()];
    let models = Models::load(&cfg.metrics.models).unwrap();
    let lens = Lens::new(&cfg).unwrap();
    let (mut passed, mut refused, mut wrong) = (Vec::new(), Vec::new(), Vec::new());
    for (file, query, expected) in cases() {
        let corr = Correlation::new(None, None);
        let cred = lens.identity().for_cli(&corr).await.unwrap();
        let expanded = match relational::expand(&models, &query, CATALOG_NAME) {
            Ok(x) => x,
            Err(e) => {
                refused.push(format!("{file}: {e}"));
                continue;
            }
        };
        let sql = expanded.as_ref().map_or(query.as_str(), |x| &x.sql);
        match lens.query(cred, corr, sql).await {
            Err(e) => refused.push(format!("{file}: engine: {e}")),
            Ok(out) => {
                let actual: Vec<Vec<String>> = pretty_format_batches(&out.batches)
                    .unwrap()
                    .to_string()
                    .lines()
                    .filter(|l| l.starts_with('|'))
                    .skip(1)
                    .map(|l| {
                        l.trim_matches('|')
                            .split('|')
                            .map(|c| c.trim().to_string())
                            .collect()
                    })
                    .collect();
                let ordered = query.to_uppercase().contains("ORDER BY");
                let (mut a, mut e) = (actual.clone(), expected.clone());
                if !ordered {
                    a.sort();
                    e.sort();
                }
                let ok = a.len() == e.len()
                    && a.iter().zip(&e).all(|(x, y)| {
                        x.len() == y.len() && x.iter().zip(y).all(|(p, q)| same(q, p))
                    });
                if ok {
                    passed.push(file);
                } else {
                    wrong.push(format!("{file}\n{query}\nexpected {e:?}\nactual   {a:?}"));
                }
            }
        }
    }
    eprintln!(
        "Ossie relational compliance: {} passed, {} refused, {} wrong",
        passed.len(),
        refused.len(),
        wrong.len()
    );
    for r in &refused {
        eprintln!("  refused {r}");
    }
    assert!(wrong.is_empty(), "wrong answers:\n{}", wrong.join("\n\n"));
    // Pinned: coverage may only grow. Refused today: measures through CTEs or subqueries,
    // AGG in a WHERE subquery, ROLLUP, derived tables.
    assert!(passed.len() >= 35, "{} passed", passed.len());
}
