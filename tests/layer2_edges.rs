//! Layer 2 edge cases from review: each once answered wrongly, now right or refused.

mod support;

use arrow::util::pretty::pretty_format_batches;
use berglens::error::Error;
use berglens::semantic::{Model, Models, relational};
use berglens::session::{CATALOG_NAME, Lens};
use berglens::trace::Correlation;
use support::Lake;

const MODEL: &str = r#"
version: 0.3.0.dev0
name: zz
datasets:
  - name: e
    source: scott.emp
    primary_key: [comm, empno]   # first key column is NULL for most rows
    fields:
      - {name: empno, expression: {sql: empno}}
      - {name: comm, expression: {sql: comm}}
      - {name: deptno, expression: {sql: deptno}}
      - {name: job, expression: {sql: job}}
      - {name: ename, expression: {sql: ename}}
    metrics:
      - {name: n, expression: {sql: COUNT(*)}}
      - {name: small_suppressed, expression: {sql: "CASE WHEN COUNT(*) BETWEEN 1 AND 3 THEN NULL ELSE COUNT(*) END"}}
  - name: nokey
    source: scott.emp
    fields:
      - {name: deptno, expression: {sql: deptno}}
    metrics:
      - {name: n, expression: {sql: COUNT(*)}}
"#;

async fn run(lake: &Lake, sql: &str) -> Result<Vec<String>, Error> {
    let models = Models::from_models(vec![Model::parse(MODEL, "zz").unwrap()]);
    let lens = Lens::new(&lake.config(None)).unwrap();
    let corr = Correlation::new(None, None);
    let cred = lens.identity().for_cli(&corr).await.unwrap();
    let x = relational::expand(&models, sql, CATALOG_NAME)?;
    let out = lens
        .query(cred, corr, x.as_ref().map_or(sql, |x| &x.sql))
        .await?;
    Ok(pretty_format_batches(&out.batches)
        .unwrap()
        .to_string()
        .lines()
        .filter(|l| l.starts_with('|'))
        .skip(1)
        .map(|l| {
            l.split('|')
                .map(str::trim)
                .filter(|s| !s.is_empty())
                .collect::<Vec<_>>()
                .join(" ")
        })
        .collect())
}

fn code(r: Result<Vec<String>, Error>) -> String {
    match r {
        Err(Error::Metric { code, .. }) => code.to_string(),
        other => format!("{other:?}"),
    }
}

#[tokio::test]
async fn answered_right() {
    let lake = Lake::new().await;
    // A NULL in the first key column is still a row.
    assert_eq!(
        run(&lake, "SELECT AGG(x.n) AS n FROM zz.e x")
            .await
            .unwrap(),
        ["14"]
    );
    // Two grouping columns, booleans included: one row per group.
    let rows = run(
        &lake,
        "SELECT x.deptno = 10 AS a, x.job = 'CLERK' AS b, AGG(x.n) AS n FROM zz.e x GROUP BY 1, 2 ORDER BY 1, 2",
    )
    .await
    .unwrap();
    assert_eq!(
        rows,
        [
            "false false 8",
            "false true 3",
            "true false 2",
            "true true 1"
        ]
    );
    let rows = run(
        &lake,
        "SELECT x.deptno, x.job, AGG(x.n) AS n FROM zz.e x GROUP BY x.deptno, x.job ORDER BY 1, 2",
    )
    .await
    .unwrap();
    assert_eq!(rows.len(), 9);
    // A measure that is NULL for a group keeps NULL; it is not an empty input.
    let rows = run(
        &lake,
        "SELECT x.deptno, AGG(x.small_suppressed) AS n FROM zz.e x GROUP BY x.deptno ORDER BY 1",
    )
    .await
    .unwrap();
    assert_eq!(rows, ["10", "20 5", "30 6"]);
}

#[tokio::test]
async fn refused_rather_than_wrong() {
    let lake = Lake::new().await;
    for (sql, want) in [
        ("SELECT AGG(x.n) FROM zz.nokey x", "E_NO_ROW_IDENTITY"),
        (
            "SELECT SUM(1) AS s FROM zz.e x HAVING AGG(x.n) > 0",
            "E_AGGREGATE_OUTSIDE_AGG",
        ),
        (
            "SELECT COUNT(*) FROM zz.e x GROUP BY x.deptno HAVING AGG(x.n) > 0",
            "E_AGGREGATE_OUTSIDE_AGG",
        ),
        (
            "SELECT ename, AGG(x.n) FROM zz.e x GROUP BY x.job || x.ename",
            "E_NOT_GROUPED",
        ),
        (
            "SELECT CASE WHEN x.job = 'clerk' THEN 'lower' ELSE 'other' END AS k, AGG(x.n) FROM zz.e x GROUP BY CASE WHEN x.job = 'CLERK' THEN 'lower' ELSE 'other' END",
            "E_NOT_GROUPED",
        ),
        (
            "SELECT x.deptno, AGG(x.n) FROM zz.e x GROUP BY x.deptno QUALIFY ROW_NUMBER() OVER (ORDER BY x.deptno) = 1",
            "E_UNSUPPORTED",
        ),
        (
            "SELECT x.deptno, AGG(x.n) FROM zz.e x GROUP BY x.deptno FETCH FIRST 1 ROWS ONLY",
            "E_UNSUPPORTED",
        ),
    ] {
        assert_eq!(code(run(&lake, sql).await), want, "{sql}");
    }
}
