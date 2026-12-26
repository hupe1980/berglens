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
      - {name: commissioned, expression: {sql: "COUNT(comm) / COUNT(*)"}}
      - {name: cents, expression: {sql: "SUM(CAST(empno AS DECIMAL(10, 2))) / 4"}}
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

/// A correlated subquery (Ossie a14) is evaluated per correlation key; a key with no inner rows
/// gets the value over no rows — 0 for a count — as the correlated subquery would.
#[tokio::test]
async fn correlated_subquery() {
    let lake = Lake::new().await;
    let rows = run(
        &lake,
        "SELECT x.deptno, AGG(x.n) AS n FROM zz.e x \
         WHERE (SELECT AGG(y.n) FROM zz.e y WHERE y.deptno = x.deptno AND y.job = 'ANALYST') = 0 \
         GROUP BY x.deptno ORDER BY 1",
    )
    .await
    .unwrap();
    assert_eq!(rows, ["10 3", "30 6"], "departments without analysts");
    // In the select list, per group.
    let rows = run(
        &lake,
        "SELECT x.deptno, AGG(x.n) AS n, \
         (SELECT AGG(y.n) FROM zz.e y WHERE y.deptno = x.deptno AND y.job = 'ANALYST') AS analysts \
         FROM zz.e x GROUP BY x.deptno ORDER BY 1",
    )
    .await
    .unwrap();
    assert_eq!(rows, ["10 3 0", "20 5 2", "30 6 0"]);
    // Only the subquery has measures: the enclosing query reads rows.
    let rows = run(
        &lake,
        "SELECT x.ename FROM zz.e x WHERE (SELECT AGG(y.n) FROM zz.e y WHERE y.deptno = x.deptno) > 5 ORDER BY 1",
    )
    .await
    .unwrap();
    assert_eq!(
        rows,
        ["ALLEN", "BLAKE", "JAMES", "MARTIN", "TURNER", "WARD"]
    );
    // A subquery may refer to the enclosing query's grouping columns only.
    assert_eq!(
        code(
            run(
                &lake,
                "SELECT x.deptno, AGG(x.n), (SELECT AGG(y.n) FROM zz.e y WHERE y.job = x.job) AS a FROM zz.e x GROUP BY x.deptno",
            )
            .await
        ),
        "E_NOT_GROUPED"
    );
    for sql in [
        "SELECT x.deptno, AGG(x.n) FROM zz.e x WHERE (SELECT AGG(y.n) FROM zz.e y WHERE y.deptno < x.deptno) > 0 GROUP BY x.deptno",
        "SELECT x.deptno, AGG(x.n) FROM zz.e x WHERE (SELECT AGG(y.n) FROM zz.e y WHERE y.deptno = x.deptno GROUP BY y.job) > 0 GROUP BY x.deptno",
        "SELECT x.deptno, AGG(x.n) FROM zz.e x WHERE (SELECT AGG(y.n) FROM zz.e y WHERE y.deptno = x.deptno OR y.job = x.job) > 0 GROUP BY x.deptno",
    ] {
        assert_eq!(code(run(&lake, sql).await), "E_UNSUPPORTED", "{sql}");
    }
}

/// Found in review: each answered wrongly, hung, or refused a supported shape.
#[tokio::test]
async fn subqueries_beside_measures() {
    let lake = Lake::new().await;
    let ok = |sql: &'static str| {
        let lake = &lake;
        async move {
            run(lake, sql)
                .await
                .unwrap_or_else(|e| panic!("{sql}\n{e:?}"))
        }
    };
    // A subquery that binds the enclosing alias itself means its own relation.
    assert_eq!(
        ok("SELECT x.deptno, AGG(x.n) AS n, (SELECT MAX(d.dname) FROM scott.dept d, scott.emp x WHERE d.deptno = x.deptno) AS m FROM zz.e x GROUP BY x.deptno ORDER BY 1").await,
        ["10 3 SALES", "20 5 SALES", "30 6 SALES"]
    );
    assert_eq!(
        ok("SELECT x.deptno, AGG(x.n) AS n FROM zz.e x GROUP BY x.deptno HAVING EXISTS (SELECT 1 FROM scott.dept d, scott.emp x WHERE d.deptno = x.deptno AND d.loc = 'CHICAGO') ORDER BY 1").await,
        ["10 3", "20 5", "30 6"]
    );
    assert_eq!(
        ok("SELECT x.deptno, (SELECT AGG(x.n) FROM zz.e x) AS total FROM zz.e x GROUP BY x.deptno HAVING AGG(x.n) > 3 ORDER BY 1").await,
        ["20 14", "30 14"]
    );
    // A user identifier never collides with the placeholders.
    assert_eq!(
        ok("SELECT x.deptno, AGG(x.n) AS n, (SELECT MAX(__sq0) FROM (SELECT 7 AS __sq0) t) AS m FROM zz.e x GROUP BY x.deptno ORDER BY 1").await,
        ["10 3 7", "20 5 7", "30 6 7"]
    );
    // AGG only in ORDER BY; a subquery in ORDER BY; IN with measures; a parenthesised key.
    assert_eq!(
        ok("SELECT x.deptno FROM zz.e x GROUP BY x.deptno ORDER BY AGG(x.n) DESC").await,
        ["30", "20", "10"]
    );
    assert_eq!(
        ok("SELECT x.deptno, AGG(x.n), (SELECT AGG(y.n) FROM zz.e y WHERE y.deptno = x.deptno AND y.job = 'CLERK') AS clerks FROM zz.e x GROUP BY x.deptno ORDER BY clerks DESC, 1").await,
        ["20 5 2", "10 3 1", "30 6 1"]
    );
    assert_eq!(
        code(run(&lake, "SELECT x.deptno, AGG(x.n) FROM zz.e x GROUP BY x.deptno ORDER BY (SELECT AGG(y.n) FROM zz.e y WHERE y.deptno = x.deptno) DESC").await),
        "E_UNSUPPORTED"
    );
    assert_eq!(
        ok("SELECT x.deptno, AGG(x.n) FROM zz.e x GROUP BY x.deptno HAVING x.deptno IN (SELECT y.deptno FROM zz.e y GROUP BY y.deptno HAVING AGG(y.n) > 4) ORDER BY 1").await,
        ["20 5", "30 6"]
    );
    assert_eq!(
        ok("SELECT x.deptno, (SELECT AGG(y.n) FROM zz.e y WHERE y.job = 'CLERK' AND (y.deptno = x.deptno)) AS clerks FROM zz.e x GROUP BY x.deptno HAVING AGG(x.n) > 0 ORDER BY 1").await,
        ["10 1", "20 2", "30 1"]
    );
    // An uncorrelated query nested in the subquery's WHERE is not a correlation.
    assert_eq!(
        ok("SELECT x.deptno, (SELECT AGG(y.n) FROM zz.e y WHERE y.deptno IN (SELECT d.deptno FROM scott.dept d WHERE d.loc = 'DALLAS')) AS dallas FROM zz.e x GROUP BY x.deptno HAVING AGG(x.n) > 3 ORDER BY 1").await,
        ["20 5", "30 5"]
    );
    // `=` coerces: several groups ('010', '10') equal one outer value — no single answer.
    assert_eq!(
        code(run(&lake, "SELECT d.dname, (SELECT AGG(y.n) FROM zz.e y WHERE CASE WHEN y.job = 'CLERK' THEN '0' || CAST(y.deptno AS VARCHAR) ELSE CAST(y.deptno AS VARCHAR) END = d.deptno) AS m FROM scott.dept d ORDER BY 1").await),
        "E_AMBIGUOUS_CORRELATION"
    );
    // Correlation outside the WHERE's equalities is refused.
    assert_eq!(
        code(run(&lake, "SELECT x.deptno, AGG(x.n), (SELECT AGG(y.n) FROM zz.e y JOIN scott.dept d ON d.deptno = x.deptno) AS a FROM zz.e x GROUP BY x.deptno").await),
        "E_UNSUPPORTED"
    );
}

/// A CTE clause the expansion does not carry changes the rows a measure sees: refused, not dropped.
#[tokio::test]
async fn cte_clauses_are_never_dropped() {
    let lake = Lake::new().await;
    let mut answered = Vec::new();
    for cte in [
        "v AS (SELECT * FROM zz.e LIMIT 3)",
        "v AS (SELECT * FROM zz.e ORDER BY empno LIMIT 3)",
        "v AS (SELECT * FROM zz.e LIMIT 100 OFFSET 3)",
        "v AS (SELECT * FROM zz.e FETCH FIRST 3 ROWS ONLY)",
        "v AS (SELECT TOP 3 * FROM zz.e)",
        "v AS (SELECT * FROM zz.e QUALIFY ROW_NUMBER() OVER (ORDER BY empno) <= 3)",
        "v AS (SELECT * FROM zz.e TABLESAMPLE BERNOULLI (10))",
        "v AS (SELECT * EXCEPT (n) FROM zz.e)",
        "v AS (SELECT * REPLACE (1 AS deptno) FROM zz.e)",
        "v (deptno, n) AS (SELECT job, n FROM zz.e)",
        "v AS (SELECT * FROM zz.e AS t (a, b))",
    ] {
        let sql = format!("WITH {cte} SELECT AGG(n) AS n FROM v");
        let got = code(run(&lake, &sql).await);
        if got != "E_UNSUPPORTED" {
            answered.push(format!("{cte}: {got}"));
        }
    }
    assert!(answered.is_empty(), "{answered:#?}");
}

/// A name in a CTE's subquery belongs to the subquery's own tables. Qualified with the CTE's
/// dataset it would compare each row with itself.
#[tokio::test]
async fn a_subquery_in_a_cte_filter_keeps_its_names() {
    let lake = Lake::new().await;
    let mut answered = Vec::new();
    for filter in [
        "empno IN (SELECT empno FROM scott.pet)",
        "empno > (SELECT MIN(empno) FROM scott.pet)",
        // Nobody numbered 7369 has a pet: no row passes.
        "EXISTS (SELECT 1 FROM scott.pet WHERE empno = 7369)",
    ] {
        let sql =
            format!("WITH v AS (SELECT * FROM zz.e WHERE {filter}) SELECT AGG(n) AS n FROM v");
        let got = code(run(&lake, &sql).await);
        if got != "E_UNSUPPORTED" {
            answered.push(format!("{filter}: {got}"));
        }
    }
    assert!(answered.is_empty(), "{answered:#?}");
}

/// A projected name that already means something else in the dataset would be read as the original.
#[tokio::test]
async fn a_cte_name_cannot_hide_another() {
    let lake = Lake::new().await;
    let mut answered = Vec::new();
    for sql in [
        "WITH v AS (SELECT deptno AS job, n FROM zz.e) SELECT job, AGG(n) AS n FROM v GROUP BY job",
        "WITH v AS (SELECT job, small_suppressed AS n FROM zz.e) SELECT job, AGG(n) AS n FROM v GROUP BY job",
        "WITH v AS (SELECT deptno AS a, job AS a, n FROM zz.e) SELECT a, AGG(n) AS n FROM v GROUP BY a",
        "WITH v AS (SELECT * FROM zz.e WHERE deptno = 10), v AS (SELECT * FROM zz.e) SELECT AGG(n) AS n FROM v",
    ] {
        let got = code(run(&lake, sql).await);
        if got != "E_NAME_COLLISION" {
            answered.push(format!("{sql}: {got}"));
        }
    }
    assert!(answered.is_empty(), "{answered:#?}");
    // Renaming to a free name, or to itself, is fine.
    assert_eq!(
        run(
            &lake,
            "WITH v AS (SELECT deptno AS d, job AS job, n AS heads FROM zz.e WHERE deptno > 10) SELECT d, AGG(heads) AS n FROM v GROUP BY d ORDER BY d",
        )
        .await
        .unwrap(),
        ["20 5", "30 6"]
    );
}

/// `/` is true division in measures and between them; the SQL around them keeps the engine's.
#[tokio::test]
async fn measures_divide_truly() {
    let lake = Lake::new().await;
    let ok = |sql: &'static str| {
        let lake = &lake;
        async move {
            run(lake, sql)
                .await
                .unwrap_or_else(|e| panic!("{sql}\n{e:?}"))
        }
    };
    assert_eq!(ok("SELECT AGG(x.n) / 4 AS q FROM zz.e x").await, ["3.5"]);
    assert_eq!(
        ok("SELECT ROUND(AGG(x.commissioned), 4) AS q FROM zz.e x").await,
        ["0.2857"]
    );
    assert_eq!(
        ok("SELECT x.deptno, AGG(x.n) / 4 AS q FROM zz.e x GROUP BY x.deptno HAVING AGG(x.n) / 4 > 1 ORDER BY AGG(x.n) / 4 DESC").await,
        ["30 1.5", "20 1.25"]
    );
    assert_eq!(
        ok("SELECT x.deptno, (SELECT AGG(y.n) FROM zz.e y WHERE y.deptno = x.deptno) / 4 AS q FROM zz.e x GROUP BY x.deptno ORDER BY 1").await,
        ["10 0.75", "20 1.25", "30 1.5"]
    );
    // A chain, and an unnamed column keeps the name of what was written.
    assert_eq!(
        ok("SELECT AGG(x.n) / 4 / 2 AS q FROM zz.e x").await,
        ["1.75"]
    );
    // DECIMAL stays DECIMAL: 14 employee numbers add up to 108172.
    assert_eq!(
        ok("SELECT arrow_typeof(AGG(x.cents)) LIKE 'Decimal%' AS t, AGG(x.cents) = 27043 AS v FROM zz.e x").await,
        ["true true"]
    );
    // Not between measures: the engine's integer division, as in a statement without AGG().
    assert_eq!(
        ok("SELECT x.empno / 1000 AS k, AGG(x.n) AS n FROM zz.e x WHERE x.deptno / 20 = 1 GROUP BY x.empno / 1000 ORDER BY 1").await,
        ["7 11"]
    );
    assert_eq!(ok("SELECT 5 / 2 AS q").await, ["2"]);
}
