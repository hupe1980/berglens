//! Statements whose meaning the measure expansion once changed silently: now answered as written,
//! or refused by name.

mod support;

use arrow::util::pretty::pretty_format_batches;
use berglens::error::Error;
use berglens::semantic::{Model, Models, relational};
use berglens::session::{CATALOG_NAME, Lens};
use berglens::trace::Correlation;
use support::Lake;

const MODEL: &str = r#"
version: 0.3.0.dev0
name: hr
datasets:
  - name: emp
    source: scott.emp
    primary_key: [id]
    fields:
      - {name: id, expression: {sql: empno}}
      - {name: dept, expression: {sql: deptno}}
      - {name: job, expression: {sql: job}}
      - {name: Mixed Case, expression: {sql: deptno}}
      - {name: senior, expression: {sql: empno < 7700}}
      - {name: day, expression: {sql: "CAST('2026-01-01' AS DATE)"}}
    metrics:
      - {name: heads, expression: {sql: COUNT(*)}}
      - {name: top, expression: {sql: MAX(id)}}
      - {name: last_day, expression: {sql: MAX(day)}}
      - {name: any_senior, expression: {sql: BOOL_OR(senior)}}
"#;

fn models() -> Models {
    Models::from_models(vec![Model::parse(MODEL, "hr").unwrap()])
}

async fn run(lake: &Lake, sql: &str) -> Result<Vec<String>, Error> {
    let lens = Lens::new(&lake.config(None)).unwrap();
    let corr = Correlation::new(None, None);
    let cred = lens.identity().for_cli(&corr).await.unwrap();
    let x = relational::expand(&models(), sql, CATALOG_NAME)?;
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
                .collect::<Vec<_>>()
                .join(" ")
                .trim()
                .to_string()
        })
        .collect())
}

fn refused(sql: &str) -> String {
    match relational::expand(&models(), sql, CATALOG_NAME) {
        Err(Error::Metric { code, .. }) => code.to_string(),
        Ok(x) => format!("accepted {sql}: {:?}", x.map(|x| x.sql)),
        Err(e) => format!("{e:?}"),
    }
}

#[test]
fn nothing_around_a_measure_is_dropped() {
    for call in [
        "AGG(e.heads) FILTER (WHERE e.dept = 10)",
        "AGG(DISTINCT e.heads)",
        "AGG(e.heads) OVER ()",
        "AGG(e.heads) WITHIN GROUP (ORDER BY e.id)",
        "AGG(e.heads) IGNORE NULLS",
    ] {
        assert_eq!(
            refused(&format!("SELECT {call} AS n FROM hr.emp e")),
            "E_INVALID_QUERY",
            "{call}"
        );
    }
}

#[test]
fn clauses_the_expansion_cannot_carry_are_refused() {
    for sql in [
        "SELECT AGG(e.heads) AS n FROM hr.emp e |> LIMIT 1",
        "SELECT AGG(e.heads) AS n FROM hr.emp AS e (a, b)",
        "SELECT AGG(e.heads) AS n FROM hr.emp e TABLESAMPLE (10 PERCENT)",
        "SELECT AGG(e.heads) AS n FROM hr.emp e WHERE e.id IN (SELECT a FROM hr.emp AS x (a))",
        "WITH v AS (SELECT * FROM hr.emp) SELECT AGG(v.heads) AS n FROM v WHERE EXISTS \
         (WITH v AS (SELECT 1 AS id) SELECT id FROM v)",
    ] {
        assert_eq!(refused(sql), "E_UNSUPPORTED", "{sql}");
    }
}

/// CUBE doubles with every item; thirty of them once took the process down.
#[test]
fn grouping_sets_are_bounded() {
    let items = vec!["e.dept"; 30].join(", ");
    for sql in [
        format!("SELECT AGG(e.heads) AS n FROM hr.emp e GROUP BY CUBE ({items})"),
        format!(
            "SELECT AGG(e.heads) AS n FROM hr.emp e GROUP BY CUBE ({})",
            vec!["e.dept"; 200].join(", ")
        ),
    ] {
        assert_eq!(refused(&sql), "E_UNSUPPORTED");
    }
}

#[test]
fn a_dataset_metric_is_one_value_per_group() {
    for sql in ["id", "id + COUNT(*)", "SUM(id) OVER ()"] {
        let model = MODEL.replace("MAX(id)", &format!("\"{sql}\""));
        let e = Model::parse(&model, "hr").unwrap_err().to_string();
        assert!(e.contains("one value per group"), "{sql}: {e}");
    }
    // Any aggregate of the engine counts, under any of its names, quoted or not.
    for sql in ["approx_distinct(id)", "var_samp(id)", "\\\"sum\\\"(id)"] {
        let model = MODEL.replace("MAX(id)", &format!("\"{sql}\""));
        Model::parse(&model, "hr").unwrap_or_else(|e| panic!("{sql}: {e}"));
    }
}

#[tokio::test]
async fn grouping_columns_resolve_however_they_are_written() {
    let lake = Lake::new().await;
    let want = ["10 3", "20 5", "30 6"];
    for sql in [
        "SELECT e.dept AS d, AGG(e.heads) AS n FROM hr.emp e GROUP BY d ORDER BY 1",
        "SELECT e.dept, AGG(e.heads) AS n FROM hr.emp e GROUP BY dept ORDER BY 1",
        "SELECT dept, AGG(e.heads) AS n FROM hr.emp e GROUP BY e.dept ORDER BY 1",
    ] {
        assert_eq!(run(&lake, sql).await.unwrap(), want, "{sql}");
    }
    // A column a set rolls up is NULL inside an expression too.
    assert_eq!(
        run(
            &lake,
            "SELECT COALESCE(e.dept, 0) AS d, AGG(e.heads) AS n FROM hr.emp e \
             GROUP BY ROLLUP (e.dept) ORDER BY 1"
        )
        .await
        .unwrap(),
        ["0 14", "10 3", "20 5", "30 6"]
    );
}

#[tokio::test]
async fn measures_share_one_pass_and_keep_their_own_values() {
    let lake = Lake::new().await;
    let sql = "SELECT e.dept, AGG(e.heads) AS n, AGG(e.top) AS t, AGG(e.heads) * 2 AS m \
               FROM hr.emp e GROUP BY e.dept ORDER BY 1";
    assert_eq!(
        run(&lake, sql).await.unwrap(),
        ["10 3 7934 6", "20 5 7902 10", "30 6 7900 12"]
    );
    let x = relational::expand(&models(), sql, CATALOG_NAME)
        .unwrap()
        .unwrap();
    let scans = x.sql.to_lowercase().matches("scott").count();
    let one = relational::expand(
        &models(),
        "SELECT e.dept, AGG(e.heads) AS n FROM hr.emp e GROUP BY e.dept",
        CATALOG_NAME,
    )
    .unwrap()
    .unwrap();
    assert_eq!(scans, one.sql.to_lowercase().matches("scott").count());
}

#[tokio::test]
async fn views_keep_quoted_names_and_nested_shapes() {
    let lake = Lake::new().await;
    assert_eq!(
        run(
            &lake,
            "WITH v AS (SELECT * FROM hr.emp e WHERE e.\"Mixed Case\" = 10) \
             SELECT AGG(v.heads) AS n FROM v"
        )
        .await
        .unwrap(),
        ["3"]
    );
    // A model relation inside a set operation in a subquery.
    assert_eq!(
        run(
            &lake,
            "SELECT AGG(e.heads) AS n FROM hr.emp e WHERE e.id IN \
             (SELECT id FROM hr.emp WHERE dept = 10 UNION ALL SELECT id FROM hr.emp WHERE dept = 20)"
        )
        .await
        .unwrap(),
        ["8"]
    );
}

#[tokio::test]
async fn correlated_measures_of_any_type() {
    let lake = Lake::new().await;
    for (measure, want) in [
        ("last_day", "2026-01-01"),
        ("any_senior", "true"),
        ("heads", "3"),
    ] {
        let sql = format!(
            "SELECT DISTINCT o.dept, (SELECT AGG(i.{measure}) FROM hr.emp i WHERE i.dept = o.dept) AS v \
             FROM hr.emp o WHERE o.dept = 10"
        );
        let rows = run(&lake, &sql)
            .await
            .unwrap_or_else(|e| panic!("{measure}: {e:?}"));
        assert!(
            rows.len() == 1 && rows[0].starts_with("10 "),
            "{measure}: {rows:?}"
        );
        if measure != "any_senior" {
            assert_eq!(rows, [format!("10 {want}")]);
        }
    }
}
