//! The `berglens` binary: output formats, footer, exit codes.

mod support;

use assert_cmd::Command;
use support::Lake;

fn berglens(lake: &Lake) -> Command {
    let mut c = Command::cargo_bin("berglens").unwrap();
    c.env_clear()
        .env("BERGLENS_CATALOG", &lake.base)
        .env("PATH", std::env::var("PATH").unwrap());
    c
}

#[tokio::test(flavor = "multi_thread")]
async fn query_prints_table_and_footer() {
    let lake = Lake::new().await;
    let out = tokio::task::spawn_blocking({
        let mut c = berglens(&lake);
        move || {
            c.args([
                "query",
                "select region, count(*) as n from sales.orders group by region order by region",
            ])
            .output()
            .unwrap()
        }
    })
    .await
    .unwrap();
    assert!(
        out.status.success(),
        "{}",
        String::from_utf8_lossy(&out.stderr)
    );
    let s = String::from_utf8(out.stdout).unwrap();
    assert!(s.contains("| EU     | 5 |"), "{s}");
    assert!(
        s.contains("2 rows ·") && s.contains("sales.orders @ ") && s.contains("identity direct"),
        "{s}"
    );
}

#[tokio::test(flavor = "multi_thread")]
async fn json_goes_to_stdout_and_provenance_to_stderr() {
    let lake = Lake::new().await;
    let out = tokio::task::spawn_blocking({
        let mut c = berglens(&lake);
        move || {
            c.args([
                "query",
                "--format",
                "json",
                "select id from sales.orders order by id limit 2",
            ])
            .output()
            .unwrap()
        }
    })
    .await
    .unwrap();
    assert_eq!(
        String::from_utf8(out.stdout).unwrap(),
        "{\"id\":1}\n{\"id\":2}\n"
    );
    assert!(
        String::from_utf8(out.stderr)
            .unwrap()
            .contains("sales.orders @")
    );
}

#[tokio::test(flavor = "multi_thread")]
async fn exit_codes() {
    let lake = Lake::new().await;
    let run = |args: Vec<&'static str>, lake: &Lake| {
        let mut c = berglens(lake);
        tokio::task::spawn_blocking(move || c.args(args).output().unwrap())
    };
    let o = run(vec!["query", "drop table sales.orders"], &lake)
        .await
        .unwrap();
    assert_eq!(o.status.code(), Some(1));
    assert!(String::from_utf8_lossy(&o.stderr).contains("read-only"));
    let o = run(vec!["--identity", "nope", "query", "select 1"], &lake)
        .await
        .unwrap();
    assert_eq!(o.status.code(), Some(2));
    let o = run(vec!["tables"], &lake).await.unwrap();
    assert!(o.status.success());
    assert!(String::from_utf8_lossy(&o.stdout).contains("sales.orders"));
}
