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
    let by_id = "select id from sales.orders where id = $id";
    let bound = [
        "query",
        "--format",
        "json",
        "--params",
        r#"{"id": 2}"#,
        by_id,
    ];
    let o = run(bound.into(), &lake).await.unwrap();
    assert_eq!(String::from_utf8_lossy(&o.stdout), "{\"id\":2}\n");
    let o = run(vec!["query", by_id], &lake).await.unwrap();
    assert_eq!(o.status.code(), Some(1));
    assert!(String::from_utf8_lossy(&o.stderr).contains("$id has no value"));
    let o = run(vec!["--identity", "nope", "query", "select 1"], &lake)
        .await
        .unwrap();
    assert_eq!(o.status.code(), Some(2));
    let o = run(vec!["tables"], &lake).await.unwrap();
    assert!(o.status.success());
    assert!(String::from_utf8_lossy(&o.stdout).contains("sales.orders"));
}

#[tokio::test(flavor = "multi_thread")]
async fn metric_command_answers_and_explains() {
    let lake = Lake::new().await;
    let model = concat!(env!("CARGO_MANIFEST_DIR"), "/tests/support/shop.ossie.yaml");
    let out = tokio::task::spawn_blocking({
        let mut c = berglens(&lake);
        c.env("BERGLENS_MODELS", model);
        move || {
            c.args([
                "metric",
                "orders.total_revenue",
                "--by",
                "customers.region",
                "--where",
                "customers.region <> 'NORTH'",
            ])
            .output()
            .unwrap()
        }
    })
    .await
    .unwrap();
    let s = String::from_utf8_lossy(&out.stdout);
    assert!(
        out.status.success()
            && s.contains("EAST")
            && s.contains("350")
            && s.contains("shop.orders @"),
        "{s}{}",
        String::from_utf8_lossy(&out.stderr)
    );
    let out = tokio::task::spawn_blocking({
        let mut c = berglens(&lake);
        c.env("BERGLENS_MODELS", model);
        move || c.args(["metrics"]).output().unwrap()
    })
    .await
    .unwrap();
    let s = String::from_utf8_lossy(&out.stdout);
    assert!(
        s.contains("orders.total_revenue")
            && s.contains("revenue_per_customer")
            && !s.contains("windowed"),
        "{s}"
    );
}

#[tokio::test(flavor = "multi_thread")]
async fn check_prints_report_and_fails_ci() {
    let lake = Lake::new().await;
    let out = tokio::task::spawn_blocking({
        let mut c = berglens(&lake);
        c.env(
            "BERGLENS_CONTRACTS",
            concat!(
                env!("CARGO_MANIFEST_DIR"),
                "/tests/support/orders.odcs.yaml"
            ),
        );
        move || c.args(["check"]).output().unwrap()
    })
    .await
    .unwrap();
    let s = String::from_utf8_lossy(&out.stdout);
    assert_eq!(out.status.code(), Some(1), "{s}");
    assert!(
        s.contains("❌ not publishable")
            && s.contains("✅ orders.id.required")
            && s.contains("(metadata)"),
        "{s}"
    );
    assert!(String::from_utf8_lossy(&out.stderr).contains("blocking quality check(s) failed"));
}

async fn run(
    lake: &Lake,
    env: &[(&'static str, &str)],
    args: &[&'static str],
) -> std::process::Output {
    let mut c = berglens(lake);
    for (k, v) in env {
        c.env(k, v);
    }
    let args = args.to_vec();
    tokio::task::spawn_blocking(move || c.args(args).output().unwrap())
        .await
        .unwrap()
}

const EVENTS: &str = concat!(
    env!("CARGO_MANIFEST_DIR"),
    "/tests/support/events.odcs.yaml"
);

/// `--last-publishable` walks every contract of a table: naming one would be ignored.
#[tokio::test(flavor = "multi_thread")]
async fn last_publishable_takes_no_contract() {
    let lake = Lake::new().await;
    let o = run(
        &lake,
        &[("BERGLENS_CONTRACTS", EVENTS)],
        &[
            "check",
            "--table",
            "sales.events",
            "--last-publishable",
            "--contract",
            "nope",
        ],
    )
    .await;
    let err = String::from_utf8_lossy(&o.stderr);
    assert_eq!(o.status.code(), Some(2), "{err}");
    assert!(err.contains("--contract"), "{err}");
}

#[tokio::test(flavor = "multi_thread")]
async fn pipes_get_every_value_and_every_header() {
    let lake = Lake::new().await;
    let q = "select cast('12345678901234567.80' as decimal(38, 2)) as d, 9007199254740993 as big, null as n";
    let o = run(&lake, &[], &["query", "--format", "json", q]).await;
    assert_eq!(
        String::from_utf8_lossy(&o.stdout),
        "{\"d\":\"12345678901234567.80\",\"big\":\"9007199254740993\",\"n\":null}\n"
    );
    // One JSON object cannot hold two values under one name.
    let two = "select a.id, b.id from sales.orders a join sales.orders b on b.id = a.id + 1";
    let o = run(&lake, &[], &["query", "--format", "json", two]).await;
    assert!(!o.status.success() && o.stdout.is_empty());
    let err = String::from_utf8_lossy(&o.stderr);
    assert!(err.contains("two columns named id"), "{err}");
    let o = run(
        &lake,
        &[],
        &[
            "query",
            "--format",
            "csv",
            "select id, region from sales.orders where false",
        ],
    )
    .await;
    assert_eq!(String::from_utf8_lossy(&o.stdout), "id,region\n");
}

/// A listing has no CSV form: asking for one is refused, not answered with a table.
#[tokio::test(flavor = "multi_thread")]
async fn listings_refuse_csv() {
    let lake = Lake::new().await;
    for cmd in ["tables", "metrics", "check", "products"] {
        let o = run(&lake, &[], &[cmd, "--format", "csv"]).await;
        assert_eq!(o.status.code(), Some(2), "{cmd}");
    }
}

/// Start `serve` with a config; returns the child once it printed `until`, or its exit.
#[cfg(unix)]
fn serve(
    config: &str,
    env: &[(&str, &str)],
    until: &str,
) -> (std::process::Child, String, tempfile::TempDir) {
    use std::io::{BufRead, BufReader};
    let dir = tempfile::tempdir().unwrap();
    std::fs::write(dir.path().join("berglens.toml"), config).unwrap();
    let mut c = std::process::Command::new(env!("CARGO_BIN_EXE_berglens"));
    c.env_clear()
        .envs(env.iter().copied())
        .current_dir(dir.path())
        .arg("serve")
        .stderr(std::process::Stdio::piped());
    let mut child = c.spawn().unwrap();
    let mut seen = String::new();
    let mut err = BufReader::new(child.stderr.take().unwrap());
    while !seen.contains(until) {
        if err.read_line(&mut seen).unwrap() == 0 {
            break;
        }
    }
    // Keep draining, so the server never blocks on a full pipe.
    std::thread::spawn(move || std::io::copy(&mut err, &mut std::io::sink()));
    (child, seen, dir)
}

#[cfg(unix)]
fn exit(child: &mut std::process::Child) -> Option<std::process::ExitStatus> {
    for _ in 0..100 {
        if let Some(s) = child.try_wait().unwrap() {
            return Some(s);
        }
        std::thread::sleep(std::time::Duration::from_millis(100));
    }
    child.kill().unwrap();
    child.wait().unwrap();
    None
}

/// Container runtimes stop a process with SIGTERM, which PID 1 gets only if it asks for it.
#[cfg(unix)]
#[test]
fn sigterm_ends_serve_cleanly() {
    let (mut child, seen, _dir) = serve(
        "[catalog]\nurl = \"http://127.0.0.1:1\"\n[server]\nlisten = \"127.0.0.1:0\"\n",
        &[],
        "mcp ",
    );
    assert!(seen.contains("listening on"), "{seen}");
    std::thread::sleep(std::time::Duration::from_millis(300));
    std::process::Command::new("kill")
        .args(["-TERM", &child.id().to_string()])
        .status()
        .unwrap();
    let s = exit(&mut child).expect("still running");
    assert!(
        s.success(),
        "ended by the signal, not by shutting down: {s}"
    );
}

/// A port that is taken stops the start, whichever listener wanted it.
#[cfg(unix)]
#[test]
fn a_taken_port_stops_serve() {
    let taken = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
    let port = taken.local_addr().unwrap().port();
    for section in ["flight", "telemetry"] {
        let (mut child, seen, _dir) = serve(
            &format!(
                "[catalog]\nurl = \"http://127.0.0.1:1\"\n[server]\nlisten = \"127.0.0.1:0\"\n[{section}]\nlisten = \"127.0.0.1:{port}\"\n"
            ),
            &[],
            "cannot listen",
        );
        let s = exit(&mut child).unwrap_or_else(|| panic!("{section}: serving without it"));
        assert_eq!(s.code(), Some(2), "{seen}");
        assert!(!seen.contains("listening on"), "{seen}");
        assert!(seen.contains(&port.to_string()), "{seen}");
    }
}

/// Containers are configured by environment; a misspelt variable is named.
#[cfg(unix)]
#[test]
fn environment_configures_serve() {
    let (mut child, seen, _dir) = serve(
        "[catalog]\nurl = \"http://127.0.0.1:1\"\n[server]\nlisten = \"127.0.0.1:1\"\n",
        &[
            ("BERGLENS_LISTEN", "127.0.0.1:0"),
            ("BERGLENS_ALLOWED_HOSTS", "berglens, lens.example.com"),
            ("BERGLENS_WAREHOSE", "lake"),
        ],
        "mcp ",
    );
    child.kill().unwrap();
    child.wait().unwrap();
    assert!(
        seen.contains("listening on") && seen.contains("BERGLENS_WAREHOSE"),
        "{seen}"
    );
}
