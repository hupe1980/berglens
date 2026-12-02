//! Operational telemetry: a few process-wide series in the Prometheus text format, which
//! Prometheus scrapes and the OpenTelemetry Collector's Prometheus receiver ingests.
//!
//! Only counts, durations, contracted table names and verdicts are recorded — never query text,
//! identities or values. `berglens_table_publishable` is set from unrestricted check runs only: a
//! restricted caller's view is not the table's state.

use std::collections::BTreeMap;
use std::fmt::Write as _;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{LazyLock, Mutex};
use std::time::Duration;

use crate::quality::TableReport;

/// Upper bounds of the query-duration histogram, in seconds.
const BUCKETS: [f64; 11] = [
    0.005, 0.01, 0.025, 0.05, 0.1, 0.25, 0.5, 1.0, 2.5, 5.0, 10.0,
];

#[derive(Default)]
struct Registry {
    queries_ok: AtomicU64,
    queries_error: AtomicU64,
    queries_refused: AtomicU64,
    /// Cumulative bucket counts, then the +Inf count.
    duration_buckets: [AtomicU64; BUCKETS.len() + 1],
    /// Sum of durations in microseconds.
    duration_sum_us: AtomicU64,
    rows: AtomicU64,
    files: AtomicU64,
    bytes: AtomicU64,
    checks_publishable: AtomicU64,
    checks_not_publishable: AtomicU64,
    notices_sent: AtomicU64,
    notices_failed: AtomicU64,
    reloads_ok: AtomicU64,
    reloads_failed: AtomicU64,
    publishable: Mutex<BTreeMap<(String, String), bool>>,
}

static REGISTRY: LazyLock<Registry> = LazyLock::new(Registry::default);

/// How a query ended.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Outcome {
    /// Answered.
    Ok,
    /// Failed (engine, catalog, budget, …).
    Error,
    /// Refused before running (read-only, restrictions that cannot be applied).
    Refused,
}

/// One finished query.
pub fn record_query(outcome: Outcome, elapsed: Duration, rows: u64, files: u64, bytes: u64) {
    let r = &*REGISTRY;
    match outcome {
        Outcome::Ok => &r.queries_ok,
        Outcome::Error => &r.queries_error,
        Outcome::Refused => &r.queries_refused,
    }
    .fetch_add(1, Ordering::Relaxed);
    let secs = elapsed.as_secs_f64();
    for (i, le) in BUCKETS.iter().enumerate() {
        if secs <= *le {
            r.duration_buckets[i].fetch_add(1, Ordering::Relaxed);
        }
    }
    r.duration_buckets[BUCKETS.len()].fetch_add(1, Ordering::Relaxed);
    r.duration_sum_us
        .fetch_add(elapsed.as_micros() as u64, Ordering::Relaxed);
    r.rows.fetch_add(rows, Ordering::Relaxed);
    r.files.fetch_add(files, Ordering::Relaxed);
    r.bytes.fetch_add(bytes, Ordering::Relaxed);
}

/// The outcome of check runs; only unrestricted reports set a table's publishable gauge.
pub fn record_reports(reports: &[TableReport]) {
    let r = &*REGISTRY;
    for rep in reports {
        if rep.publishable {
            &r.checks_publishable
        } else {
            &r.checks_not_publishable
        }
        .fetch_add(1, Ordering::Relaxed);
        // Only a complete run of the current snapshot says whether it is publishable: an error
        // (a timeout, an expired token) says nothing either way.
        let complete = rep
            .results
            .iter()
            .all(|x| x.status != crate::quality::Status::Error);
        if rep.describes_table && rep.reference.is_none() && complete {
            r.publishable
                .lock()
                .unwrap()
                .insert((rep.table.clone(), rep.contract.clone()), rep.publishable);
        }
    }
}

/// Keep only the publishable gauges whose (table, contract) still exists (after a reload).
pub fn retain_publishable(keep: impl Fn(&(String, String)) -> bool) {
    REGISTRY.publishable.lock().unwrap().retain(|k, _| keep(k));
}

/// A notice to a product owner.
pub fn record_notice(sent: bool) {
    let r = &*REGISTRY;
    if sent {
        &r.notices_sent
    } else {
        &r.notices_failed
    }
    .fetch_add(1, Ordering::Relaxed);
}

/// A reload of the definition files.
pub fn record_reload(ok: bool) {
    let r = &*REGISTRY;
    if ok { &r.reloads_ok } else { &r.reloads_failed }.fetch_add(1, Ordering::Relaxed);
}

/// A label value escaped per the text format: backslash, double quote and newline.
fn label(v: &str) -> String {
    v.replace('\\', "\\\\")
        .replace('"', "\\\"")
        .replace('\n', "\\n")
}

/// Every series, in the Prometheus text exposition format 0.0.4.
pub fn render() -> String {
    let r = &*REGISTRY;
    let n = |a: &AtomicU64| a.load(Ordering::Relaxed);
    let mut s = String::new();
    let mut family = |name: &str, kind: &str, help: &str| {
        let _ = writeln!(s, "# HELP {name} {help}\n# TYPE {name} {kind}");
    };
    family("berglens_build_info", "gauge", "The running berglens.");
    let _ = writeln!(
        s,
        "berglens_build_info{{version=\"{}\"}} 1",
        env!("CARGO_PKG_VERSION")
    );
    let mut out = s;
    let mut put = |name: &str, kind: &str, help: &str, lines: Vec<String>| {
        let _ = writeln!(out, "# HELP {name} {help}\n# TYPE {name} {kind}");
        for l in lines {
            let _ = writeln!(out, "{l}");
        }
    };
    put(
        "berglens_queries_total",
        "counter",
        "Queries by outcome (SQL, metrics and checks alike).",
        vec![
            format!(
                "berglens_queries_total{{outcome=\"ok\"}} {}",
                n(&r.queries_ok)
            ),
            format!(
                "berglens_queries_total{{outcome=\"error\"}} {}",
                n(&r.queries_error)
            ),
            format!(
                "berglens_queries_total{{outcome=\"refused\"}} {}",
                n(&r.queries_refused)
            ),
        ],
    );
    let mut h: Vec<String> = BUCKETS
        .iter()
        .enumerate()
        .map(|(i, le)| {
            format!(
                "berglens_query_duration_seconds_bucket{{le=\"{le}\"}} {}",
                n(&r.duration_buckets[i])
            )
        })
        .collect();
    let count = n(&r.duration_buckets[BUCKETS.len()]);
    h.push(format!(
        "berglens_query_duration_seconds_bucket{{le=\"+Inf\"}} {count}"
    ));
    h.push(format!(
        "berglens_query_duration_seconds_sum {}",
        n(&r.duration_sum_us) as f64 / 1e6
    ));
    h.push(format!("berglens_query_duration_seconds_count {count}"));
    put(
        "berglens_query_duration_seconds",
        "histogram",
        "Query wall-clock time, catalog calls included.",
        h,
    );
    for (name, help, v) in [
        (
            "berglens_rows_returned_total",
            "Rows returned by queries.",
            n(&r.rows),
        ),
        (
            "berglens_files_read_total",
            "Data files read by queries.",
            n(&r.files),
        ),
        (
            "berglens_bytes_read_total",
            "Bytes read from storage by queries.",
            n(&r.bytes),
        ),
    ] {
        put(name, "counter", help, vec![format!("{name} {v}")]);
    }
    put(
        "berglens_checks_total",
        "counter",
        "Contract check reports by verdict.",
        vec![
            format!(
                "berglens_checks_total{{verdict=\"publishable\"}} {}",
                n(&r.checks_publishable)
            ),
            format!(
                "berglens_checks_total{{verdict=\"not_publishable\"}} {}",
                n(&r.checks_not_publishable)
            ),
        ],
    );
    let gauges: Vec<String> = r
        .publishable
        .lock()
        .unwrap()
        .iter()
        .map(|((t, c), ok)| {
            format!(
                "berglens_table_publishable{{table=\"{}\",contract=\"{}\"}} {}",
                label(t),
                label(c),
                u8::from(*ok)
            )
        })
        .collect();
    put(
        "berglens_table_publishable",
        "gauge",
        "1 when the table's current snapshot passed its contract at the last unrestricted check.",
        gauges,
    );
    put(
        "berglens_notices_total",
        "counter",
        "Failure notices to product owners by outcome.",
        vec![
            format!(
                "berglens_notices_total{{outcome=\"sent\"}} {}",
                n(&r.notices_sent)
            ),
            format!(
                "berglens_notices_total{{outcome=\"failed\"}} {}",
                n(&r.notices_failed)
            ),
        ],
    );
    put(
        "berglens_definition_reloads_total",
        "counter",
        "Reloads of models, contracts and products by outcome.",
        vec![
            format!(
                "berglens_definition_reloads_total{{outcome=\"ok\"}} {}",
                n(&r.reloads_ok)
            ),
            format!(
                "berglens_definition_reloads_total{{outcome=\"failed\"}} {}",
                n(&r.reloads_failed)
            ),
        ],
    );
    out
}

/// The `/metrics` route.
pub fn router() -> axum::Router {
    axum::Router::new().route(
        "/metrics",
        axum::routing::get(|| async {
            (
                [(
                    axum::http::header::CONTENT_TYPE,
                    "text/plain; version=0.0.4; charset=utf-8",
                )],
                render(),
            )
        }),
    )
}

/// Serve `/metrics` until the process ends.
pub async fn serve(listen: std::net::SocketAddr) -> crate::error::Result<()> {
    let l = tokio::net::TcpListener::bind(listen)
        .await
        .map_err(|e| crate::error::Error::Config(format!("cannot listen on {listen}: {e}")))?;
    axum::serve(l, router())
        .await
        .map_err(|e| crate::error::Error::Config(e.to_string()))
}

#[cfg(test)]
mod tests {
    #[test]
    fn labels_are_escaped() {
        assert_eq!(super::label("a\"b\\c\nd"), "a\\\"b\\\\c\\nd");
    }
}
