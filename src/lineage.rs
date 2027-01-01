//! OpenLineage events for quality runs, and where they go.
//!
//! One `RunEvent` per checked table (spec 2-0-2): the run id is the report's run id, the job is
//! `quality.<contract>`, and the input dataset carries the snapshot as `datasetVersion` (with the
//! branch or tag asked for as `ref`) and the results as `dataQualityAssertions` — aggregates only,
//! never sample values. Only reports that describe the table itself are events: a restricted
//! caller's numbers, or a table they cannot load, say nothing about it. Every rule is an assertion
//! with its `status`; a rule that could not run also makes the run a `FAIL`.

use std::io::Write;
use std::path::PathBuf;
use std::sync::Mutex;

use serde_json::{Value, json};

use crate::config::{LineageSettings, require_secure};
use crate::error::{Error, Result};
use crate::quality::{Coverage, Status, TableReport};
use crate::secret::Secret;

const PRODUCER: &str = concat!(
    "https://github.com/hupe1980/berglens/tree/v",
    env!("CARGO_PKG_VERSION")
);
const RUN_EVENT: &str = "https://openlineage.io/spec/2-0-2/OpenLineage.json#/$defs/RunEvent";
const DQ_ASSERTIONS: &str = "https://openlineage.io/spec/facets/1-2-0/DataQualityAssertionsDatasetFacet.json#/$defs/DataQualityAssertionsDatasetFacet";
const VERSION: &str = "https://openlineage.io/spec/facets/1-0-1/DatasetVersionDatasetFacet.json#/$defs/DatasetVersionDatasetFacet";

/// The OpenLineage `RunEvent` for one table report.
pub fn run_event(report: &TableReport, namespace: &str, dataset_namespace: &str) -> Value {
    let assertions: Vec<Value> = report
        .results
        .iter()
        .map(|r| {
            let mut a = json!({
                "assertion": r.rule,
                "success": r.status == Status::Passed,
                "status": match r.status {
                    Status::Passed => "pass",
                    Status::Failed => "fail",
                    Status::Error => "error",
                    Status::Skipped => "skip",
                },
                "expected": r.expected,
                "severity": if r.blocking { "error" } else { "warn" },
            });
            if let Some(p) = &r.property {
                a["column"] = json!(p);
            }
            if let Some(v) = r.actual {
                a["actual"] = json!(v.to_string());
            }
            a
        })
        .collect();
    let errored = report.results.iter().any(|r| r.status == Status::Error);
    let mut facets = json!({});
    if let Some(s) = report.snapshot_id {
        facets["version"] =
            json!({"_producer": PRODUCER, "_schemaURL": VERSION, "datasetVersion": s.to_string()});
        if let Some(r) = &report.reference {
            facets["version"]["ref"] = json!(r);
        }
    }
    json!({
        "eventType": if errored { "FAIL" } else { "COMPLETE" },
        "eventTime": report.finished_at,
        "producer": PRODUCER,
        "schemaURL": RUN_EVENT,
        "run": {"runId": report.run_id},
        "job": {"namespace": namespace, "name": format!("quality.{}", report.contract)},
        "inputs": [{
            "namespace": dataset_namespace,
            "name": report.table,
            "facets": facets,
            "inputFacets": {
                "dataQualityAssertions": {"_producer": PRODUCER, "_schemaURL": DQ_ASSERTIONS, "assertions": assertions},
            },
        }],
        "outputs": [],
    })
}

/// Configured sinks.
#[derive(Debug, Default)]
pub struct Sinks {
    namespace: String,
    jsonl: Option<(PathBuf, Mutex<()>)>,
    url: Option<url::Url>,
    token: Option<Secret>,
    http: reqwest::Client,
}

impl Sinks {
    /// From configuration; `BERGLENS_LINEAGE_TOKEN` authenticates to the receiver.
    pub fn new(cfg: &LineageSettings) -> Result<Self> {
        let url = match &cfg.url {
            None => None,
            Some(u) => {
                let url = url::Url::parse(u)
                    .map_err(|e| Error::Config(format!("lineage.url {u:?}: {e}")))?;
                require_secure(&url, "lineage")?;
                Some(url)
            }
        };
        Ok(Self {
            namespace: cfg.namespace.clone().unwrap_or_else(|| "berglens".into()),
            jsonl: cfg.jsonl.clone().map(|p| (p, Mutex::new(()))),
            url,
            token: std::env::var("BERGLENS_LINEAGE_TOKEN")
                .ok()
                .filter(|t| !t.is_empty())
                .map(Secret::new),
            http: reqwest::Client::builder()
                .timeout(std::time::Duration::from_secs(10))
                .build()
                .unwrap_or_default(),
        })
    }

    /// The JSON-lines file, if configured.
    pub fn jsonl_path(&self) -> Option<&std::path::Path> {
        self.jsonl.as_ref().map(|(p, _)| p.as_path())
    }

    /// Emit one event per report that describes its table. Sink failures are logged, never fail the run.
    pub async fn emit(&self, reports: &[TableReport], dataset_namespace: &str) {
        let events = self.record(reports, dataset_namespace);
        self.send(&events).await;
    }

    /// The events of `reports`, appended to the JSON-lines file.
    pub(crate) fn record(&self, reports: &[TableReport], dataset_namespace: &str) -> Vec<Value> {
        let events: Vec<Value> = reports
            .iter()
            .filter(|r| r.coverage == Coverage::Table)
            .map(|r| run_event(r, &self.namespace, dataset_namespace))
            .collect();
        for ev in &events {
            if let Some((path, lock)) = &self.jsonl {
                let _g = lock.lock().unwrap();
                let res = std::fs::OpenOptions::new()
                    .create(true)
                    .append(true)
                    .open(path)
                    .and_then(|mut f| writeln!(f, "{ev}"));
                if let Err(e) = res {
                    tracing::warn!("lineage jsonl {}: {e}", path.display());
                }
            }
        }
        events
    }

    /// Post `events` to the receiver.
    pub(crate) async fn send(&self, events: &[Value]) {
        for ev in events {
            if let Some(u) = &self.url {
                let mut req = self.http.post(u.clone()).json(ev);
                if let Some(t) = &self.token {
                    req = req.bearer_auth(t.expose());
                }
                match req.send().await {
                    Ok(resp) if resp.status().is_success() => {}
                    Ok(resp) => tracing::warn!("lineage receiver answered {}", resp.status()),
                    Err(e) => {
                        tracing::warn!("lineage receiver: {}", crate::catalog::without_url(&e))
                    }
                }
            }
        }
    }
}
