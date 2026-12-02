//! Telling a product's owner when its data fails.
//!
//! After a check run, every report that is not publishable — and describes the table itself (it
//! loaded, without read restrictions; not one caller's view or access) — goes to the observability
//! management ports of the products offering its table — for the current snapshot or a named branch
//! or tag, never for a snapshot id picked from history. Only rules that ran and failed notify. A
//! notice carries a one-line `text` (Slack and Teams incoming webhooks render it) and the failed
//! rules' ids, values and expectations — never engine messages, which can quote row values. Each
//! failing (url, table, snapshot, contract) is delivered once per process; a failed delivery is
//! retried by the next check. Delivery failures are logged, never raised.

use std::collections::HashSet;
use std::sync::Mutex;

use serde_json::json;

use crate::products::Products;
use crate::quality::{Contracts, Status, TableReport};

/// Notice delivery with its memory of what was sent.
#[derive(Debug)]
pub struct Alerts {
    http: reqwest::Client,
    sent: Mutex<HashSet<String>>,
}

impl Default for Alerts {
    fn default() -> Self {
        Self {
            http: reqwest::Client::builder()
                .timeout(std::time::Duration::from_secs(5))
                .redirect(reqwest::redirect::Policy::none())
                .build()
                .unwrap_or_default(),
            sent: Mutex::new(HashSet::new()),
        }
    }
}

impl Alerts {
    /// Send the notices `reports` call for; returns how many were delivered.
    pub async fn notify(
        &self,
        reports: &[TableReport],
        products: &Products,
        contracts: &Contracts,
    ) -> usize {
        let mut delivered = 0;
        for r in reports
            .iter()
            .filter(|r| !r.publishable && r.describes_table)
        {
            // History picked by id is not news; branches and tags are.
            if r.reference
                .as_deref()
                .is_some_and(|x| x.starts_with("snapshot-id=") || x.parse::<i64>().is_ok())
            {
                continue;
            }
            // Rules that ran and failed: an error describes the moment, not the table. Engine
            // messages stay out — they can quote row values.
            let failed: Vec<serde_json::Value> = r
                .results
                .iter()
                .filter(|x| x.blocking && x.status == Status::Failed)
                .map(|x| {
                    json!({"rule": x.rule, "metric": x.metric, "dimension": x.dimension,
                           "actual": x.actual, "expected": x.expected, "unit": x.unit})
                })
                .collect();
            if failed.is_empty() {
                continue;
            }
            for p in products.offering(&r.table, contracts) {
                for url in p.alert_urls() {
                    // One notice per failing snapshot, however the ref was spelt.
                    let key = format!(
                        "{url}\u{1f}{}\u{1f}{:?}\u{1f}{}",
                        r.table, r.snapshot_id, r.contract
                    );
                    {
                        // Reserved while in flight, so overlapping checks send it once; released
                        // again if delivery fails, so the next check retries.
                        let mut sent = self.sent.lock().unwrap();
                        if sent.len() >= 10_000 {
                            sent.clear(); // bounded memory: forget rather than grow without end
                        }
                        if !sent.insert(key.clone()) {
                            continue;
                        }
                    }
                    let at = match &r.reference {
                        Some(x) => format!("{}@{x}", r.table),
                        None => r.table.clone(),
                    };
                    let rules: Vec<String> = failed
                        .iter()
                        .take(5)
                        .map(|x| {
                            let actual = match x["actual"].as_f64() {
                                Some(a) if a.fract() == 0.0 => format!("{a:.0}"),
                                Some(a) => format!("{a}"),
                                None => "—".into(),
                            };
                            format!(
                                "{} {actual} (expected {})",
                                x["rule"].as_str().unwrap_or(""),
                                x["expected"].as_str().unwrap_or("")
                            )
                        })
                        .collect();
                    let more = failed.len().saturating_sub(5);
                    let text = format!(
                        "❌ {at} is not publishable under {} (snapshot {}): {}{}",
                        r.contract,
                        r.snapshot_id
                            .map(|s| s.to_string())
                            .unwrap_or_else(|| "none".into()),
                        rules.join("; "),
                        if more > 0 {
                            format!(" and {more} more")
                        } else {
                            String::new()
                        }
                    );
                    let body = json!({
                        "text": text,
                        "product": p.id,
                        "table": r.table,
                        "ref": r.reference,
                        "snapshot_id": r.snapshot_id.map(|s| s.to_string()),
                        "contract": r.contract,
                        "run_id": r.run_id,
                        "failed": failed,
                    });
                    match self.http.post(url).json(&body).send().await {
                        Ok(resp) if resp.status().is_success() => {
                            delivered += 1;
                            crate::telemetry::record_notice(true);
                        }
                        Ok(resp) => {
                            self.sent.lock().unwrap().remove(&key);
                            crate::telemetry::record_notice(false);
                            tracing::warn!("alert to {}: {}", p.id, resp.status())
                        }
                        Err(e) => {
                            self.sent.lock().unwrap().remove(&key);
                            crate::telemetry::record_notice(false);
                            tracing::warn!("alert to {}: {}", p.id, crate::catalog::without_url(&e))
                        }
                    }
                }
            }
        }
        delivered
    }
}
