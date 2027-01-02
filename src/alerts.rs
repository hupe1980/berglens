//! Telling a product's owner when its data fails.
//!
//! A notice goes to the observability management ports of the products offering the table when a
//! report is not publishable and describes the table itself: it loaded, without read restrictions,
//! at the current snapshot or a named ref. It carries a one-line `text` (Slack and Teams incoming
//! webhooks render it) and the failed rules' ids, values and expectations, never engine messages,
//! which can quote row values. Each failing (url, table UUID, snapshot, contract) is delivered once
//! per process, and once more when a snapshot that failed on a branch is published to `main`; a
//! failed delivery is logged and counted, and the next check sends it again.

use std::collections::HashMap;
use std::sync::Mutex;

use serde_json::json;

use crate::products::Products;
use crate::quality::{Contracts, Coverage, Status, TableReport};

/// Notice delivery with its memory of what was sent.
#[derive(Debug)]
pub struct Alerts {
    http: reqwest::Client,
    /// Notice → whether it arrived; `false` while it is on its way.
    sent: Mutex<HashMap<String, bool>>,
}

impl Default for Alerts {
    fn default() -> Self {
        Self {
            http: reqwest::Client::builder()
                .timeout(std::time::Duration::from_secs(5))
                .redirect(reqwest::redirect::Policy::none())
                .build()
                .unwrap_or_default(),
            sent: Mutex::new(HashMap::new()),
        }
    }
}

impl Alerts {
    /// The notices for `keys` did not arrive: the next check sends them again.
    fn forget(&self, keys: &[String]) {
        let mut sent = self.sent.lock().unwrap();
        for k in keys {
            sent.remove(k);
        }
    }

    /// Send the notices `reports` call for; returns how many have not arrived (failed, or still on
    /// their way from another check).
    pub async fn notify(
        &self,
        reports: &[TableReport],
        products: &Products,
        contracts: &Contracts,
    ) -> usize {
        let mut missing = 0;
        for r in reports
            .iter()
            .filter(|r| !r.publishable && r.coverage == Coverage::Table)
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
                    // One notice per failing snapshot, however the ref was spelt, and another when a
                    // rule fails that none has named: a contract changes while the snapshot stays.
                    // Publishing a failing branch to main is news of its own.
                    let published = r.reference.as_deref().is_none_or(|x| x == "main");
                    let mut keys: Vec<String> = failed
                        .iter()
                        .map(|x| {
                            format!(
                                "{url}\u{1f}{}\u{1f}{:?}\u{1f}{published}\u{1f}{:?}\u{1f}{}\u{1f}{}\u{1f}{}",
                                r.table,
                                r.table_uuid,
                                r.snapshot_id,
                                r.contract,
                                x["rule"],
                                x["expected"]
                            )
                        })
                        .collect();
                    {
                        // Reserved while in flight, so overlapping checks send it once; released
                        // again if delivery fails, so the next check retries.
                        let mut sent = self.sent.lock().unwrap();
                        if sent.len() >= 10_000 {
                            sent.clear(); // bounded memory: forget rather than grow without end
                        }
                        let on_its_way = keys.iter().any(|k| sent.get(k) == Some(&false));
                        keys.retain(|k| !sent.contains_key(k));
                        if keys.is_empty() {
                            missing += usize::from(on_its_way);
                            continue;
                        }
                        sent.extend(keys.iter().map(|k| (k.clone(), false)));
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
                        "table_uuid": r.table_uuid,
                        "ref": r.reference,
                        "snapshot_id": r.snapshot_id.map(|s| s.to_string()),
                        "contract": r.contract,
                        "run_id": r.run_id,
                        "failed": failed,
                    });
                    match self.http.post(url).json(&body).send().await {
                        Ok(resp) if resp.status().is_success() => {
                            let mut sent = self.sent.lock().unwrap();
                            sent.extend(keys.into_iter().map(|k| (k, true)));
                            drop(sent);
                            crate::telemetry::record_notice(true);
                        }
                        Ok(resp) => {
                            missing += 1;
                            self.forget(&keys);
                            crate::telemetry::record_notice(false);
                            tracing::warn!("alert to {}: {}", p.id, resp.status())
                        }
                        Err(e) => {
                            missing += 1;
                            self.forget(&keys);
                            crate::telemetry::record_notice(false);
                            tracing::warn!("alert to {}: {}", p.id, crate::catalog::without_url(&e))
                        }
                    }
                }
            }
        }
        missing
    }
}
