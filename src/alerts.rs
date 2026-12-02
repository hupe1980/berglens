//! Telling a product's owner when its data fails.
//!
//! After a check run, every report that is not publishable — and describes the table itself (it
//! loaded, without read restrictions; not one caller's view or access) — goes to the observability
//! management ports of the products offering its table. A notice carries a one-line `text` (Slack
//! and Teams incoming webhooks render it) and the blocking results; never sample values. Each
//! failing (url, table, ref, snapshot, contract) is sent once per process, and delivery failures
//! are logged, never raised.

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
            let failed: Vec<_> = r
                .results
                .iter()
                .filter(|x| x.blocking && matches!(x.status, Status::Failed | Status::Error))
                .collect();
            for p in products.offering(&r.table, contracts) {
                for url in p.alert_urls() {
                    let key = format!(
                        "{url}\u{1f}{}\u{1f}{:?}\u{1f}{:?}\u{1f}{}",
                        r.table, r.reference, r.snapshot_id, r.contract
                    );
                    if !self.sent.lock().unwrap().insert(key) {
                        continue;
                    }
                    let at = match &r.reference {
                        Some(x) => format!("{}@{x}", r.table),
                        None => r.table.clone(),
                    };
                    let rules: Vec<String> = failed
                        .iter()
                        .take(5)
                        .map(|x| match x.actual {
                            Some(a) => format!("{} {a} (expected {})", x.rule, x.expected),
                            None => format!("{} could not be evaluated", x.rule),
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
                            crate::telemetry::record_notice(false);
                            tracing::warn!("alert to {}: {}", p.id, resp.status())
                        }
                        Err(e) => {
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
