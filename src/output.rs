//! Rendering results for people (an aligned table and a short footer) and for pipes (JSON lines,
//! CSV).

use std::io::Write;

use arrow::array::RecordBatch;
use arrow::util::pretty::pretty_format_batches;

use crate::error::{Error, Result};
use crate::provenance::Provenance;
use crate::session::{QueryOutput, TableEntry};

/// Output format.
#[derive(Debug, Clone, Copy, PartialEq, Eq, clap::ValueEnum)]
pub enum Format {
    /// Aligned table with a provenance footer.
    Table,
    /// One JSON object per row; provenance on stderr.
    Json,
    /// CSV with a header; provenance on stderr.
    Csv,
}

/// Write a query result.
pub fn write_query(
    out: &mut dyn Write,
    err: &mut dyn Write,
    q: &QueryOutput,
    format: Format,
    color: bool,
) -> Result<()> {
    let io = |e: std::io::Error| Error::Engine(format!("writing output: {e}"));
    match format {
        Format::Table => {
            if q.batches.iter().all(|b| b.num_rows() == 0) {
                let cols: Vec<&str> = q
                    .schema
                    .fields()
                    .iter()
                    .map(|f| f.name().as_str())
                    .collect();
                writeln!(out, "(no rows; columns: {})", cols.join(", ")).map_err(io)?;
            } else {
                let t =
                    pretty_format_batches(&q.batches).map_err(|e| Error::Engine(e.to_string()))?;
                writeln!(out, "{t}").map_err(io)?;
            }
            write!(out, "{}", footer(&q.provenance, color)).map_err(io)?;
        }
        Format::Json => {
            let mut w = arrow::json::LineDelimitedWriter::new(&mut *out);
            let refs: Vec<&RecordBatch> = q.batches.iter().collect();
            w.write_batches(&refs)
                .map_err(|e| Error::Engine(e.to_string()))?;
            w.finish().map_err(|e| Error::Engine(e.to_string()))?;
            write!(err, "{}", footer(&q.provenance, color)).map_err(io)?;
        }
        Format::Csv => {
            let mut w = arrow::csv::WriterBuilder::new()
                .with_header(true)
                .build(&mut *out);
            for b in &q.batches {
                w.write(b).map_err(|e| Error::Engine(e.to_string()))?;
            }
            write!(err, "{}", footer(&q.provenance, color)).map_err(io)?;
        }
    }
    Ok(())
}

/// The provenance footer: three short lines.
pub fn footer(p: &Provenance, color: bool) -> String {
    let dim = |s: &str| {
        if color {
            format!("\x1b[2m{s}\x1b[0m")
        } else {
            s.to_string()
        }
    };
    let mut s = String::new();
    let rows = if p.rows == 1 {
        "1 row".to_string()
    } else {
        format!("{} rows", p.rows)
    };
    let trunc = if p.truncated {
        format!(" (truncated at {} rows)", p.row_limit)
    } else {
        String::new()
    };
    let files = if p.files() == 1 {
        "1 file read".to_string()
    } else {
        format!("{} file reads", p.files())
    };
    s.push_str(&format!(
        " {rows}{trunc} · {} ms · {files} · {}\n",
        p.elapsed_ms,
        bytes(p.bytes())
    ));
    for t in &p.tables {
        let snap = t
            .snapshot_id
            .map(|i| i.to_string())
            .unwrap_or_else(|| "no snapshot".into());
        let name = match &t.reference {
            Some(r) => format!("{}@{r}", t.table),
            None => t.table.clone(),
        };
        let mut line = format!(" {name} @ {snap}");
        let r = &t.restrictions;
        let mut parts = Vec::new();
        if r.row_filter {
            parts.push(if r.row_filter_columns.is_empty() {
                "rows filtered".to_string()
            } else {
                format!("rows filtered on {}", r.row_filter_columns.join(", "))
            });
        }
        for (c, a) in &r.masks {
            parts.push(format!("{c} masked ({a})"));
        }
        if !parts.is_empty() {
            line.push_str(&format!("   🔒 {}", parts.join(" · ")));
        }
        s.push_str(&line);
        s.push('\n');
    }
    let who = match &p.subject {
        Some(sub) => format!("identity {} ({sub})", p.identity),
        None => format!("identity {}", p.identity),
    };
    let planning: Vec<&str> = p.tables.iter().map(|t| t.planning.as_str()).collect();
    let planning = if planning.is_empty() {
        String::new()
    } else {
        format!(" · planning {}", dedup(planning).join("/"))
    };
    s.push_str(&dim(&format!(
        " {who}{planning} · request {}\n",
        p.request_id
    )));
    s
}

fn dedup(mut v: Vec<&str>) -> Vec<&str> {
    v.sort_unstable();
    v.dedup();
    v
}

/// `"ns"."table@snapshot-id=<id>"`: how to read one snapshot in SQL — namespace and table each one
/// quoted identifier (a multi-level namespace is one schema name), quotes doubled.
pub fn pinned_name(table: &str, snapshot_id: i64) -> String {
    let q = |s: &str| format!("\"{}\"", s.replace('"', "\"\""));
    match table.rsplit_once('.') {
        Some((ns, t)) => format!("{}.{}", q(ns), q(&format!("{t}@snapshot-id={snapshot_id}"))),
        None => q(&format!("{table}@snapshot-id={snapshot_id}")),
    }
}

/// Human byte count.
pub fn bytes(n: u64) -> String {
    const U: [&str; 5] = ["B", "KiB", "MiB", "GiB", "TiB"];
    let mut v = n as f64;
    let mut i = 0;
    while v >= 1024.0 && i < U.len() - 1 {
        v /= 1024.0;
        i += 1;
    }
    if i == 0 {
        format!("{n} B")
    } else {
        format!("{v:.1} {}", U[i])
    }
}

/// Write the metric listing.
pub fn write_metrics(
    out: &mut dyn Write,
    metrics: &[crate::semantic::MetricInfo],
    verified: &[crate::semantic::VerifiedListing],
    format: Format,
) -> Result<()> {
    let io = |e: std::io::Error| Error::Engine(format!("writing output: {e}"));
    if format == Format::Json {
        for m in metrics {
            writeln!(out, "{}", serde_json::to_string(m).unwrap()).map_err(io)?;
        }
        for v in verified {
            let line = serde_json::json!({"verified_query": v});
            writeln!(out, "{line}").map_err(io)?;
        }
        return Ok(());
    }
    if metrics.is_empty() {
        writeln!(
            out,
            "(no metrics: point metrics.models or BERGLENS_MODELS at Ossie model files)"
        )
        .map_err(io)?;
    }
    let width = metrics.iter().map(|m| m.name.len()).max().unwrap_or(0);
    for m in metrics {
        let desc = m.description.clone().unwrap_or_default();
        writeln!(out, "📊 {:<width$}  {desc}", m.name).map_err(io)?;
        if !m.dimensions.is_empty() {
            writeln!(out, "   {:<width$}  by {}", "", m.dimensions.join(", ")).map_err(io)?;
        }
    }
    if !verified.is_empty() {
        writeln!(out, "\nVerified questions").map_err(io)?;
        for v in verified {
            writeln!(out, "✓ {}", v.query.question).map_err(io)?;
            // Validated on load, so it parses.
            if let Ok(q) = crate::semantic::MetricQuery::from_json(&v.query.query) {
                let refs = |e: &[crate::semantic::lower::Entry]| {
                    e.iter()
                        .map(|x| x.reference.as_str())
                        .collect::<Vec<_>>()
                        .join(", ")
                };
                let by = refs(&q.dimensions);
                writeln!(
                    out,
                    "   {}{}{}",
                    refs(&q.metrics),
                    if by.is_empty() {
                        String::new()
                    } else {
                        format!(" by {by}")
                    },
                    q.filter.map(|f| format!(" where {f}")).unwrap_or_default()
                )
                .map_err(io)?;
            }
        }
    }
    Ok(())
}

/// "✓ verified answer: …" for a metric answer whose query an owner checked.
pub fn verified_line(v: &crate::semantic::Verified) -> String {
    let mut s = format!("✓ verified answer: “{}”", v.question);
    match (&v.verified_by, &v.verified_at) {
        (Some(b), Some(a)) => s.push_str(&format!(" (by {b}, {a})")),
        (Some(b), None) => s.push_str(&format!(" (by {b})")),
        (None, Some(a)) => s.push_str(&format!(" ({a})")),
        (None, None) => {}
    }
    s
}

/// Write an erasure check: the verdict, main, then every snapshot still holding the rows.
pub fn write_erasure(
    out: &mut dyn Write,
    e: &crate::erasure::Erasure,
    format: Format,
    color: bool,
) -> Result<()> {
    let io = |e: std::io::Error| Error::Engine(format!("writing output: {e}"));
    if format == Format::Json {
        return writeln!(out, "{}", serde_json::to_string(e).unwrap()).map_err(io);
    }
    let paint = |code: &str, s: &str| {
        if color {
            format!("\x1b[{code}m{s}\x1b[0m")
        } else {
            s.to_string()
        }
    };
    let rows = |n: u64| {
        if n == 1 {
            "1 row".into()
        } else {
            format!("{n} rows")
        }
    };
    writeln!(out, "🧹 {} where {}", e.table, e.predicate).map_err(io)?;
    let main = match e.main_rows {
        Some(0) => paint("32", "0 rows"),
        Some(n) => paint("31", &rows(n)),
        None => paint("2", "not counted"),
    };
    writeln!(out, "   main now: {main}").map_err(io)?;
    if e.erased {
        writeln!(
            out,
            "   {} — no retained snapshot holds a matching row ({} scanned)",
            paint("32", "✅ erased"),
            e.scanned
        )
        .map_err(io)?;
    } else if e.present_in.is_empty() {
        writeln!(out, "   ⚠️  no match found, but no proof either").map_err(io)?;
    } else {
        let n = e.present_in.len();
        writeln!(
            out,
            "   {} — readable in {n} snapshot{}:",
            paint("31", "❌ not erased"),
            if n == 1 { "" } else { "s" }
        )
        .map_err(io)?;
        for h in &e.present_in {
            let until = match (h.held_by.as_str(), &h.expires_after) {
                ("main", _) => "on main".to_string(),
                (_, Some(t)) if h.held_by == "expiry" => format!("expires after {t}"),
                ("expiry", None) => "kept among the newest snapshots for now".into(),
                (by, Some(t)) => format!("held by {by} until {t}"),
                (by, None) => format!("held by {by} until it is removed"),
            };
            writeln!(
                out,
                "     {}  {}  {:<8}  {until}",
                h.snapshot_id,
                &h.committed_at[..h.committed_at.len().min(10)],
                rows(h.rows)
            )
            .map_err(io)?;
        }
    }
    if let Some(c) = &e.caveat {
        writeln!(out, "   {}", paint("2", &format!("note: {c}"))).map_err(io)?;
    }
    Ok(())
}

/// Write the data products: one block each, its ports and their tables.
pub fn write_products(
    out: &mut dyn Write,
    products: &crate::products::Products,
    contracts: &crate::quality::Contracts,
    format: Format,
) -> Result<()> {
    let io = |e: std::io::Error| Error::Engine(format!("writing output: {e}"));
    if format == Format::Json {
        for p in products.all() {
            let v = serde_json::json!({"product": p, "owners": p.owners(), "output_ports": p.resolve(contracts)});
            writeln!(out, "{v}").map_err(io)?;
        }
        return Ok(());
    }
    if products.is_empty() {
        writeln!(
            out,
            "(no data products: point quality.products or BERGLENS_PRODUCTS at ODPS files)"
        )
        .map_err(io)?;
    }
    for p in products.all() {
        let mut head = format!("📦 {} ({})", p.name.as_deref().unwrap_or(&p.id), p.id);
        for x in [&p.status, &p.domain].into_iter().flatten() {
            head.push_str(&format!(" · {x}"));
        }
        let owners = p.owners();
        if !owners.is_empty() {
            head.push_str(&format!(" · owner {}", owners.join(", ")));
        }
        writeln!(out, "{head}").map_err(io)?;
        if let Some(purpose) = p.description.as_ref().and_then(|d| d.purpose.as_ref()) {
            writeln!(out, "   {purpose}").map_err(io)?;
        }
        for r in p.resolve(contracts) {
            let contract = match (&r.port.contract_id, r.contract_loaded) {
                (Some(id), true) => id.clone(),
                (Some(id), false) => format!("{id} (contract not loaded)"),
                (None, _) => "no contract".into(),
            };
            let tables = if r.tables.is_empty() {
                String::new()
            } else {
                format!(" → {}", r.tables.join(", "))
            };
            writeln!(out, "   ↳ {} · {contract}{tables}", r.port.name).map_err(io)?;
        }
        writeln!(out).map_err(io)?;
    }
    Ok(())
}

/// Write the table listing.
pub fn write_tables(out: &mut dyn Write, tables: &[TableEntry], format: Format) -> Result<()> {
    let io = |e: std::io::Error| Error::Engine(format!("writing output: {e}"));
    match format {
        Format::Json => {
            for t in tables {
                writeln!(out, "{}", serde_json::to_string(t).unwrap()).map_err(io)?;
            }
        }
        _ => {
            if tables.is_empty() {
                writeln!(out, "(no tables visible)").map_err(io)?;
            }
            let width = tables
                .iter()
                .map(|t| t.namespace.join(".").len() + t.name.len() + 1)
                .max()
                .unwrap_or(0);
            for t in tables {
                let name = format!("{}.{}", t.namespace.join("."), t.name);
                let mark = match t.restricted {
                    Some(true) => "🔒 restricted",
                    Some(false) => "",
                    None => "? could not load",
                };
                writeln!(out, "{name:<width$}  {mark}").map_err(io)?;
            }
        }
    }
    Ok(())
}

/// Write quality reports: one block per table, one line per rule.
pub fn write_reports(
    out: &mut dyn Write,
    reports: &[crate::quality::TableReport],
    format: Format,
    color: bool,
) -> Result<()> {
    use crate::quality::Status;
    let io = |e: std::io::Error| Error::Engine(format!("writing output: {e}"));
    if format == Format::Json {
        for r in reports {
            writeln!(out, "{}", serde_json::to_string(r).unwrap()).map_err(io)?;
        }
        return Ok(());
    }
    let paint = |code: &str, s: &str| {
        if color {
            format!("\x1b[{code}m{s}\x1b[0m")
        } else {
            s.to_string()
        }
    };
    for r in reports {
        let snap = r
            .snapshot_id
            .map(|s| s.to_string())
            .unwrap_or_else(|| "no snapshot".into());
        let verdict = if r.publishable {
            paint("32", "✅ publishable")
        } else {
            paint("31", "❌ not publishable")
        };
        let lock = if r.restricted {
            " 🔒 restricted view"
        } else {
            ""
        };
        let table = match &r.reference {
            Some(at) => format!("{}@{at}", r.table),
            None => r.table.clone(),
        };
        writeln!(
            out,
            "📋 {} · {table} @ {snap}{lock}   {verdict}",
            r.contract
        )
        .map_err(io)?;
        let width = r.results.iter().map(|x| x.rule.len()).max().unwrap_or(0);
        for x in &r.results {
            let icon = match (x.status, x.blocking) {
                (Status::Passed, _) => "✅",
                (Status::Failed, true) => "❌",
                (Status::Failed, false) => "⚠️ ",
                (Status::Error, _) => "💥",
                (Status::Skipped, _) => "⏭️ ",
            };
            let actual = x
                .actual
                .map(|v| {
                    if v.fract() == 0.0 {
                        format!("{v:.0}")
                    } else {
                        format!("{v:.2}")
                    }
                })
                .unwrap_or_else(|| "—".into());
            // Ages read best in a unit that fits them: "12 min", not "0.01 d".
            let per = x.unit.as_deref().and_then(crate::quality::unit_seconds);
            let actual = match (x.actual, per) {
                (Some(v), Some(per)) => crate::quality::human_age(v * per),
                _ => actual,
            };
            let unit = match (x.unit.as_deref(), per) {
                (Some("percent"), _) => " %".to_string(),
                (_, Some(_)) | (Some("rows") | None, _) => String::new(),
                (Some(u), None) => format!(" {u}"),
            };
            let src = if x.source == "metadata" {
                paint("2", " (metadata)")
            } else {
                String::new()
            };
            let msg = x
                .message
                .as_ref()
                .map(|m| paint("2", &format!("  {m}")))
                .unwrap_or_default();
            writeln!(
                out,
                "   {icon} {:<width$}  {:<15} {actual}{unit} (expected {}){src}{msg}",
                x.rule, x.metric, x.expected
            )
            .map_err(io)?;
        }
        writeln!(out).map_err(io)?;
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn byte_units() {
        assert_eq!(bytes(512), "512 B");
        assert_eq!(bytes(1536), "1.5 KiB");
    }
}
