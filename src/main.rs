//! The `berglens` command.

use std::io::IsTerminal;
use std::net::SocketAddr;
use std::path::PathBuf;
use std::process::ExitCode;

use berglens::config::{Config, IdentityMode, Overrides};
use berglens::error::Error;
use berglens::output::{self, Format, ListFormat};
use berglens::session::{Lens, Statement};
use berglens::trace::Correlation;
use clap::{Parser, Subcommand};

#[cfg(target_env = "musl")]
#[global_allocator]
static ALLOC: mimalloc::MiMalloc = mimalloc::MiMalloc;

/// A read-only lens onto Apache Iceberg.
#[derive(Parser)]
#[command(name = "berglens", version, about, long_about = None)]
struct Cli {
    /// Iceberg REST catalog URL (the part before /v1/). Env: BERGLENS_CATALOG.
    #[arg(long, global = true)]
    catalog: Option<String>,
    /// Config file (default ./berglens.toml if present). Env: BERGLENS_CONFIG.
    #[arg(long, global = true)]
    config: Option<PathBuf>,
    /// Identity mode: direct, exchange or service. Env: BERGLENS_IDENTITY.
    #[arg(long, global = true, value_parser = parse_mode)]
    identity: Option<IdentityMode>,
    #[command(subcommand)]
    command: Command,
}

#[derive(Subcommand)]
enum Command {
    /// Run the HTTP service.
    Serve {
        /// Listen address (default 127.0.0.1:7070). Env: BERGLENS_LISTEN.
        #[arg(long)]
        listen: Option<SocketAddr>,
    },
    /// Run one read-only SQL statement.
    Query {
        /// The statement.
        sql: String,
        /// Parameter values as JSON: '["O-1"]' for $1, '{"id": "O-1"}' for $id.
        #[arg(long, value_name = "JSON", value_parser = parse_json)]
        params: Option<serde_json::Value>,
        /// Output format.
        #[arg(long, value_enum, default_value_t = Format::Table)]
        format: Format,
    },
    /// List the governed metrics and the dimensions each can be grouped by.
    Metrics {
        /// Only this model.
        #[arg(long)]
        model: Option<String>,
        /// Output format.
        #[arg(long, value_enum, default_value_t = ListFormat::Table)]
        format: ListFormat,
    },
    /// Answer a metric question: `berglens metric orders.total_revenue --by customers.region`.
    Metric {
        /// Metrics (`dataset.metric` or a model metric).
        #[arg(required = true)]
        metrics: Vec<String>,
        /// Dimensions to group by (`dataset.field`), repeatable.
        #[arg(long = "by")]
        by: Vec<String>,
        /// Filter applied before aggregation, over one dataset's fields.
        #[arg(long = "where")]
        filter: Option<String>,
        /// Model, when several are loaded.
        #[arg(long)]
        model: Option<String>,
        /// Print the SQL the query lowers to and stop.
        #[arg(long)]
        explain: bool,
        /// Output format.
        #[arg(long, value_enum, default_value_t = Format::Table)]
        format: Format,
    },
    /// Run the data-contract (ODCS) checks; exits 1 when a blocking check fails.
    Check {
        /// Only this contract (id or name).
        #[arg(long)]
        contract: Option<String>,
        /// Only this table (`namespace.table`).
        #[arg(long)]
        table: Option<String>,
        /// Check a branch, tag or snapshot id instead of the current snapshot (write-audit-publish).
        #[arg(long = "ref", value_name = "REF")]
        reference: Option<String>,
        /// Find the newest snapshot of main that passes (needs --table); exit 1 when none does.
        #[arg(long, requires = "table", conflicts_with_all = ["reference", "contract"])]
        last_publishable: bool,
        /// Output format.
        #[arg(long, value_enum, default_value_t = ListFormat::Table)]
        format: ListFormat,
    },
    /// Where rows matching a predicate are still readable: main and every retained snapshot. Exit 0
    /// when they are gone everywhere, 1 when not.
    Erasure {
        /// The table (`namespace.table`).
        #[arg(long)]
        table: String,
        /// The subject, as a condition on the table's columns (`customer_id = 'C1'`).
        #[arg(long = "where", value_name = "PREDICATE")]
        predicate: String,
        /// Output format.
        #[arg(long, value_enum, default_value_t = ListFormat::Table)]
        format: ListFormat,
    },
    /// List the data products (ODPS): owners, purpose and the tables behind their output ports.
    Products {
        /// Output format.
        #[arg(long, value_enum, default_value_t = ListFormat::Table)]
        format: ListFormat,
    },
    /// List the tables you can see; 🔒 marks restricted ones.
    Tables {
        /// Only this namespace (levels separated by dots).
        namespace: Option<String>,
        /// Output format.
        #[arg(long, value_enum, default_value_t = ListFormat::Table)]
        format: ListFormat,
    },
}

fn parse_json(s: &str) -> Result<serde_json::Value, serde_json::Error> {
    serde_json::from_str(s)
}

fn parse_mode(s: &str) -> Result<IdentityMode, String> {
    s.parse().map_err(|e: Error| e.to_string())
}

fn main() -> ExitCode {
    let cli = Cli::parse();
    tracing_subscriber::fmt()
        .with_env_filter(
            tracing_subscriber::EnvFilter::try_from_env("BERGLENS_LOG")
                .unwrap_or_else(|_| "warn".into()),
        )
        .with_writer(std::io::stderr)
        .init();
    let rt = match tokio::runtime::Builder::new_multi_thread()
        .enable_all()
        .build()
    {
        Ok(rt) => rt,
        Err(e) => {
            eprintln!("error: {e}");
            return ExitCode::from(1);
        }
    };
    match rt.block_on(run(cli)) {
        Ok(()) => ExitCode::SUCCESS,
        Err(e) => {
            let color = std::io::stderr().is_terminal();
            if color {
                eprintln!("\x1b[31merror:\x1b[0m {e}");
            } else {
                eprintln!("error: {e}");
            }
            ExitCode::from(e.exit_code())
        }
    }
}

async fn run(cli: Cli) -> Result<(), Error> {
    let listen = match &cli.command {
        Command::Serve { listen } => *listen,
        _ => None,
    };
    let flags = Overrides {
        catalog: cli.catalog.clone(),
        identity: cli.identity,
        listen,
    };
    let cfg = Config::load(cli.config.as_deref(), &flags)?;
    match cli.command {
        Command::Serve { .. } => berglens::server::serve(cfg).await,
        Command::Query {
            sql,
            params,
            format,
        } => {
            let lens = Lens::new(&cfg)?;
            let corr = Correlation::new(None, None);
            let cred = lens.identity().for_cli(&corr).await?;
            let models = berglens::semantic::Models::load(&cfg.metrics.models)?;
            let mut statement = Statement::from(sql);
            if let Some(params) = &params {
                statement = statement.bind_json(params)?;
            }
            let out = lens.sql(&models, statement, cred, corr).await?.output;
            let color = std::io::stdout().is_terminal();
            output::write_query(
                &mut std::io::stdout().lock(),
                &mut std::io::stderr().lock(),
                &out,
                format,
                color,
            )
        }
        Command::Metrics { model, format } => {
            let models = berglens::semantic::Models::load(&cfg.metrics.models)?;
            let list = berglens::semantic::list(&models, model.as_deref());
            let verified = berglens::semantic::verified_queries(&models, model.as_deref());
            output::write_metrics(&mut std::io::stdout().lock(), &list, &verified, format)
        }
        Command::Metric {
            metrics,
            by,
            filter,
            model,
            explain,
            format,
        } => {
            use berglens::semantic::{MetricQuery, Models, lower::Entry};
            let models = Models::load(&cfg.metrics.models)?;
            let entry = |r: String| Entry {
                reference: r,
                alias: None,
            };
            let q = MetricQuery {
                dimensions: by.into_iter().map(entry).collect(),
                metrics: metrics.into_iter().map(entry).collect(),
                filter,
            };
            if explain {
                let (_, l) = berglens::semantic::explain(&models, model.as_deref(), &q)?;
                println!("{}", l.sql);
                for n in l.notes {
                    eprintln!("note: {n}");
                }
                return Ok(());
            }
            let lens = Lens::new(&cfg)?;
            let corr = Correlation::new(None, None);
            let cred = lens.identity().for_cli(&corr).await?;
            let a = lens
                .metric(&models, model.as_deref(), &q, cred, corr)
                .await?;
            for n in &a.lowered.notes {
                eprintln!("note: {n}");
            }
            if let Some(v) = &a.verified {
                eprintln!("{}", output::verified_line(v));
            }
            let color = std::io::stdout().is_terminal();
            output::write_query(
                &mut std::io::stdout().lock(),
                &mut std::io::stderr().lock(),
                &a.output,
                format,
                color,
            )
        }
        Command::Check {
            table: Some(table),
            last_publishable: true,
            format,
            ..
        } => {
            let contracts = berglens::quality::Contracts::load(&cfg.quality.contracts)?;
            let lens = Lens::new(&cfg)?;
            let corr = Correlation::new(None, None);
            let cred = lens.identity().for_cli(&corr).await?;
            let v = lens
                .last_publishable(&contracts, &table, 20, cred, corr)
                .await?;
            if format == ListFormat::Json {
                println!("{}", serde_json::to_string(&v).unwrap());
            } else {
                match v.snapshot_id {
                    Some(id) => {
                        let behind = match v.behind {
                            0 => "main itself".to_string(),
                            1 => "1 snapshot behind main".to_string(),
                            n => format!("{n} snapshots behind main"),
                        };
                        println!(
                            "✅ {} @ {id} is the last publishable snapshot — {behind}, committed {}",
                            v.table,
                            v.committed_at.as_deref().unwrap_or("?")
                        );
                        if v.behind > 0 {
                            println!(
                                "   read it: select … from {}",
                                berglens::output::pinned_name(&v.table, id)
                            );
                        }
                    }
                    None => println!(
                        "❌ none of the last {} snapshots of {} passes its contract",
                        v.checked, v.table
                    ),
                }
                if v.restricted {
                    println!("   🔒 checked over your restricted view");
                }
            }
            if v.snapshot_id.is_none() {
                return Err(Error::ChecksFailed(1));
            }
            Ok(())
        }
        Command::Check {
            contract,
            table,
            reference,
            format,
            ..
        } => {
            let contracts = berglens::quality::Contracts::load(&cfg.quality.contracts)?;
            let sinks = berglens::lineage::Sinks::new(&cfg.lineage)?;
            let lens = Lens::new(&cfg)?;
            let corr = Correlation::new(None, None);
            let cred = lens.identity().for_cli(&corr).await?;
            let reports = lens
                .check(
                    &contracts,
                    contract.as_deref(),
                    table.as_deref(),
                    reference.as_deref(),
                    cred,
                    corr,
                )
                .await?;
            sinks.emit(&reports, lens.catalog().base().as_str()).await;
            let products = berglens::products::Products::load(&cfg.quality.products)?;
            berglens::alerts::Alerts::default()
                .notify(&reports, &products, &contracts)
                .await;
            let color = std::io::stdout().is_terminal();
            output::write_reports(&mut std::io::stdout().lock(), &reports, format, color)?;
            let failed: usize = reports
                .iter()
                .map(|r| {
                    r.results
                        .iter()
                        .filter(|x| {
                            x.blocking
                                && matches!(
                                    x.status,
                                    berglens::quality::Status::Failed
                                        | berglens::quality::Status::Error
                                )
                        })
                        .count()
                })
                .sum();
            if failed > 0 {
                Err(Error::ChecksFailed(failed))
            } else {
                Ok(())
            }
        }
        Command::Erasure {
            table,
            predicate,
            format,
        } => {
            let lens = Lens::new(&cfg)?;
            let corr = Correlation::new(None, None);
            let cred = lens.identity().for_cli(&corr).await?;
            let e = lens.erasure(&table, &predicate, cred, corr).await?;
            output::write_erasure(
                &mut std::io::stdout().lock(),
                &e,
                format,
                std::io::stdout().is_terminal(),
            )?;
            if e.erased {
                Ok(())
            } else {
                Err(Error::ChecksFailed(1))
            }
        }
        Command::Products { format } => {
            let products = berglens::products::Products::load(&cfg.quality.products)?;
            let contracts = berglens::quality::Contracts::load(&cfg.quality.contracts)?;
            output::write_products(&mut std::io::stdout().lock(), &products, &contracts, format)
        }
        Command::Tables { namespace, format } => {
            let lens = Lens::new(&cfg)?;
            let corr = Correlation::new(None, None);
            let cred = lens.identity().for_cli(&corr).await?;
            let ns = namespace.map(|n| n.split('.').map(str::to_string).collect());
            let tables = lens.tables(cred, corr, ns).await?;
            output::write_tables(&mut std::io::stdout().lock(), &tables, format)
        }
    }
}
