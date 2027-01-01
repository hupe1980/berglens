//! Configuration: built-in defaults < TOML file < `BERGLENS_*` environment < command-line flags.

use std::net::SocketAddr;
use std::path::{Path, PathBuf};
use std::time::Duration;

use serde::Deserialize;

use crate::error::{Error, Result};
use crate::secret::Secret;

/// The whole configuration.
#[derive(Debug, Clone, Deserialize, Default)]
#[serde(deny_unknown_fields, default)]
pub struct Config {
    /// The Iceberg REST catalog.
    pub catalog: CatalogSettings,
    /// How callers are identified to the catalog.
    pub identity: IdentitySettings,
    /// Per-query limits.
    pub budget: Budget,
    /// `serve` settings.
    pub server: ServerSettings,
    /// Semantic models.
    pub metrics: MetricsSettings,
    /// MCP endpoint.
    pub mcp: McpSettings,
    /// Arrow Flight SQL endpoint.
    pub flight: FlightSettings,
    /// Data-contract checks.
    pub quality: QualitySettings,
    /// Where results go.
    pub lineage: LineageSettings,
    /// Operational telemetry.
    pub telemetry: TelemetrySettings,
}

/// Operational telemetry.
#[derive(Debug, Clone, Deserialize, Default)]
#[serde(deny_unknown_fields, default)]
pub struct TelemetrySettings {
    /// Serve Prometheus `/metrics` here (unauthenticated: bind a private address); unset = off.
    pub listen: Option<SocketAddr>,
}

/// Data-contract checks.
#[derive(Debug, Clone, Deserialize, Default)]
#[serde(deny_unknown_fields, default)]
pub struct QualitySettings {
    /// ODCS files, or directories scanned for `*.odcs.{yaml,yml}`.
    pub contracts: Vec<PathBuf>,
    /// ODPS data products, or directories scanned for `*.odps.{yaml,yml}`.
    pub products: Vec<PathBuf>,
    /// Re-check, at this interval, tables whose snapshot changed and tables with a freshness SLA
    /// (service identity only).
    #[serde(default, with = "opt_duration")]
    pub interval: Option<Duration>,
}

/// OpenLineage sinks.
#[derive(Debug, Clone, Deserialize, Default)]
#[serde(deny_unknown_fields, default)]
pub struct LineageSettings {
    /// Append events to this JSON-lines file.
    pub jsonl: Option<PathBuf>,
    /// POST events here (e.g. `https://marquez.example/api/v1/lineage`).
    pub url: Option<String>,
    /// Job namespace (default `berglens`).
    pub namespace: Option<String>,
}

mod opt_duration {
    use std::time::Duration;

    use serde::Deserialize;

    pub fn deserialize<'de, D: serde::Deserializer<'de>>(
        d: D,
    ) -> Result<Option<Duration>, D::Error> {
        let s = Option::<String>::deserialize(d)?;
        s.map(|s| humantime::parse_duration(&s).map_err(serde::de::Error::custom))
            .transpose()
    }
}

/// Arrow Flight SQL settings.
#[derive(Debug, Clone, Deserialize, Default)]
#[serde(deny_unknown_fields, default)]
pub struct FlightSettings {
    /// Listen address; unset = Flight SQL off.
    pub listen: Option<SocketAddr>,
}

/// Where Ossie models come from.
#[derive(Debug, Clone, Deserialize, Default)]
#[serde(deny_unknown_fields, default)]
pub struct MetricsSettings {
    /// Model files, or directories scanned for `*.ossie.{yaml,yml,json}`.
    pub models: Vec<PathBuf>,
}

/// MCP endpoint settings.
#[derive(Debug, Clone, Deserialize)]
#[serde(deny_unknown_fields, default)]
pub struct McpSettings {
    /// Serve MCP (needs `exchange` or `service` identity).
    pub enabled: bool,
    /// The servers; none means one server at `/mcp` (see [`McpServer::default_for`]).
    pub servers: Vec<McpServer>,
}

impl Default for McpSettings {
    fn default() -> Self {
        Self {
            enabled: true,
            servers: vec![],
        }
    }
}

/// A group of MCP tools.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Deserialize)]
#[serde(rename_all = "lowercase")]
pub enum ToolGroup {
    /// `list_metrics`, `search`, `explain`, `query_metric`, `list_products`, `describe_product`.
    Metrics,
    /// `check_table`, `last_publishable`.
    Check,
    /// `query_sql` (exchange tokens also need `berglens:sql`).
    Sql,
}

/// One MCP server: a few tools bound to governed objects, at `/mcp/<name>`.
#[derive(Debug, Clone, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct McpServer {
    /// Path segment (`a-z`, `0-9`, `-`, `_`).
    pub name: String,
    /// Tool groups.
    pub tools: Vec<ToolGroup>,
    /// Models the metric tools see and `AGG()` in SQL expands over; empty means all.
    #[serde(default)]
    pub models: Vec<String>,
    /// `namespace.table` patterns that the check tools and `query_sql` stay inside (see
    /// [`table_matches`]); empty means all.
    #[serde(default)]
    pub tables: Vec<String>,
    /// An OAuth scope every token must carry (exchange identity).
    #[serde(default)]
    pub scope: Option<String>,
    /// Row cap for this server's answers, below `budget.rows`.
    #[serde(default)]
    pub rows: Option<u64>,
}

impl McpServer {
    /// The server when none is configured: at `/mcp`, metrics and checks, and SQL for exchange
    /// tokens carrying `berglens:sql`.
    pub fn default_for(mode: IdentityMode) -> Self {
        let mut tools = vec![ToolGroup::Metrics, ToolGroup::Check];
        if mode == IdentityMode::Exchange {
            tools.push(ToolGroup::Sql);
        }
        Self {
            name: String::new(),
            tools,
            models: vec![],
            tables: vec![],
            scope: None,
            rows: None,
        }
    }

    /// The URL path it is served at.
    pub fn path(&self) -> String {
        if self.name.is_empty() {
            "/mcp".into()
        } else {
            format!("/mcp/{}", self.name)
        }
    }

    /// Whether it offers a tool group.
    pub fn has(&self, g: ToolGroup) -> bool {
        self.tools.contains(&g)
    }

    /// Whether `ns.table` is inside its `tables` patterns.
    pub fn covers(&self, table: &str) -> bool {
        self.tables.is_empty() || self.tables.iter().any(|p| table_matches(p, table))
    }
}

/// Whether `table` (`ns.table`, namespace levels separated by dots) matches `pattern`. Matching is
/// per level and case-sensitive: `*` matches within one level (`sales.*` is every table directly in
/// `sales`, not in `sales.eu`), `**` matches one or more levels (`sales.**`).
pub fn table_matches(pattern: &str, table: &str) -> bool {
    let (ns, t) = table.rsplit_once('.').unwrap_or(("", table));
    let ns: Vec<&str> = if ns.is_empty() {
        vec![]
    } else {
        ns.split('.').collect()
    };
    table_matches_parts(pattern, &ns, t)
}

/// [`table_matches`] on a namespace's levels and a table name kept apart, so a table name that
/// contains a dot is never read as another namespace level.
pub fn table_matches_parts(pattern: &str, namespace: &[&str], table: &str) -> bool {
    fn levels(p: &[&str], t: &[&str]) -> bool {
        match (p.first(), t.first()) {
            (None, None) => true,
            (Some(&"**"), Some(_)) => (1..=t.len()).any(|n| levels(&p[1..], &t[n..])),
            (Some(a), Some(b)) => segment(a, b) && levels(&p[1..], &t[1..]),
            _ => false,
        }
    }
    fn segment(p: &str, t: &str) -> bool {
        let parts: Vec<&str> = p.split('*').collect();
        if parts.len() == 1 {
            return p == t;
        }
        let (first, last) = (parts[0], parts[parts.len() - 1]);
        if !t.starts_with(first) || t.len() < first.len() + last.len() || !t.ends_with(last) {
            return false;
        }
        let mut rest = &t[first.len()..t.len() - last.len()];
        for part in &parts[1..parts.len() - 1] {
            match rest.find(part) {
                Some(at) => rest = &rest[at + part.len()..],
                None => return false,
            }
        }
        true
    }
    let Some((ns_pattern, table_pattern)) = pattern.rsplit_once('.') else {
        return false;
    };
    let p: Vec<&str> = ns_pattern.split('.').collect();
    if table_pattern == "**" {
        // Any depth below: namespace levels and the table together, the table name kept whole.
        let mut path = namespace.to_vec();
        path.push(table);
        let mut full = p;
        full.push("**");
        return levels(&full, &path);
    }
    levels(&p, namespace) && segment(table_pattern, table)
}

impl McpSettings {
    /// The servers to serve: the configured ones, or the default.
    pub fn effective(&self, mode: IdentityMode) -> Vec<McpServer> {
        if self.servers.is_empty() {
            vec![McpServer::default_for(mode)]
        } else {
            self.servers.clone()
        }
    }

    /// Names unique and path-safe, tools present, scopes only where tokens carry them, bindings
    /// only where they limit something.
    pub fn validate(&self, mode: IdentityMode) -> Result<()> {
        let mut seen = std::collections::HashSet::new();
        for s in &self.servers {
            let ok = !s.name.is_empty()
                && s.name
                    .chars()
                    .all(|c| c.is_ascii_lowercase() || c.is_ascii_digit() || c == '-' || c == '_');
            if !ok {
                return Err(Error::Config(format!(
                    "mcp server name {:?}: use a-z, 0-9, - and _",
                    s.name
                )));
            }
            if !seen.insert(&s.name) {
                return Err(Error::Config(format!(
                    "mcp server {} is defined twice",
                    s.name
                )));
            }
            if s.scope.is_some() && mode != IdentityMode::Exchange {
                return Err(Error::Config(format!(
                    "mcp server {}: scope needs exchange identity (there is no inbound token to carry it)",
                    s.name
                )));
            }
            if s.tools.is_empty() {
                return Err(Error::Config(format!(
                    "mcp server {}: list its tools (metrics, check, sql)",
                    s.name
                )));
            }
            // A binding that binds nothing would read as a limit that is not there.
            let refuse = |why: String| Err(Error::Config(format!("mcp server {}: {why}", s.name)));
            let tables = s.has(ToolGroup::Check) || s.has(ToolGroup::Sql);
            if !s.models.is_empty() && !s.has(ToolGroup::Metrics) && !s.has(ToolGroup::Sql) {
                return refuse("models limits the metrics and sql tools; it offers neither".into());
            }
            if !s.tables.is_empty() && !tables {
                return refuse(
                    "tables limits the check and sql tools; it offers neither (models limits metrics)"
                        .into(),
                );
            }
            if !s.tables.is_empty() && s.has(ToolGroup::Metrics) && s.models.is_empty() {
                return refuse(
                    "tables does not limit the metric tools: name the server's models too".into(),
                );
            }
            if let Some(p) = s.tables.iter().find(|p| !p.contains('.')) {
                return refuse(format!(
                    "the pattern {p:?} matches no table: write namespace.table, such as \"sales.*\""
                ));
            }
        }
        Ok(())
    }
}

/// The catalog to read.
#[derive(Debug, Clone, Deserialize)]
#[serde(deny_unknown_fields, default)]
pub struct CatalogSettings {
    /// Base URL, e.g. `https://catalog.example/catalog` (the part before `/v1/`).
    pub url: Option<String>,
    /// Warehouse sent to `/v1/config`.
    pub warehouse: Option<String>,
    /// Memory for metadata files and Parquet footers reused between requests of one credential
    /// (`"64MiB"`); 0 turns it off.
    #[serde(deserialize_with = "de_bytes")]
    pub cache: u64,
}

impl Default for CatalogSettings {
    fn default() -> Self {
        Self {
            url: None,
            warehouse: None,
            cache: 64 * 1024 * 1024,
        }
    }
}

/// Identity mode.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Deserialize)]
#[serde(rename_all = "lowercase")]
pub enum IdentityMode {
    /// The caller presents a token for the catalog; it is forwarded unchanged.
    Direct,
    /// The caller presents a token for berglens; it is validated and exchanged (RFC 8693).
    Exchange,
    /// One configured credential for every request.
    Service,
}

impl IdentityMode {
    /// Lower-case name.
    pub fn as_str(self) -> &'static str {
        match self {
            Self::Direct => "direct",
            Self::Exchange => "exchange",
            Self::Service => "service",
        }
    }
}

impl std::str::FromStr for IdentityMode {
    type Err = Error;
    fn from_str(s: &str) -> Result<Self> {
        match s {
            "direct" => Ok(Self::Direct),
            "exchange" => Ok(Self::Exchange),
            "service" => Ok(Self::Service),
            other => Err(Error::Config(format!(
                "identity mode must be direct, exchange or service, not {other:?}"
            ))),
        }
    }
}

/// Identity settings. Secrets come from the environment or from `*_file` paths, never inline.
#[derive(Debug, Clone, Deserialize, Default)]
#[serde(deny_unknown_fields, default)]
pub struct IdentitySettings {
    /// `direct`, `exchange` or `service`. Unset: `direct`, and `serve` refuses non-loopback.
    pub mode: Option<IdentityMode>,
    /// File holding a static token (`direct` for the CLI, or `service`).
    pub token_file: Option<PathBuf>,
    /// OIDC issuer (exchange: validates inbound tokens; service: client credentials).
    pub issuer: Option<String>,
    /// Audience inbound tokens must carry (exchange).
    pub audience: Option<String>,
    /// berglens's own client id at the identity provider.
    pub client_id: Option<String>,
    /// File holding the client secret.
    pub client_secret_file: Option<PathBuf>,
    /// Token endpoint; discovered from the issuer when unset.
    pub token_url: Option<String>,
    /// What to ask for when exchanging or obtaining a catalog token.
    pub exchange: ExchangeSettings,
    #[serde(skip)]
    /// Static token, from `BERGLENS_TOKEN` or `token_file`.
    pub token: Option<Secret>,
    #[serde(skip)]
    /// Client secret, from `BERGLENS_CLIENT_SECRET` or `client_secret_file`.
    pub client_secret: Option<Secret>,
}

/// Target of a token exchange or client-credentials request.
#[derive(Debug, Clone, Deserialize, Default)]
#[serde(deny_unknown_fields, default)]
pub struct ExchangeSettings {
    /// `audience` parameter (the catalog's audience).
    pub audience: Option<String>,
    /// `resource` parameter (RFC 8707).
    pub resource: Option<String>,
    /// `scope` parameter.
    pub scope: Option<String>,
}

/// Per-query limits.
#[derive(Debug, Clone, Deserialize)]
#[serde(deny_unknown_fields, default)]
pub struct Budget {
    /// Maximum rows returned; more are truncated.
    pub rows: u64,
    /// Wall-clock limit for the whole request.
    #[serde(with = "humantime_serde_compat")]
    pub timeout: Duration,
    /// Memory limit in bytes (TOML: `"512MiB"`, `"2GiB"` or a number of bytes).
    #[serde(deserialize_with = "de_bytes")]
    pub memory: u64,
    /// Temporary disk space one query may use when it runs out of memory; 0 spills nothing.
    #[serde(deserialize_with = "de_bytes")]
    pub spill: u64,
}

impl Default for Budget {
    fn default() -> Self {
        Self {
            rows: 10_000,
            timeout: Duration::from_secs(30),
            memory: 512 * 1024 * 1024,
            spill: 2 * 1024 * 1024 * 1024,
        }
    }
}

/// `serve` settings.
#[derive(Debug, Clone, Deserialize)]
#[serde(deny_unknown_fields, default)]
pub struct ServerSettings {
    /// Listen address.
    pub listen: SocketAddr,
    /// Queries running at once; more wait.
    pub max_concurrent: usize,
    /// Host names (`name` or `name:port`) the server answers to besides loopback names, its listen
    /// address and `public_url`'s host. A request for any other host is refused (DNS rebinding).
    pub allowed_hosts: Vec<String>,
    /// Origins of other sites whose pages may call this server; its own pages always may.
    pub allowed_origins: Vec<String>,
    /// The address people use when a proxy is in front (`https://lens.example.com`): its host and
    /// origin are accepted, and OAuth metadata names it. Derived from `Host` when unset.
    pub public_url: Option<String>,
}

impl Default for ServerSettings {
    fn default() -> Self {
        Self {
            listen: "127.0.0.1:7070".parse().unwrap(),
            max_concurrent: 8,
            allowed_hosts: vec![],
            allowed_origins: vec![],
            public_url: None,
        }
    }
}

/// Values that came from the command line; `None` leaves the lower layers alone.
#[derive(Debug, Default, Clone)]
pub struct Overrides {
    /// `--catalog`
    pub catalog: Option<String>,
    /// `--identity`
    pub identity: Option<IdentityMode>,
    /// `--listen`
    pub listen: Option<SocketAddr>,
}

impl Config {
    /// Load: defaults, then `path` (or `./berglens.toml` if present), then the environment, then `flags`.
    pub fn load(path: Option<&Path>, flags: &Overrides) -> Result<Self> {
        let env = |k: &str| std::env::var(k).ok().filter(|v| !v.is_empty());
        let path = path
            .map(Path::to_path_buf)
            .or_else(|| env("BERGLENS_CONFIG").map(PathBuf::from))
            .or_else(|| Some(PathBuf::from("berglens.toml")).filter(|p| p.exists()));
        let mut cfg = match &path {
            Some(p) => {
                let text = std::fs::read_to_string(p)
                    .map_err(|e| Error::Config(format!("cannot read {}: {e}", p.display())))?;
                Self::parse(&text).map_err(|e| Error::Config(format!("{}:{e}", p.display())))?
            }
            None => Self::default(),
        };
        if let Some(v) = env("BERGLENS_CATALOG") {
            cfg.catalog.url = Some(v);
        }
        if let Some(v) = env("BERGLENS_WAREHOUSE") {
            cfg.catalog.warehouse = Some(v);
        }
        if let Some(v) = env("BERGLENS_CONTRACTS") {
            cfg.quality.contracts = std::env::split_paths(&v).collect();
        }
        if let Some(v) = env("BERGLENS_PRODUCTS") {
            cfg.quality.products = std::env::split_paths(&v).collect();
        }
        if let Some(v) = env("BERGLENS_MODELS") {
            cfg.metrics.models = std::env::split_paths(&v).collect();
        }
        if let Some(v) = env("BERGLENS_IDENTITY") {
            cfg.identity.mode = Some(v.parse()?);
        }
        if let Some(v) = env("BERGLENS_LISTEN") {
            cfg.server.listen = v.parse().map_err(|_| {
                Error::Config(format!(
                    "BERGLENS_LISTEN {v:?} is not an address and port, such as 0.0.0.0:7070"
                ))
            })?;
        }
        if let Some(v) = env("BERGLENS_PUBLIC_URL") {
            cfg.server.public_url = Some(v);
        }
        if let Some(v) = env("BERGLENS_ALLOWED_HOSTS") {
            let names = v.split(',').map(str::trim).filter(|h| !h.is_empty());
            cfg.server.allowed_hosts = names.map(str::to_string).collect();
        }
        warn_unknown_env();
        cfg.identity.token = match env("BERGLENS_TOKEN") {
            Some(t) => Some(Secret::new(t)),
            None => read_secret(cfg.identity.token_file.as_deref())?,
        };
        cfg.identity.client_secret = match env("BERGLENS_CLIENT_SECRET") {
            Some(t) => Some(Secret::new(t)),
            None => read_secret(cfg.identity.client_secret_file.as_deref())?,
        };
        if let Some(v) = &flags.catalog {
            cfg.catalog.url = Some(v.clone());
        }
        if let Some(v) = flags.identity {
            cfg.identity.mode = Some(v);
        }
        if let Some(v) = flags.listen {
            cfg.server.listen = v;
        }
        Ok(cfg)
    }

    /// Parse a TOML document; unknown keys are errors that name the key. An error reads
    /// `line:column: message` and never quotes the line, which may hold a misplaced secret.
    pub fn from_toml(text: &str) -> Result<Self> {
        Self::parse(text).map_err(Error::Config)
    }

    fn parse(text: &str) -> std::result::Result<Self, String> {
        toml::from_str(text).map_err(|e| {
            let before = e.span().and_then(|s| text.get(..s.start)).unwrap_or("");
            let line = before.matches('\n').count() + 1;
            let column = before.rsplit('\n').next().unwrap_or("").chars().count() + 1;
            format!("{line}:{column}: {}", e.message())
        })
    }

    /// The catalog URL, validated (`https`, or `http` to a loopback host).
    pub fn catalog_url(&self) -> Result<url::Url> {
        let raw = self.catalog.url.as_deref().ok_or_else(|| {
            Error::Config(
                "no catalog configured: pass --catalog <url> or set BERGLENS_CATALOG".into(),
            )
        })?;
        let url = url::Url::parse(raw.trim_end_matches('/'))
            .map_err(|e| Error::Config(format!("catalog URL {raw:?} is not a URL: {e}")))?;
        require_secure(&url, "catalog")?;
        Ok(url)
    }

    /// The identity mode in force.
    pub fn identity_mode(&self) -> IdentityMode {
        self.identity.mode.unwrap_or(IdentityMode::Direct)
    }
}

/// The variables berglens reads.
const ENV: [&str; 15] = [
    "BERGLENS_ALLOWED_HOSTS",
    "BERGLENS_CATALOG",
    "BERGLENS_CLIENT_SECRET",
    "BERGLENS_CONFIG",
    "BERGLENS_CONTRACTS",
    "BERGLENS_IDENTITY",
    "BERGLENS_LINEAGE_TOKEN",
    "BERGLENS_LISTEN",
    "BERGLENS_LOG",
    "BERGLENS_MODELS",
    "BERGLENS_PRODUCTS",
    "BERGLENS_PUBLIC_URL",
    "BERGLENS_TOKEN",
    "BERGLENS_WAREHOUSE",
    // Read by the build, and set in the same shells.
    "BERGLENS_REQUIRE_UI",
];

/// Name every `BERGLENS_*` variable nothing reads: a misspelt one would otherwise be silent.
fn warn_unknown_env() {
    for (k, _) in std::env::vars_os() {
        if let Some(k) = k.to_str()
            && k.starts_with("BERGLENS_")
            && !ENV.contains(&k)
        {
            tracing::warn!("{k} is set but is no berglens setting; it does nothing");
        }
    }
}

/// Refuse `http` unless the host is loopback; refuse anything but `http(s)`.
pub fn require_secure(url: &url::Url, what: &str) -> Result<()> {
    match url.scheme() {
        "https" => Ok(()),
        "http" if is_loopback(url) => Ok(()),
        "http" => Err(Error::Config(format!(
            "{what} URL uses http:// to a non-loopback host ({}); use https://",
            url.host_str().unwrap_or("?")
        ))),
        s => Err(Error::Config(format!(
            "{what} URL scheme {s:?} is not supported; use https://"
        ))),
    }
}

/// Whether a URL's host is a loopback address or `localhost`.
pub fn is_loopback(url: &url::Url) -> bool {
    match url.host() {
        Some(url::Host::Domain(d)) => d == "localhost",
        Some(url::Host::Ipv4(ip)) => ip.is_loopback(),
        Some(url::Host::Ipv6(ip)) => ip.is_loopback(),
        None => false,
    }
}

fn read_secret(path: Option<&Path>) -> Result<Option<Secret>> {
    let Some(p) = path else { return Ok(None) };
    let v = std::fs::read_to_string(p)
        .map_err(|e| Error::Config(format!("cannot read secret file {}: {e}", p.display())))?;
    Ok(Some(Secret::new(v.trim().to_string())))
}

fn de_bytes<'de, D: serde::Deserializer<'de>>(d: D) -> std::result::Result<u64, D::Error> {
    #[derive(Deserialize)]
    #[serde(untagged)]
    enum V {
        N(u64),
        S(String),
    }
    match V::deserialize(d)? {
        V::N(n) => Ok(n),
        V::S(s) => parse_bytes(&s).map_err(serde::de::Error::custom),
    }
}

/// Parse `"512MiB"`, `"2GiB"`, `"1048576"`.
pub fn parse_bytes(s: &str) -> std::result::Result<u64, String> {
    let s = s.trim();
    let split = s.find(|c: char| !c.is_ascii_digit()).unwrap_or(s.len());
    let (n, unit) = s.split_at(split);
    let n: u64 = n
        .parse()
        .map_err(|_| format!("{s:?} is not a size like \"512MiB\""))?;
    let mul = match unit.trim() {
        "" | "B" => 1,
        "KiB" => 1 << 10,
        "MiB" => 1 << 20,
        "GiB" => 1 << 30,
        u => return Err(format!("unknown size unit {u:?}; use B, KiB, MiB or GiB")),
    };
    n.checked_mul(mul)
        .ok_or_else(|| format!("{s:?} is too large"))
}

mod humantime_serde_compat {
    use std::time::Duration;

    use serde::Deserialize;

    pub fn deserialize<'de, D: serde::Deserializer<'de>>(d: D) -> Result<Duration, D::Error> {
        let s = String::deserialize(d)?;
        humantime::parse_duration(&s).map_err(serde::de::Error::custom)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn unknown_keys_are_named() {
        let err = Config::from_toml("[catalog]\nurl = \"x\"\nwarehose = \"w\"").unwrap_err();
        assert!(
            err.to_string().contains("3:1: ") && err.to_string().contains("warehose"),
            "{err}"
        );
        // The line itself stays out of logs: a token does not belong there, but may be.
        let err = Config::from_toml("[identity]\ntoken = \"s3cret\"").unwrap_err();
        assert!(
            err.to_string().contains("2:1: ") && !err.to_string().contains("s3cret"),
            "{err}"
        );
    }

    #[test]
    fn budget_parses_sizes_and_durations() {
        let c =
            Config::from_toml("[budget]\nrows = 5\ntimeout = \"2s\"\nmemory = \"64MiB\"").unwrap();
        assert_eq!(
            (c.budget.rows, c.budget.timeout.as_secs(), c.budget.memory),
            (5, 2, 64 << 20)
        );
    }

    #[test]
    fn http_only_to_loopback() {
        assert!(
            require_secure(
                &url::Url::parse("http://127.0.0.1:8181").unwrap(),
                "catalog"
            )
            .is_ok()
        );
        assert!(require_secure(&url::Url::parse("http://[::1]:8181").unwrap(), "catalog").is_ok());
        let e = require_secure(
            &url::Url::parse("http://catalog.example").unwrap(),
            "catalog",
        )
        .unwrap_err();
        assert!(e.to_string().contains("https"));
        assert!(
            require_secure(
                &url::Url::parse("http://169.254.169.254/x").unwrap(),
                "file"
            )
            .is_err()
        );
    }
}
#[cfg(test)]
mod table_pattern_tests {
    use super::table_matches as m;

    #[test]
    fn patterns_match_per_level_and_case() {
        assert!(m("sales.*", "sales.orders"));
        assert!(!m("sales.*", "sales.eu.orders"), "* stays inside one level");
        assert!(m("sales.**", "sales.eu.orders"));
        assert!(!m("sales.*", "salesx.orders"));
        assert!(!m("sales.*", "Sales.orders"), "case-sensitive");
        assert!(m("sales.ord*", "sales.orders"));
        assert!(!m("sales.ord*", "sales.returns"));
        assert!(m("*.orders", "shop.orders"));
        assert!(m("sales.orders", "sales.orders"));
        assert!(!m("sales.orders", "sales.orders2"));
        assert!(m("sales.o*s", "sales.orders"));
        assert!(!m("sales.o*s", "sales.o"));
        // A dot in a table name is not a namespace level.
        assert!(!super::table_matches_parts("a.b.*", &["a"], "b.secret"));
        assert!(super::table_matches_parts("a.*", &["a"], "b.secret"));
    }
}
