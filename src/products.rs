//! Data products (ODPS 1.1): what a team offers, who owns it, and the tables behind its output
//! ports.
//!
//! A product names ODCS contracts by `contractId` on its ports; a contract's schema objects are
//! the tables. berglens shows the product text to everyone and table names only to callers whose
//! credential can load the table.

use std::collections::HashSet;
use std::path::PathBuf;

use serde::{Deserialize, Serialize};

use crate::error::{Error, Result};
use crate::quality::Contracts;

/// An ODPS data product: the parts berglens shows. Unknown keys are ignored.
#[derive(Debug, Clone, Deserialize, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct Product {
    /// `v1.1.0`, `v1.0.0`, …
    #[serde(default)]
    pub api_version: Option<String>,
    /// `DataProduct`.
    pub kind: String,
    /// Unique id.
    pub id: String,
    /// Display name.
    #[serde(default)]
    pub name: Option<String>,
    /// Version.
    #[serde(default)]
    pub version: Option<String>,
    /// `proposed`, `draft`, `active`, `deprecated`, `retired`, …
    #[serde(default)]
    pub status: Option<String>,
    /// Business domain.
    #[serde(default)]
    pub domain: Option<String>,
    /// `sourceAligned`, `aggregate`, `consumerAligned`, …
    #[serde(default, rename = "type")]
    pub kind_of: Option<String>,
    /// Purpose, limitations, usage.
    #[serde(default)]
    pub description: Option<Description>,
    /// Tags.
    #[serde(default)]
    pub tags: Vec<String>,
    /// The team.
    #[serde(default)]
    pub team: Option<Team>,
    /// Where to get help.
    #[serde(default)]
    pub support: Vec<Support>,
    /// What the product consumes.
    #[serde(default)]
    pub input_ports: Vec<Port>,
    /// What the product offers.
    #[serde(default)]
    pub output_ports: Vec<Port>,
    /// How to manage and observe it; `content: observability` with a `url` receives failure
    /// notices.
    #[serde(default)]
    pub management_ports: Vec<ManagementPort>,
}

/// A management port.
#[derive(Debug, Clone, Deserialize, Serialize)]
pub struct ManagementPort {
    /// Port name.
    pub name: String,
    /// `discoverability`, `observability`, `control`, `dictionary`, …
    pub content: String,
    /// `rest`, `topic`, …
    #[serde(default, rename = "type", skip_serializing_if = "Option::is_none")]
    pub kind: Option<String>,
    /// Where it is. Never serialised: webhook URLs often carry a secret.
    #[serde(default, skip_serializing)]
    pub url: Option<String>,
}

/// `description`.
#[derive(Debug, Clone, Default, Deserialize, Serialize)]
pub struct Description {
    /// Why it exists.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub purpose: Option<String>,
    /// What it is not good for.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub limitations: Option<String>,
    /// How to use it.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub usage: Option<String>,
}

/// `team`.
#[derive(Debug, Clone, Default, Deserialize, Serialize)]
pub struct Team {
    /// Team name.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub name: Option<String>,
    /// Members.
    #[serde(default)]
    pub members: Vec<Member>,
}

/// A team member.
#[derive(Debug, Clone, Deserialize, Serialize)]
pub struct Member {
    /// Required by ODPS.
    pub username: String,
    /// Display name.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub name: Option<String>,
    /// `owner`, `data steward`, …
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub role: Option<String>,
}

/// A support channel.
#[derive(Debug, Clone, Deserialize, Serialize)]
pub struct Support {
    /// Channel name.
    pub channel: String,
    /// Where it is.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub url: Option<String>,
    /// `email`, `slack`, `teams`, `ticket`, …
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub tool: Option<String>,
}

/// An input or output port.
#[derive(Debug, Clone, Deserialize, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct Port {
    /// Port name.
    pub name: String,
    /// Description (output ports).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub description: Option<String>,
    /// `tables`, …
    #[serde(default, rename = "type", skip_serializing_if = "Option::is_none")]
    pub kind: Option<String>,
    /// Version.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub version: Option<String>,
    /// The ODCS contract it offers.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub contract_id: Option<String>,
}

impl Product {
    /// Where failure notices go: the URLs of its `observability` management ports.
    pub fn alert_urls(&self) -> Vec<&str> {
        self.management_ports
            .iter()
            .filter(|m| m.content.eq_ignore_ascii_case("observability"))
            .filter_map(|m| m.url.as_deref())
            .collect()
    }

    /// Team members with role `owner`, else the team's name.
    pub fn owners(&self) -> Vec<String> {
        let Some(team) = &self.team else {
            return vec![];
        };
        let owners: Vec<String> = team
            .members
            .iter()
            .filter(|m| {
                m.role
                    .as_deref()
                    .is_some_and(|r| r.eq_ignore_ascii_case("owner"))
            })
            .map(|m| m.name.clone().unwrap_or_else(|| m.username.clone()))
            .collect();
        if owners.is_empty() {
            team.name.iter().cloned().collect()
        } else {
            owners
        }
    }

    /// Each output port with its contract and the contract's tables (`ns.table`). A port gets the
    /// contract of its own version; if that is not loaded, the first with its id, marked as a
    /// mismatch, so that its tables and their owner still show.
    pub fn resolve(&self, contracts: &Contracts) -> Vec<ResolvedPort> {
        self.output_ports
            .iter()
            .map(|p| {
                let with_id = || {
                    let id = p.contract_id.as_deref();
                    contracts.all().iter().filter(move |c| id == Some(&c.id))
                };
                let (status, contract) = match (&p.contract_id, &p.version) {
                    (None, _) => (ContractStatus::None, None),
                    (_, None) => match with_id().next() {
                        Some(c) => (ContractStatus::Unversioned, Some(c)),
                        None => (ContractStatus::NotLoaded, None),
                    },
                    (_, Some(v)) => match with_id().find(|c| c.version == *v) {
                        Some(c) => (ContractStatus::Matched, Some(c)),
                        None => match with_id().next() {
                            Some(c) => (ContractStatus::VersionMismatch, Some(c)),
                            None => (ContractStatus::NotLoaded, None),
                        },
                    },
                };
                let mut tables: Vec<String> = contract
                    .into_iter()
                    .flat_map(|c| c.tables().map(|(_, t)| t))
                    .collect();
                tables.sort();
                tables.dedup();
                ResolvedPort {
                    port: p.clone(),
                    contract_status: status,
                    contract_version: contract.map(|c| c.version.clone()),
                    tables,
                }
            })
            .collect()
    }

    /// Every table behind its output ports.
    pub fn tables(&self, contracts: &Contracts) -> Vec<String> {
        let mut t: Vec<String> = self
            .resolve(contracts)
            .into_iter()
            .flat_map(|p| p.tables)
            .collect();
        t.sort();
        t.dedup();
        t
    }
}

/// How an output port's contract was found. ODPS: a port's `version` is the version of its contract.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "kebab-case")]
pub enum ContractStatus {
    /// Loaded, at the version the port names.
    Matched,
    /// Loaded; the port names no version.
    Unversioned,
    /// Loaded, but only at another version.
    VersionMismatch,
    /// Not loaded.
    NotLoaded,
    /// The port names no contract.
    None,
}

/// An output port, resolved against the loaded contracts.
#[derive(Debug, Clone, Serialize)]
pub struct ResolvedPort {
    /// The port as written.
    #[serde(flatten)]
    pub port: Port,
    /// Whether its contract is loaded, at the version the port names.
    pub contract_status: ContractStatus,
    /// The loaded contract's version.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub contract_version: Option<String>,
    /// Its tables (callers see only those they can load).
    pub tables: Vec<String>,
}

/// Loaded products.
#[derive(Debug, Clone, Default)]
pub struct Products {
    products: Vec<Product>,
}

impl Products {
    /// Load ODPS files: each file path as given, and `*.odps.{yaml,yml}` under directories.
    pub fn load(paths: &[PathBuf]) -> Result<Self> {
        let files = crate::files::collect(paths, "product", &[".odps.yaml", ".odps.yml"])?;
        let mut products = Vec::new();
        let mut ids = HashSet::new();
        for f in files {
            let text = std::fs::read_to_string(&f)
                .map_err(|e| Error::Config(format!("{}: {e}", f.display())))?;
            let p: Product = serde_saphyr::from_str(&text)
                .map_err(|e| Error::Config(format!("{}: {e}", f.display())))?;
            if p.kind != "DataProduct" {
                return Err(Error::Config(format!(
                    "{}: kind is {:?}, not DataProduct",
                    f.display(),
                    p.kind
                )));
            }
            for u in p.alert_urls() {
                // Webhook URLs often carry a secret: errors name the file and the reason only.
                let url = url::Url::parse(u).map_err(|e| {
                    Error::Config(format!(
                        "{}: an observability url is invalid: {e}",
                        f.display()
                    ))
                })?;
                crate::config::require_secure(&url, "observability")
                    .map_err(|e| Error::Config(format!("{}: {e}", f.display())))?;
            }
            if !ids.insert(p.id.clone()) {
                return Err(Error::Config(format!(
                    "{}: product {} is defined twice",
                    f.display(),
                    p.id
                )));
            }
            products.push(p);
        }
        Ok(Self { products })
    }

    /// All products.
    pub fn all(&self) -> &[Product] {
        &self.products
    }

    /// One product by id.
    pub fn get(&self, id: &str) -> Option<&Product> {
        self.products.iter().find(|p| p.id == id)
    }

    /// Products whose output ports offer `table` (`ns.table`).
    pub fn offering<'a>(&'a self, table: &str, contracts: &Contracts) -> Vec<&'a Product> {
        self.products
            .iter()
            .filter(|p| p.tables(contracts).iter().any(|t| t == table))
            .collect()
    }

    /// Whether none are loaded.
    pub fn is_empty(&self) -> bool {
        self.products.is_empty()
    }
}
