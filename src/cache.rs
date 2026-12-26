//! What outlives a request: immutable file bytes, parsed table metadata, and the catalog's
//! configuration for a minute.
//!
//! Only things that cannot decide *who may see what* are kept. Restrictions, storage
//! credentials, server plans and rows are fetched for every statement and dropped with it; the
//! catalog is asked for each table every time, so a revoked grant takes effect at once.
//!
//! - **File bytes** ([`FileCache`]): manifest lists, manifests and Parquet footers. Iceberg never
//!   rewrites a file, so they cannot go stale. Entries belong to the catalog credential that
//!   read them: another caller never gets bytes this caller fetched.
//! - **Table metadata**: the parsed form of a metadata document, reused only when the catalog
//!   sends the very same document again.
//! - **Catalog configuration** (`/v1/config`): per credential, for [`CONFIG_TTL`].

use std::sync::Arc;
use std::time::Duration;

use bytes::Bytes;
use iceberg::spec::TableMetadata;
use sha2::{Digest, Sha256};

use crate::catalog::CatalogConfig;
use crate::identity::CatalogCredential;

/// How long a catalog's configuration is reused.
pub const CONFIG_TTL: Duration = Duration::from_secs(60);
/// Memory for one scan's own footers when nothing is shared between requests.
const SCAN_BYTES: u64 = 32 * 1024 * 1024;
/// Parsed metadata takes about this many times the space of its JSON text.
const PARSED_FACTOR: usize = 3;

/// Which credential an entry belongs to: a digest, so the cache holds no token.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub struct Principal([u8; 32]);

impl Principal {
    /// The owner of everything `credential` reads.
    pub fn of(credential: &CatalogCredential) -> Self {
        let mut h = Sha256::new();
        match &credential.token {
            Some(t) => {
                h.update([1]);
                h.update(t.expose());
            }
            None => h.update([0]),
        }
        Self(h.finalize().into())
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Hash)]
enum Key {
    /// A whole file, or a byte range of it.
    File(Principal, String, Option<(u64, u64)>),
    /// A table's metadata document, by its catalog path.
    Metadata(String),
}

#[derive(Clone)]
enum Value {
    File(Bytes),
    Metadata(Arc<str>, Arc<TableMetadata>),
}

fn weight(k: &Key, v: &Value) -> u32 {
    let k = match k {
        Key::File(_, p, _) | Key::Metadata(p) => p.len() + 96,
    };
    let v = match v {
        Value::File(b) => b.len(),
        Value::Metadata(raw, _) => raw.len() * (1 + PARSED_FACTOR),
    };
    u32::try_from(k + v).unwrap_or(u32::MAX)
}

/// Shared by every request of a [`crate::session::Lens`]; bounded by `catalog.cache`.
#[derive(Clone)]
pub struct Cache {
    entries: Option<moka::future::Cache<Key, Value>>,
    configs: moka::future::Cache<Principal, Arc<CatalogConfig>>,
}

impl std::fmt::Debug for Cache {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str("Cache")
    }
}

fn bounded(bytes: u64) -> moka::future::Cache<Key, Value> {
    moka::future::Cache::builder()
        .max_capacity(bytes)
        .weigher(weight)
        .build()
}

impl Cache {
    /// A cache of at most `bytes`; 0 keeps nothing between requests.
    pub fn new(bytes: u64) -> Self {
        Self {
            entries: (bytes > 0).then(|| bounded(bytes)),
            configs: moka::future::Cache::builder()
                .max_capacity(if bytes > 0 { 10_000 } else { 0 })
                .time_to_live(CONFIG_TTL)
                .build(),
        }
    }

    /// The configuration `principal` got from the catalog in the last [`CONFIG_TTL`].
    pub async fn config(&self, principal: &Principal) -> Option<Arc<CatalogConfig>> {
        self.configs.get(principal).await
    }

    /// Remember a configuration.
    pub async fn put_config(&self, principal: Principal, c: Arc<CatalogConfig>) {
        self.configs.insert(principal, c).await;
    }

    /// The parsed form of `raw`: the previous one when the catalog sent the same document for
    /// `path` before.
    pub async fn metadata(
        &self,
        path: &str,
        raw: &str,
    ) -> std::result::Result<Arc<TableMetadata>, serde_json::Error> {
        let Some(c) = &self.entries else {
            return serde_json::from_str(raw).map(Arc::new);
        };
        let key = Key::Metadata(path.to_string());
        if let Some(Value::Metadata(seen, parsed)) = c.get(&key).await
            && *seen == *raw
        {
            return Ok(parsed);
        }
        let parsed: Arc<TableMetadata> = Arc::new(serde_json::from_str(raw)?);
        c.insert(key, Value::Metadata(raw.into(), parsed.clone()))
            .await;
        Ok(parsed)
    }

    /// The files `principal` may reuse from earlier requests.
    pub fn files(&self, principal: Principal) -> FileCache {
        match &self.entries {
            Some(c) => FileCache {
                entries: c.clone(),
                principal,
            },
            None => FileCache::for_one_scan(),
        }
    }
}

/// Metadata files and Parquet footers, for one principal or one scan.
#[derive(Clone)]
pub struct FileCache {
    entries: moka::future::Cache<Key, Value>,
    principal: Principal,
}

impl FileCache {
    /// Nothing shared: only the partitions of one scan reuse each other's footers.
    pub fn for_one_scan() -> Self {
        Self {
            entries: bounded(SCAN_BYTES),
            principal: Principal([0; 32]),
        }
    }

    /// The bytes at `path` (all of it, or `range`), read with `read` when absent. `keep` decides
    /// whether a read is worth keeping. Concurrent readers of one entry share one read.
    pub(crate) async fn get_or_read<F>(
        &self,
        path: &str,
        range: Option<(u64, u64)>,
        read: F,
        keep: impl FnOnce(&Bytes) -> bool,
    ) -> iceberg::Result<Bytes>
    where
        F: Future<Output = iceberg::Result<Bytes>>,
    {
        let key = Key::File(self.principal, path.to_string(), range);
        // Taken by the caller that reads; `own` is its answer when the entry is not kept.
        let mut read = Some(read);
        let mut own = None;
        let cached = self
            .entries
            .optionally_get_with(key, async {
                match read.take()?.await {
                    Ok(b) if keep(&b) => Some(Value::File(b)),
                    other => {
                        own = Some(other);
                        None
                    }
                }
            })
            .await;
        match (cached, own, read) {
            (Some(Value::File(b)), _, _) => Ok(b),
            (_, Some(answer), _) => answer,
            // Waited for a read that failed or was not kept.
            (_, _, Some(read)) => read.await,
            _ => Err(iceberg::Error::new(
                iceberg::ErrorKind::Unexpected,
                "file cache returned another kind of entry",
            )),
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::config::IdentityMode;
    use crate::secret::Secret;

    fn who(token: Option<&str>) -> Principal {
        Principal::of(&CatalogCredential {
            token: token.map(Secret::new),
            mode: IdentityMode::Direct,
            subject: None,
            scopes: vec![],
        })
    }

    async fn read(c: &FileCache, content: &'static str, keep: bool) -> Bytes {
        c.get_or_read(
            "s3://b/m.avro",
            None,
            async { Ok(Bytes::from_static(content.as_bytes())) },
            |_| keep,
        )
        .await
        .unwrap()
    }

    #[tokio::test]
    async fn files_belong_to_the_credential_that_read_them() {
        let c = Cache::new(1 << 20);
        assert_eq!(read(&c.files(who(Some("a"))), "one", true).await, "one");
        assert_eq!(read(&c.files(who(Some("a"))), "two", true).await, "one");
        assert_eq!(read(&c.files(who(Some("b"))), "two", true).await, "two");
        assert_eq!(read(&c.files(who(None)), "three", true).await, "three");
    }

    #[tokio::test]
    async fn only_what_is_worth_keeping_is_kept_and_zero_keeps_nothing() {
        let c = Cache::new(1 << 20);
        let f = c.files(who(None));
        assert_eq!(read(&f, "one", false).await, "one");
        assert_eq!(read(&f, "two", false).await, "two");
        let off = Cache::new(0);
        assert_eq!(read(&off.files(who(None)), "one", true).await, "one");
        assert_eq!(read(&off.files(who(None)), "two", true).await, "two");
    }

    #[tokio::test]
    async fn concurrent_reads_that_are_not_kept_or_fail_each_get_their_own_answer() {
        let c = Cache::new(1 << 20);
        let f = c.files(who(None));
        let slow = |n: &'static str, answer: iceberg::Result<Bytes>| {
            let f = f.clone();
            async move {
                let read = async {
                    tokio::time::sleep(std::time::Duration::from_millis(20)).await;
                    answer
                };
                f.get_or_read(n, None, read, |_| false).await
            }
        };
        let bytes = || Ok(Bytes::from_static(b"x"));
        let (a, b, c) = tokio::join!(
            slow("dv", bytes()),
            slow("dv", bytes()),
            slow("dv", bytes())
        );
        assert_eq!(
            (a.unwrap(), b.unwrap(), c.unwrap()),
            ("x".into(), "x".into(), "x".into())
        );
        let denied = || {
            Err(iceberg::Error::new(
                iceberg::ErrorKind::Unexpected,
                "denied",
            ))
        };
        let (a, b) = tokio::join!(slow("no", denied()), slow("no", denied()));
        for e in [a.unwrap_err(), b.unwrap_err()] {
            assert_eq!(e.message(), "denied");
        }
    }

    #[tokio::test]
    async fn stays_within_its_limit() {
        let c = Cache::new(10_000);
        let f = c.files(who(None));
        for i in 0..100 {
            f.get_or_read(
                &format!("s3://b/{i}"),
                None,
                async { Ok(Bytes::from(vec![0u8; 1000])) },
                |_| true,
            )
            .await
            .unwrap();
        }
        f.entries.run_pending_tasks().await;
        assert!(f.entries.weighted_size() <= 10_000);
    }
}
