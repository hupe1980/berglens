//! Where file bytes come from.
//!
//! [`PlanStorage`] routes each location:
//!
//! - `http(s)://…` (a pre-signed URL in a server plan) → ranged `GET`, `https` only except loopback;
//! - otherwise → the storage credential with the longest matching prefix, then the table's own
//!   configuration.
//!
//! For a *locked-down* table — one with read restrictions or server-side planning — no ambient
//! credential may be used: no environment variables, no config files, no instance metadata, no
//! assume-role. A file that nothing the catalog returned covers is refused.

use std::collections::HashMap;
use std::ops::Range;
use std::sync::Arc;

use async_trait::async_trait;
use bytes::Bytes;
use futures::stream::BoxStream;
use iceberg::io::{
    FileIO, FileIOBuilder, FileMetadata, FileRead, FileWrite, InputFile, OutputFile, Storage,
    StorageConfig, StorageFactory,
};
use iceberg::{Error as IcebergError, ErrorKind};
use iceberg_storage_opendal::OpenDalResolvingStorageFactory;
use serde::{Deserialize, Serialize};

use crate::catalog::wire::StorageCredential;
use crate::secret::display_location;

/// Keys that would let opendal reach for ambient credentials.
const AMBIENT_OFF: &[(&str, &str)] = &[
    ("s3.disable-config-load", "true"),
    ("s3.disable-ec2-metadata", "true"),
];
/// Keys that must not survive in a locked-down configuration.
const AMBIENT_KEYS: &[&str] = &[
    "client.assume-role.arn",
    "client.assume-role.external-id",
    "client.assume-role.session-name",
];
/// Properties that carry a credential by themselves.
const CREDENTIAL_KEYS: &[&str] = &[
    "s3.access-key-id",
    "s3.session-token",
    "gcs.oauth2.token",
    "adls.sas-token",
    "adls.account-key",
];

/// Build the `FileIO` for one table read.
///
/// `allow_local` permits `file://` and scheme-less locations; berglens turns it on only when
/// the catalog itself is on a loopback address (a development setup). Otherwise a catalog could
/// point berglens at files on its own host.
pub fn file_io(
    base: &HashMap<String, String>,
    credentials: &[StorageCredential],
    locked_down: bool,
    allow_local: bool,
    aliases: HashMap<String, String>,
    http: reqwest::Client,
) -> FileIO {
    let factory = PlanStorageFactory {
        aliases,
        base: base.clone(),
        routes: credentials
            .iter()
            .map(|c| (c.prefix.clone(), c.config.clone()))
            .collect(),
        locked_down,
        allow_local,
        http: HttpClient(http),
    };
    FileIOBuilder::new(Arc::new(factory)).build()
}

#[derive(Clone, Default)]
struct HttpClient(reqwest::Client);

impl std::fmt::Debug for HttpClient {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str("HttpClient")
    }
}

/// Factory for [`PlanStorage`].
#[derive(Clone, Serialize, Deserialize)]
pub struct PlanStorageFactory {
    /// Original location → pre-signed URL.
    aliases: HashMap<String, String>,
    base: HashMap<String, String>,
    routes: Vec<(String, HashMap<String, String>)>,
    locked_down: bool,
    allow_local: bool,
    #[serde(skip)]
    http: HttpClient,
}

impl std::fmt::Debug for PlanStorageFactory {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("PlanStorageFactory")
            .field(
                "prefixes",
                &self.routes.iter().map(|r| &r.0).collect::<Vec<_>>(),
            )
            .field("locked_down", &self.locked_down)
            .finish()
    }
}

#[typetag::serde(name = "berglens-plan")]
impl StorageFactory for PlanStorageFactory {
    fn build(&self, _config: &StorageConfig) -> iceberg::Result<Arc<dyn Storage>> {
        Ok(Arc::new(PlanStorage {
            factory: self.clone(),
            resolved: Default::default(),
        }))
    }
}

/// A storage that routes each location as described in the module docs.
#[derive(Serialize, Deserialize)]
pub struct PlanStorage {
    factory: PlanStorageFactory,
    #[serde(skip)]
    resolved: std::sync::Mutex<HashMap<usize, Arc<dyn Storage>>>,
}

impl std::fmt::Debug for PlanStorage {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        self.factory.fmt(f)
    }
}

fn err(msg: String) -> IcebergError {
    IcebergError::new(ErrorKind::DataInvalid, msg)
}

/// Whether `prefix` covers `location`: equal, or followed by a path separator.
fn covers(prefix: &str, location: &str) -> bool {
    location.starts_with(prefix)
        && (prefix.ends_with('/')
            || location.len() == prefix.len()
            || location.as_bytes()[prefix.len()] == b'/')
}

impl PlanStorage {
    /// Route a non-HTTP location to an opendal storage with the right properties.
    fn route(&self, path: &str) -> iceberg::Result<Arc<dyn Storage>> {
        let f = &self.factory;
        let local = path.starts_with("file:")
            || path.starts_with('/')
            || path.starts_with("memory:")
            || !path.contains("://");
        if local && !f.allow_local {
            return Err(err(format!(
                "refusing local file location {} from a remote catalog",
                display_location(path)
            )));
        }
        let best = f
            .routes
            .iter()
            .enumerate()
            .filter(|(_, (p, _))| covers(p, path))
            .max_by_key(|(_, (p, _))| p.len());
        let key = best.map(|(i, _)| i + 1).unwrap_or(0);
        if let Some(s) = self.resolved.lock().unwrap().get(&key) {
            return Ok(s.clone());
        }
        let mut props = f.base.clone();
        match best {
            Some((_, (_, cfg))) => props.extend(cfg.clone()),
            None if f.locked_down && !CREDENTIAL_KEYS.iter().any(|k| f.base.contains_key(*k)) => {
                return Err(err(format!(
                    "no credential returned by the catalog covers {}; berglens will not read it with ambient credentials",
                    display_location(path)
                )));
            }
            None => {}
        }
        if f.locked_down {
            for k in AMBIENT_KEYS {
                props.remove(*k);
            }
            for (k, v) in AMBIENT_OFF {
                props.insert((*k).to_string(), (*v).to_string());
            }
        }
        let storage =
            OpenDalResolvingStorageFactory::new().build(&StorageConfig::from_props(props))?;
        self.resolved.lock().unwrap().insert(key, storage.clone());
        Ok(storage)
    }

    fn http_url(&self, path: &str) -> iceberg::Result<Option<url::Url>> {
        let path = self
            .factory
            .aliases
            .get(path)
            .map(String::as_str)
            .unwrap_or(path);
        if !(path.starts_with("http://") || path.starts_with("https://")) {
            return Ok(None);
        }
        let u = url::Url::parse(path)
            .map_err(|e| err(format!("bad file URL {}: {e}", display_location(path))))?;
        if u.scheme() == "http" && !crate::config::is_loopback(&u) {
            return Err(err(format!(
                "refusing plain-http file URL {}",
                display_location(path)
            )));
        }
        Ok(Some(u))
    }

    fn read_only() -> IcebergError {
        IcebergError::new(ErrorKind::FeatureUnsupported, "berglens is read-only")
    }
}

#[typetag::serde(name = "berglens-plan-storage")]
#[async_trait]
impl Storage for PlanStorage {
    async fn exists(&self, path: &str) -> iceberg::Result<bool> {
        match self.http_url(path)? {
            Some(_) => Ok(self.metadata(path).await.is_ok()),
            None => self.route(path)?.exists(path).await,
        }
    }

    async fn metadata(&self, path: &str) -> iceberg::Result<FileMetadata> {
        match self.http_url(path)? {
            Some(u) => {
                // A pre-signed GET URL usually rejects HEAD; ask for one byte and read the total.
                let resp = self
                    .factory
                    .http
                    .0
                    .get(u)
                    .header("Range", "bytes=0-0")
                    .send()
                    .await
                    .map_err(|e| {
                        err(format!(
                            "reading {}: {}",
                            display_location(path),
                            crate::catalog::without_url(&e)
                        ))
                    })?;
                let total = resp
                    .headers()
                    .get("content-range")
                    .and_then(|v| v.to_str().ok())
                    .and_then(|v| v.rsplit('/').next())
                    .and_then(|v| v.parse().ok())
                    .or(resp.content_length())
                    .ok_or_else(|| err(format!("{} has no size", display_location(path))))?;
                Ok(FileMetadata { size: total })
            }
            None => self.route(path)?.metadata(path).await,
        }
    }

    async fn read(&self, path: &str) -> iceberg::Result<Bytes> {
        match self.http_url(path)? {
            Some(u) => {
                HttpRead {
                    http: self.factory.http.0.clone(),
                    url: u,
                }
                .get(None)
                .await
            }
            None => self.route(path)?.read(path).await,
        }
    }

    async fn reader(&self, path: &str) -> iceberg::Result<Box<dyn FileRead>> {
        match self.http_url(path)? {
            Some(u) => Ok(Box::new(HttpRead {
                http: self.factory.http.0.clone(),
                url: u,
            })),
            None => self.route(path)?.reader(path).await,
        }
    }

    async fn write(&self, _path: &str, _bs: Bytes) -> iceberg::Result<()> {
        Err(Self::read_only())
    }

    async fn writer(&self, _path: &str) -> iceberg::Result<Box<dyn FileWrite>> {
        Err(Self::read_only())
    }

    async fn delete(&self, _path: &str) -> iceberg::Result<()> {
        Err(Self::read_only())
    }

    async fn delete_prefix(&self, _path: &str) -> iceberg::Result<()> {
        Err(Self::read_only())
    }

    async fn delete_stream(&self, _paths: BoxStream<'static, String>) -> iceberg::Result<()> {
        Err(Self::read_only())
    }

    fn new_input(&self, path: &str) -> iceberg::Result<InputFile> {
        self.http_url(path)?;
        Ok(InputFile::new(
            Arc::new(PlanStorage {
                factory: self.factory.clone(),
                resolved: Default::default(),
            }),
            path.to_string(),
        ))
    }

    fn new_output(&self, _path: &str) -> iceberg::Result<OutputFile> {
        Err(Self::read_only())
    }
}

/// Ranged reads from an HTTP(S) URL.
struct HttpRead {
    http: reqwest::Client,
    url: url::Url,
}

impl HttpRead {
    async fn get(&self, range: Option<Range<u64>>) -> iceberg::Result<Bytes> {
        let shown = display_location(self.url.as_str());
        let mut req = self.http.get(self.url.clone());
        if let Some(r) = &range {
            if r.is_empty() {
                return Ok(Bytes::new());
            }
            req = req.header("Range", format!("bytes={}-{}", r.start, r.end - 1));
        }
        let resp = req.send().await.map_err(|e| {
            err(format!(
                "reading {shown}: {}",
                crate::catalog::without_url(&e)
            ))
        })?;
        let status = resp.status();
        if !status.is_success() {
            return Err(err(format!(
                "reading {shown}: the server answered {status}"
            )));
        }
        let ranged = status == reqwest::StatusCode::PARTIAL_CONTENT;
        let body = resp.bytes().await.map_err(|e| {
            err(format!(
                "reading {shown}: {}",
                crate::catalog::without_url(&e)
            ))
        })?;
        match range {
            // A server that ignores Range sends the whole object; slice it.
            Some(r) if !ranged => {
                let (s, e) = (r.start as usize, (r.end as usize).min(body.len()));
                if s > e {
                    return Err(err(format!("reading {shown}: range beyond end of file")));
                }
                Ok(body.slice(s..e))
            }
            _ => Ok(body),
        }
    }
}

#[async_trait]
impl FileRead for HttpRead {
    async fn read(&self, range: Range<u64>) -> iceberg::Result<Bytes> {
        self.get(Some(range)).await
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn prefix_match_respects_path_boundaries() {
        assert!(covers("s3://b/t", "s3://b/t/data/f.parquet"));
        assert!(covers("s3://b/t/", "s3://b/t/data/f.parquet"));
        assert!(!covers("s3://b/t", "s3://b/t2/data/f.parquet"));
    }

    #[tokio::test]
    async fn locked_down_refuses_uncovered_and_plain_http() {
        let io = file_io(
            &HashMap::new(),
            &[],
            true,
            false,
            HashMap::new(),
            reqwest::Client::new(),
        );
        assert!(
            io.new_input("file:///etc/passwd")
                .unwrap()
                .read()
                .await
                .is_err()
        );
        let e = io
            .new_input("s3://bucket/t/data/f.parquet?sig=1")
            .unwrap()
            .read()
            .await
            .unwrap_err();
        assert!(e.to_string().contains("no credential"), "{e}");
        assert!(!e.to_string().contains("sig=1"));
        assert!(
            io.new_input("http://169.254.169.254/latest/meta-data")
                .is_err()
        );
    }
}
