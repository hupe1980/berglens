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
//!
//! Manifests and the end of data files (footer and page index) pass through a [`FileCache`].

use std::collections::HashMap;
use std::ops::Range;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Mutex};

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

use crate::cache::FileCache;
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

/// How the files of one table read may be reached.
#[derive(Default)]
pub struct Access {
    /// Catalog defaults, table configuration, catalog overrides.
    pub base: HashMap<String, String>,
    /// Credentials the catalog returned, each for a location prefix.
    pub credentials: Vec<StorageCredential>,
    /// Use nothing but what the catalog returned.
    pub locked_down: bool,
    /// Permit `file://` and scheme-less locations; berglens turns it on only when the catalog
    /// itself is on a loopback address (a development setup). Otherwise a catalog could point
    /// berglens at files on its own host.
    pub allow_local: bool,
    /// Original location → pre-signed URL.
    pub aliases: HashMap<String, String>,
    /// For pre-signed URLs.
    pub http: reqwest::Client,
    /// Metadata files and footers already read; `None` shares them within this read only.
    pub files: Option<FileCache>,
}

/// The `FileIO` for one table read, and the number of data and delete file bytes it has fetched.
pub fn file_io(access: Access) -> (FileIO, Arc<AtomicU64>) {
    let fetched = Arc::new(AtomicU64::new(0));
    let shared = Shared {
        files: access.files.clone().unwrap_or_else(FileCache::for_one_scan),
        access,
        resolved: Default::default(),
        fetched: fetched.clone(),
    };
    let factory = PlanStorageFactory {
        shared: Arc::new(shared),
    };
    (FileIOBuilder::new(Arc::new(factory)).build(), fetched)
}

/// Everything the readers of one table read have in common.
struct Shared {
    access: Access,
    files: FileCache,
    /// One client per credential (index into `credentials`, or none).
    resolved: Mutex<HashMap<Option<usize>, Arc<dyn Storage>>>,
    fetched: Arc<AtomicU64>,
}

impl Default for Shared {
    /// What a deserialised storage gets: credentials are never serialised, so it reads nothing.
    fn default() -> Self {
        Self {
            access: Access {
                locked_down: true,
                ..Default::default()
            },
            files: FileCache::for_one_scan(),
            resolved: Default::default(),
            fetched: Default::default(),
        }
    }
}

/// Factory for [`PlanStorage`].
#[derive(Clone, Serialize, Deserialize)]
pub struct PlanStorageFactory {
    #[serde(skip)]
    shared: Arc<Shared>,
}

impl std::fmt::Debug for PlanStorageFactory {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        let prefixes: Vec<_> = self
            .shared
            .access
            .credentials
            .iter()
            .map(|c| &c.prefix)
            .collect();
        f.debug_struct("PlanStorageFactory")
            .field("prefixes", &prefixes)
            .field("locked_down", &self.shared.access.locked_down)
            .finish()
    }
}

#[typetag::serde(name = "berglens-plan")]
impl StorageFactory for PlanStorageFactory {
    fn build(&self, _config: &StorageConfig) -> iceberg::Result<Arc<dyn Storage>> {
        Ok(Arc::new(PlanStorage(self.clone())))
    }
}

/// A storage that routes each location as described in the module docs.
#[derive(Clone, Serialize, Deserialize)]
pub struct PlanStorage(PlanStorageFactory);

impl std::fmt::Debug for PlanStorage {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        self.0.fmt(f)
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
    fn shared(&self) -> &Arc<Shared> {
        &self.0.shared
    }

    /// Route a non-HTTP location to an opendal storage with the right properties.
    fn route(&self, path: &str) -> iceberg::Result<Arc<dyn Storage>> {
        let a = &self.shared().access;
        let local = path.starts_with("file:")
            || path.starts_with('/')
            || path.starts_with("memory:")
            || !path.contains("://");
        if local && !a.allow_local {
            return Err(err(format!(
                "refusing local file location {} from a remote catalog",
                display_location(path)
            )));
        }
        let best = a
            .credentials
            .iter()
            .enumerate()
            .filter(|(_, c)| covers(&c.prefix, path))
            .max_by_key(|(_, c)| c.prefix.len());
        let key = best.map(|(i, _)| i);
        if let Some(s) = self.shared().resolved.lock().unwrap().get(&key) {
            return Ok(s.clone());
        }
        let mut props = a.base.clone();
        match best {
            Some((_, c)) => props.extend(c.config.clone()),
            None if a.locked_down && !CREDENTIAL_KEYS.iter().any(|k| a.base.contains_key(*k)) => {
                return Err(err(format!(
                    "no credential returned by the catalog covers {}; berglens will not read it with ambient credentials",
                    display_location(path)
                )));
            }
            None => {}
        }
        if a.locked_down {
            for k in AMBIENT_KEYS {
                props.remove(*k);
            }
            for (k, v) in AMBIENT_OFF {
                props.insert((*k).to_string(), (*v).to_string());
            }
        }
        let storage =
            OpenDalResolvingStorageFactory::new().build(&StorageConfig::from_props(props))?;
        self.shared()
            .resolved
            .lock()
            .unwrap()
            .insert(key, storage.clone());
        Ok(storage)
    }

    /// The ranged HTTP reader for a pre-signed location; `None` for any other location.
    fn http(&self, path: &str) -> iceberg::Result<Option<HttpRead>> {
        let a = &self.shared().access;
        let path = a.aliases.get(path).map(String::as_str).unwrap_or(path);
        if !(path.starts_with("http://") || path.starts_with("https://")) {
            return Ok(None);
        }
        let url = url::Url::parse(path)
            .map_err(|e| err(format!("bad file URL {}: {e}", display_location(path))))?;
        if url.scheme() == "http" && !(a.allow_local && crate::config::is_loopback(&url)) {
            return Err(err(format!(
                "refusing plain-http file URL {}",
                display_location(path)
            )));
        }
        Ok(Some(HttpRead {
            http: a.http.clone(),
            url,
        }))
    }

    fn read_only() -> IcebergError {
        IcebergError::new(ErrorKind::FeatureUnsupported, "berglens is read-only")
    }
}

#[typetag::serde(name = "berglens-plan-storage")]
#[async_trait]
impl Storage for PlanStorage {
    async fn exists(&self, path: &str) -> iceberg::Result<bool> {
        match self.http(path)? {
            Some(h) => Ok(h.size().await.is_ok()),
            None => self.route(path)?.exists(path).await,
        }
    }

    async fn metadata(&self, path: &str) -> iceberg::Result<FileMetadata> {
        match self.http(path)? {
            Some(h) => Ok(FileMetadata {
                size: h.size().await?,
            }),
            None => self.route(path)?.metadata(path).await,
        }
    }

    /// A whole file: only manifest lists and manifests are read this way.
    async fn read(&self, path: &str) -> iceberg::Result<Bytes> {
        let read = async {
            match self.http(path)? {
                Some(h) => h.get(None).await,
                None => self.route(path)?.read(path).await,
            }
        };
        self.shared()
            .files
            .get_or_read(path, None, read, |_| true)
            .await
    }

    async fn reader(&self, path: &str) -> iceberg::Result<Box<dyn FileRead>> {
        let inner: Box<dyn FileRead> = match self.http(path)? {
            Some(h) => Box::new(h),
            None => self.route(path)?.reader(path).await?,
        };
        Ok(Box::new(DataFile {
            inner,
            path: path.to_string(),
            shared: self.shared().clone(),
            footer: Mutex::new(None),
        }))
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
        self.http(path)?;
        Ok(InputFile::new(Arc::new(self.clone()), path.to_string()))
    }

    fn new_output(&self, _path: &str) -> iceberg::Result<OutputFile> {
        Err(Self::read_only())
    }
}

/// Where a Parquet file's metadata lies, learnt from its last bytes.
#[derive(Clone, Copy)]
struct Footer {
    /// First byte of the read that ended at the end of the file.
    tail: u64,
    /// First byte of the file metadata; the page index ends here (in a file without one, the last
    /// column chunk does: kept like the index, within the same limit).
    metadata: u64,
}

impl Footer {
    /// `tail` starts at `start` and, for a Parquet file, ends with the metadata length and `PAR1`.
    fn parse(start: u64, tail: &Bytes) -> Option<Self> {
        let rest = tail.strip_suffix(b"PAR1")?;
        let len = u32::from_le_bytes(rest.last_chunk::<4>().copied()?);
        Some(Self {
            tail: start,
            metadata: (start + rest.len() as u64).checked_sub(4 + u64::from(len))?,
        })
    }
}

/// A data or delete file, its footer and page index read through the cache.
struct DataFile {
    inner: Box<dyn FileRead>,
    path: String,
    shared: Arc<Shared>,
    footer: Mutex<Option<Footer>>,
}

#[async_trait]
impl FileRead for DataFile {
    async fn read(&self, range: Range<u64>) -> iceberg::Result<Bytes> {
        let footer = *self.footer.lock().unwrap();
        let read = async {
            let b = self.inner.read(range.clone()).await?;
            self.shared
                .fetched
                .fetch_add(b.len() as u64, Ordering::Relaxed);
            Ok(b)
        };
        let metadata = match footer {
            // The reader starts with the end of the file; anything else is not kept.
            None => true,
            Some(f) => range.end == f.tail || range.end == f.metadata,
        };
        if !metadata {
            return read.await;
        }
        let key = Some((range.start, range.end));
        let b = self
            .shared
            .files
            .get_or_read(&self.path, key, read, |b| {
                footer.is_some() || Footer::parse(range.start, b).is_some()
            })
            .await?;
        if footer.is_none() {
            *self.footer.lock().unwrap() = Footer::parse(range.start, &b);
        }
        Ok(b)
    }
}

/// Ranged reads from an HTTP(S) URL.
struct HttpRead {
    http: reqwest::Client,
    url: url::Url,
}

impl HttpRead {
    /// The file's size. A pre-signed GET URL usually rejects HEAD, so this asks for one byte.
    async fn size(&self) -> iceberg::Result<u64> {
        let shown = display_location(self.url.as_str());
        let resp = self
            .http
            .get(self.url.clone())
            .header("Range", "bytes=0-0")
            .send()
            .await
            .map_err(|e| {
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
        let total = if status == reqwest::StatusCode::PARTIAL_CONTENT {
            resp.headers()
                .get("content-range")
                .and_then(|v| v.to_str().ok())
                .and_then(|v| v.rsplit('/').next())
                .and_then(|v| v.parse().ok())
        } else {
            resp.content_length()
        };
        total.ok_or_else(|| err(format!("{shown} has no size")))
    }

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

    #[test]
    fn a_footer_is_recognised_by_its_magic() {
        let mut tail = vec![0u8; 92];
        tail.extend(40u32.to_le_bytes());
        tail.extend(b"PAR1");
        let f = Footer::parse(1000, &tail.clone().into()).unwrap();
        assert_eq!((f.tail, f.metadata), (1000, 1000 + 100 - 8 - 40));
        tail.push(0);
        assert!(Footer::parse(1000, &tail.into()).is_none());
        assert!(Footer::parse(0, &Bytes::from_static(b"PAR1")).is_none());
    }

    #[tokio::test]
    async fn locked_down_refuses_uncovered_and_plain_http() {
        let (io, _) = file_io(Access {
            locked_down: true,
            ..Default::default()
        });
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
        // This host is reachable over plain http only when the catalog runs on it too.
        let on_this_host = "http://127.0.0.1:1/x";
        assert!(io.new_input(on_this_host).is_err());
        let (io, _) = file_io(Access {
            allow_local: true,
            ..Default::default()
        });
        assert!(io.new_input(on_this_host).is_ok());
    }
}
