//! Who the catalog sees: three explicit modes.
//!
//! - `direct`: the caller presents a token *for the catalog*; it is forwarded unchanged and the
//!   catalog decides.
//! - `exchange`: the caller presents a token *for berglens*. It is validated (issuer, audience,
//!   expiry, signature with an asymmetric key the issuer publishes) and exchanged (RFC 8693) for a
//!   token addressed to the catalog. The inbound token never leaves berglens.
//! - `service`: one configured credential (a static token or OAuth2 client credentials).

use std::collections::HashMap;
use std::sync::Arc;
use std::time::{Duration, Instant};

use jsonwebtoken::jwk::JwkSet;
use jsonwebtoken::{Algorithm, DecodingKey, Validation};
use serde::Deserialize;
use sha2::{Digest, Sha256};
use tokio::sync::{Mutex, OnceCell, RwLock};

use crate::config::{Config, IdentityMode, require_secure};
use crate::error::{Error, Result};
use crate::secret::Secret;
use crate::trace::Correlation;

/// The credential used against the catalog for one request.
#[derive(Debug, Clone)]
pub struct CatalogCredential {
    /// Bearer token; `None` for a catalog without authentication.
    pub token: Option<Secret>,
    /// How it was obtained.
    pub mode: IdentityMode,
    /// The caller's subject, for display (exchange mode).
    pub subject: Option<String>,
    /// Scopes of the inbound token (exchange mode).
    pub scopes: Vec<String>,
}

/// Algorithms an inbound token may be signed with. No `none`, no HMAC: an HMAC verifies with
/// the key it signs with, so accepting one against a published key makes that key a secret
/// anyone can forge with.
const ALLOWED: &[Algorithm] = &[
    Algorithm::RS256,
    Algorithm::RS384,
    Algorithm::RS512,
    Algorithm::PS256,
    Algorithm::PS384,
    Algorithm::PS512,
    Algorithm::ES256,
    Algorithm::ES384,
    Algorithm::EdDSA,
];

/// Resolves a request's credential.
pub struct Identity {
    mode: IdentityMode,
    http: reqwest::Client,
    static_token: Option<Secret>,
    issuer: Option<String>,
    audience: Option<String>,
    client_id: Option<String>,
    client_secret: Option<Secret>,
    token_url: Option<String>,
    exchange: crate::config::ExchangeSettings,
    /// The provider's endpoints; they do not change while berglens runs.
    discovery: OnceCell<Discovery>,
    /// The signing keys in use, readable while a refresh is under way.
    keys: RwLock<Option<Keys>>,
    /// When a refresh was last tried, successful or not. Its holder is the one refreshing.
    last_refresh: Mutex<Option<Instant>>,
    service_cache: Mutex<Option<(Secret, Instant)>>,
    /// Exchanged tokens by the digest of the inbound token.
    exchanged: moka::future::Cache<[u8; 32], (Secret, Instant)>,
}

#[derive(Clone)]
struct Keys {
    set: Arc<JwkSet>,
    fetched: Instant,
}

/// Signing keys are fetched again after this long, so a withdrawn key stops being accepted.
const KEYS_TTL: Duration = Duration::from_secs(600);
/// Refreshes, including failed ones, are at least this far apart.
const REFRESH_PAUSE: Duration = Duration::from_secs(30);
/// An exchanged token is reused at most this long (and never past the inbound token's expiry), so
/// access withdrawn at the identity provider ends soon after.
const EXCHANGE_TTL: Duration = Duration::from_secs(300);

#[derive(Deserialize)]
struct Discovery {
    issuer: String,
    jwks_uri: String,
    #[serde(default)]
    token_endpoint: Option<String>,
}

#[derive(Deserialize)]
struct TokenResponse {
    access_token: String,
    #[serde(default)]
    expires_in: Option<u64>,
}

impl TokenResponse {
    /// How long the token may be reused, leaving time for the request that carries it.
    fn usable_for(&self) -> Duration {
        Duration::from_secs(self.expires_in.unwrap_or(300).saturating_sub(30).max(1))
    }
}

#[derive(Deserialize)]
struct Claims {
    exp: u64,
    #[serde(default)]
    sub: Option<String>,
    #[serde(default)]
    scope: Option<String>,
    #[serde(default)]
    scp: Option<ScopeList>,
}

#[derive(Deserialize)]
#[serde(untagged)]
enum ScopeList {
    Text(String),
    List(Vec<String>),
}

impl Claims {
    fn scopes(&self) -> Vec<String> {
        let mut v: Vec<String> = self
            .scope
            .as_deref()
            .unwrap_or_default()
            .split_whitespace()
            .map(str::to_string)
            .collect();
        match &self.scp {
            Some(ScopeList::Text(t)) => v.extend(t.split_whitespace().map(str::to_string)),
            Some(ScopeList::List(l)) => v.extend(l.iter().cloned()),
            None => {}
        }
        v
    }
}

impl std::fmt::Debug for Identity {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("Identity")
            .field("mode", &self.mode)
            .finish_non_exhaustive()
    }
}

impl Identity {
    /// Build from configuration, checking the settings each mode needs.
    pub fn new(cfg: &Config) -> Result<Arc<Self>> {
        let id = &cfg.identity;
        let mode = cfg.identity_mode();
        let need = |v: &Option<String>, k: &str| {
            v.clone().ok_or_else(|| {
                Error::Config(format!(
                    "identity mode {} needs identity.{k}",
                    mode.as_str()
                ))
            })
        };
        for u in [&id.issuer, &id.token_url].into_iter().flatten() {
            let url = url::Url::parse(u).map_err(|e| Error::Config(format!("{u:?}: {e}")))?;
            require_secure(&url, "identity provider")?;
        }
        match mode {
            IdentityMode::Direct => {}
            IdentityMode::Exchange => {
                need(&id.issuer, "issuer")?;
                need(&id.audience, "audience")?;
                need(&id.client_id, "client_id")?;
                if id.client_secret.is_none() {
                    return Err(Error::Config(
                        "identity mode exchange needs a client secret (BERGLENS_CLIENT_SECRET or identity.client_secret_file)".into(),
                    ));
                }
            }
            IdentityMode::Service => {
                if id.token.is_none() && (id.client_id.is_none() || id.client_secret.is_none()) {
                    return Err(Error::Config(
                        "identity mode service needs BERGLENS_TOKEN, or identity.client_id with a client secret".into(),
                    ));
                }
                if id.token.is_none() && id.issuer.is_none() && id.token_url.is_none() {
                    return Err(Error::Config("identity mode service with client credentials needs identity.issuer or identity.token_url".into()));
                }
            }
        }
        let http = reqwest::Client::builder()
            .user_agent(concat!("berglens/", env!("CARGO_PKG_VERSION")))
            .redirect(reqwest::redirect::Policy::none())
            .timeout(Duration::from_secs(15))
            .build()
            .map_err(|e| Error::Config(format!("HTTP client: {e}")))?;
        Ok(Arc::new(Self {
            mode,
            http,
            static_token: id.token.clone(),
            issuer: id
                .issuer
                .clone()
                .map(|i| i.trim_end_matches('/').to_string()),
            audience: id.audience.clone(),
            client_id: id.client_id.clone(),
            client_secret: id.client_secret.clone(),
            token_url: id.token_url.clone(),
            exchange: id.exchange.clone(),
            discovery: OnceCell::new(),
            keys: RwLock::new(None),
            last_refresh: Mutex::new(None),
            service_cache: Mutex::new(None),
            exchanged: moka::future::Cache::builder()
                .max_capacity(10_000)
                .time_to_live(EXCHANGE_TTL)
                .build(),
        }))
    }

    /// The mode in force.
    pub fn mode(&self) -> IdentityMode {
        self.mode
    }

    fn credential(&self, token: Option<Secret>) -> CatalogCredential {
        CatalogCredential {
            token,
            mode: self.mode,
            subject: None,
            scopes: vec![],
        }
    }

    /// The credential for the CLI, which has no inbound request: the configured token.
    pub async fn for_cli(&self, corr: &Correlation) -> Result<CatalogCredential> {
        match self.mode {
            IdentityMode::Direct => Ok(self.credential(self.static_token.clone())),
            IdentityMode::Service => self.service(corr).await,
            IdentityMode::Exchange => match &self.static_token {
                Some(t) => self.exchange(t.expose(), corr).await,
                None => Err(Error::Unauthorized(
                    "exchange mode needs a token to exchange: set BERGLENS_TOKEN".into(),
                )),
            },
        }
    }

    /// The credential for an inbound request carrying `bearer`.
    pub async fn for_request(
        &self,
        bearer: Option<&str>,
        corr: &Correlation,
    ) -> Result<CatalogCredential> {
        match self.mode {
            IdentityMode::Direct => Ok(self.credential(bearer.map(Secret::new))),
            IdentityMode::Service => self.service(corr).await,
            IdentityMode::Exchange => {
                let t = bearer.ok_or_else(|| Error::Unauthorized("missing bearer token".into()))?;
                self.exchange(t, corr).await
            }
        }
    }

    async fn service(&self, corr: &Correlation) -> Result<CatalogCredential> {
        if let Some(t) = &self.static_token {
            return Ok(self.credential(Some(t.clone())));
        }
        let mut cache = self.service_cache.lock().await;
        if let Some((t, until)) = cache.as_ref()
            && Instant::now() < *until
        {
            return Ok(self.credential(Some(t.clone())));
        }
        let mut form = vec![("grant_type", "client_credentials".to_string())];
        self.target_params(&mut form);
        let resp = self.token_request(form, corr).await?;
        let ttl = resp.usable_for();
        let token = Secret::new(resp.access_token);
        *cache = Some((token.clone(), Instant::now() + ttl));
        Ok(self.credential(Some(token)))
    }

    fn target_params(&self, form: &mut Vec<(&'static str, String)>) {
        if let Some(a) = &self.exchange.audience {
            form.push(("audience", a.clone()));
        }
        if let Some(r) = &self.exchange.resource {
            form.push(("resource", r.clone()));
        }
        if let Some(s) = &self.exchange.scope {
            form.push(("scope", s.clone()));
        }
    }

    async fn exchange(&self, inbound: &str, corr: &Correlation) -> Result<CatalogCredential> {
        let claims = self.validate(inbound, corr).await?;
        let credential = |token| CatalogCredential {
            token: Some(token),
            mode: self.mode,
            subject: claims.sub.clone(),
            scopes: claims.scopes(),
        };
        let key: [u8; 32] = Sha256::digest(inbound).into();
        if let Some((token, until)) = self.exchanged.get(&key).await
            && Instant::now() < until
        {
            return Ok(credential(token));
        }
        let mut form = vec![
            (
                "grant_type",
                "urn:ietf:params:oauth:grant-type:token-exchange".to_string(),
            ),
            ("subject_token", inbound.to_string()),
            (
                "subject_token_type",
                "urn:ietf:params:oauth:token-type:access_token".to_string(),
            ),
            (
                "requested_token_type",
                "urn:ietf:params:oauth:token-type:access_token".to_string(),
            ),
        ];
        self.target_params(&mut form);
        let resp = self.token_request(form, corr).await?;
        let now = jiff::Timestamp::now().as_second().max(0) as u64;
        let left = Duration::from_secs(claims.exp.saturating_sub(now));
        let until = Instant::now() + resp.usable_for().min(left);
        let token = Secret::new(resp.access_token);
        self.exchanged.insert(key, (token.clone(), until)).await;
        Ok(credential(token))
    }

    /// Validate an inbound token and return its claims.
    async fn validate(&self, token: &str, corr: &Correlation) -> Result<Claims> {
        let unauthorized = |why: &str| Error::Unauthorized(format!("invalid token: {why}"));
        let header = jsonwebtoken::decode_header(token).map_err(|_| unauthorized("malformed"))?;
        if !ALLOWED.contains(&header.alg) {
            return Err(unauthorized("signature algorithm not allowed"));
        }
        let key = self
            .key_for(header.kid.as_deref(), header.alg, corr)
            .await?;
        let mut v = Validation::new(header.alg);
        v.algorithms = vec![header.alg];
        // As the provider spells it: some issuers end in a slash, and their tokens say so.
        v.set_issuer(&[&self.discovery(corr).await?.issuer]);
        v.set_audience(&[self.audience.as_deref().unwrap_or_default()]);
        v.set_required_spec_claims(&["exp", "iss", "aud"]);
        v.leeway = 30;
        let data = jsonwebtoken::decode::<Claims>(token, &key, &v).map_err(|e| {
            use jsonwebtoken::errors::ErrorKind as K;
            unauthorized(match e.kind() {
                K::ExpiredSignature => "expired",
                K::InvalidIssuer => "wrong issuer",
                K::InvalidAudience => "wrong audience",
                K::InvalidSignature => "bad signature",
                K::MissingRequiredClaim(_) => "missing claim",
                _ => "rejected",
            })
        })?;
        Ok(data.claims)
    }

    async fn key_for(
        &self,
        kid: Option<&str>,
        alg: Algorithm,
        corr: &Correlation,
    ) -> Result<DecodingKey> {
        let find = |set: &JwkSet| -> Option<DecodingKey> {
            set.keys
                .iter()
                .filter(|k| kid.is_none() || k.common.key_id.as_deref() == kid)
                .filter(|k| {
                    !matches!(
                        k.common.public_key_use,
                        Some(jsonwebtoken::jwk::PublicKeyUse::Encryption)
                    )
                })
                .filter(|k| {
                    k.common
                        .key_algorithm
                        .is_none_or(|a| a.to_string() == format!("{alg:?}"))
                })
                .find_map(|k| DecodingKey::from_jwk(k).ok())
        };
        let current = self.keys.read().await.clone();
        let known = current.as_ref().and_then(|k| find(&k.set));
        let fresh = current
            .as_ref()
            .is_some_and(|k| k.fetched.elapsed() < KEYS_TTL);
        if fresh && let Some(k) = known {
            return Ok(k);
        }
        // Stale keys, or a key id not seen before (a rotation).
        let refreshed = self
            .refresh(current.as_ref().map(|k| k.fetched), corr)
            .await;
        match refreshed {
            Ok(set) => find(&set),
            // Without an answer from the provider, keys too old to trust are not used.
            Err(e) if !fresh => return Err(e),
            Err(_) => None,
        }
        .ok_or_else(|| Error::Unauthorized("invalid token: unknown signing key".into()))
    }

    /// Fetch the signing keys, unless someone replaced those of `seen` meanwhile or a refresh was
    /// tried a moment ago.
    async fn refresh(&self, seen: Option<Instant>, corr: &Correlation) -> Result<Arc<JwkSet>> {
        let mut last = self.last_refresh.lock().await;
        if let Some(k) = &*self.keys.read().await
            && Some(k.fetched) != seen
        {
            return Ok(k.set.clone());
        }
        if last.is_some_and(|t| t.elapsed() < REFRESH_PAUSE) {
            return Err(Error::Upstream(
                "the identity provider's signing keys are not available; try again shortly".into(),
            ));
        }
        *last = Some(Instant::now());
        let d = self.discovery(corr).await?;
        let set: Arc<JwkSet> = Arc::new(self.get_json(&d.jwks_uri, corr).await?);
        *self.keys.write().await = Some(Keys {
            set: set.clone(),
            fetched: Instant::now(),
        });
        Ok(set)
    }

    async fn discovery(&self, corr: &Correlation) -> Result<&Discovery> {
        self.discovery.get_or_try_init(|| self.discover(corr)).await
    }

    async fn discover(&self, corr: &Correlation) -> Result<Discovery> {
        let issuer = self
            .issuer
            .clone()
            .ok_or_else(|| Error::Config("identity.issuer is not set".into()))?;
        let d: Discovery = self
            .get_json(&format!("{issuer}/.well-known/openid-configuration"), corr)
            .await?;
        // A discovery document naming another issuer would make that issuer's tokens valid here.
        if d.issuer.trim_end_matches('/') != issuer {
            return Err(Error::Upstream(format!(
                "the identity provider's discovery document names issuer {:?}, not {issuer:?}",
                d.issuer
            )));
        }
        for u in [Some(&d.jwks_uri), d.token_endpoint.as_ref()]
            .into_iter()
            .flatten()
        {
            let url = url::Url::parse(u)
                .map_err(|e| Error::Upstream(format!("discovery URL {u:?}: {e}")))?;
            require_secure(&url, "identity provider")
                .map_err(|e| Error::Upstream(e.to_string()))?;
        }
        Ok(d)
    }

    async fn get_json<T: serde::de::DeserializeOwned>(
        &self,
        url: &str,
        corr: &Correlation,
    ) -> Result<T> {
        let resp = self
            .http
            .get(url)
            .header("X-Request-Id", &corr.request_id)
            .header("traceparent", &corr.traceparent)
            .send()
            .await
            .map_err(|e| {
                Error::Upstream(format!(
                    "identity provider: {}",
                    crate::catalog::without_url(&e)
                ))
            })?;
        if !resp.status().is_success() {
            return Err(Error::Upstream(format!(
                "identity provider answered {} for {}",
                resp.status(),
                crate::secret::display_location(url)
            )));
        }
        resp.json().await.map_err(|e| {
            Error::Upstream(format!(
                "identity provider: {}",
                crate::catalog::without_url(&e)
            ))
        })
    }

    async fn token_request(
        &self,
        mut form: Vec<(&'static str, String)>,
        corr: &Correlation,
    ) -> Result<TokenResponse> {
        let endpoint = match &self.token_url {
            Some(u) => u.clone(),
            None => {
                self.discovery(corr)
                    .await?
                    .token_endpoint
                    .clone()
                    .ok_or_else(|| Error::Config("the identity provider advertises no token_endpoint; set identity.token_url".into()))?
            }
        };
        let exchanging = form.iter().any(|(k, _)| *k == "subject_token");
        let id = self.client_id.clone().unwrap_or_default();
        let secret = self.client_secret.clone().map(|s| s.expose().to_string());
        let mut req = self
            .http
            .post(&endpoint)
            .header("X-Request-Id", &corr.request_id)
            .header("traceparent", &corr.traceparent);
        match secret {
            Some(s) => req = req.basic_auth(&id, Some(s)),
            None => form.push(("client_id", id)),
        }
        let body: HashMap<&str, String> = form.into_iter().collect();
        let resp = req.form(&body).send().await.map_err(|e| {
            Error::Upstream(format!(
                "token endpoint: {}",
                crate::catalog::without_url(&e)
            ))
        })?;
        let status = resp.status();
        if !status.is_success() {
            let code = resp
                .json::<serde_json::Value>()
                .await
                .ok()
                .and_then(|v| Some(v.get("error")?.as_str()?.to_string()))
                .filter(|c| c.len() <= 64 && c.bytes().all(|b| b.is_ascii_graphic()))
                .unwrap_or_default();
            let refused =
                format!("the identity provider refused the token request ({status} {code})")
                    .replace(" )", ")");
            // Only a refusal of the token being exchanged is the caller's to fix. Anything else is
            // about berglens's own client, or the provider: signing in again would not help.
            let callers = exchanging
                && status.is_client_error()
                && matches!(code.as_str(), "invalid_grant" | "invalid_request");
            return Err(if callers {
                Error::Unauthorized(refused)
            } else {
                Error::Upstream(refused)
            });
        }
        resp.json().await.map_err(|e| {
            Error::Upstream(format!(
                "token endpoint: {}",
                crate::catalog::without_url(&e)
            ))
        })
    }
}

#[cfg(test)]
mod tests {
    use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};

    use axum::http::StatusCode;
    use axum::response::IntoResponse;
    use axum::{Json, Router, routing::get};
    use serde_json::json;

    use super::*;

    struct Provider {
        withdrawn: AtomicBool,
        down: AtomicBool,
        fetches: AtomicUsize,
    }

    async fn identity() -> (Arc<Identity>, Arc<Provider>) {
        let provider = Arc::new(Provider {
            withdrawn: AtomicBool::new(false),
            down: AtomicBool::new(false),
            fetches: AtomicUsize::new(0),
        });
        let l = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let base = format!("http://{}", l.local_addr().unwrap());
        let (issuer, p) = (base.clone(), provider.clone());
        let app = Router::new()
            .route(
                "/.well-known/openid-configuration",
                get(move || async move {
                    Json(json!({"issuer": issuer, "jwks_uri": format!("{issuer}/jwks"), "token_endpoint": format!("{issuer}/token")}))
                }),
            )
            .route(
                "/jwks",
                get(move || async move {
                    p.fetches.fetch_add(1, Ordering::SeqCst);
                    if p.down.load(Ordering::SeqCst) {
                        return StatusCode::BAD_GATEWAY.into_response();
                    }
                    let kid = if p.withdrawn.load(Ordering::SeqCst) { "k2" } else { "k1" };
                    Json(json!({"keys": [{"kty": "RSA", "kid": kid, "use": "sig", "alg": "RS256", "n": "AQAB", "e": "AQAB"}]})).into_response()
                }),
            );
        tokio::spawn(async move { axum::serve(l, app).await.unwrap() });
        let mut c = Config::default();
        c.identity.mode = Some(IdentityMode::Exchange);
        c.identity.issuer = Some(base);
        c.identity.audience = Some("berglens".into());
        c.identity.client_id = Some("berglens".into());
        c.identity.client_secret = Some(Secret::new("s"));
        (Identity::new(&c).unwrap(), provider)
    }

    async fn accepts(id: &Identity, kid: &str) -> bool {
        id.key_for(Some(kid), Algorithm::RS256, &Correlation::new(None, None))
            .await
            .is_ok()
    }

    /// Let `by` pass for the keys and the last refresh.
    async fn age(id: &Identity, by: Duration) {
        if let Some(k) = &mut *id.keys.write().await {
            k.fetched -= by;
        }
        if let Some(t) = &mut *id.last_refresh.lock().await {
            *t -= by;
        }
    }

    #[tokio::test]
    async fn a_withdrawn_key_stops_being_accepted() {
        let (id, provider) = identity().await;
        assert!(accepts(&id, "k1").await);
        provider.withdrawn.store(true, Ordering::SeqCst);
        assert!(accepts(&id, "k1").await, "keys are reused for a while");
        assert_eq!(provider.fetches.load(Ordering::SeqCst), 1);
        age(&id, KEYS_TTL).await;
        assert!(!accepts(&id, "k1").await);
        assert!(accepts(&id, "k2").await);
        assert_eq!(provider.fetches.load(Ordering::SeqCst), 2);
    }

    #[tokio::test]
    async fn unknown_key_ids_and_failures_do_not_flood_the_provider() {
        let (id, provider) = identity().await;
        assert!(accepts(&id, "k1").await);
        for i in 0..20 {
            assert!(!accepts(&id, &format!("made-up-{i}")).await);
        }
        assert_eq!(provider.fetches.load(Ordering::SeqCst), 1);
        provider.down.store(true, Ordering::SeqCst);
        age(&id, KEYS_TTL).await;
        for _ in 0..20 {
            assert!(!accepts(&id, "k1").await, "too old to trust");
        }
        assert_eq!(provider.fetches.load(Ordering::SeqCst), 2);
        provider.down.store(false, Ordering::SeqCst);
        age(&id, REFRESH_PAUSE).await;
        assert!(accepts(&id, "k1").await);
    }
}
