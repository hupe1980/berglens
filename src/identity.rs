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
use tokio::sync::Mutex;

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
    oidc: Mutex<Oidc>,
    service_cache: Mutex<Option<(Secret, Instant)>>,
}

#[derive(Default)]
struct Oidc {
    jwks: Option<JwkSet>,
    jwks_uri: Option<String>,
    token_endpoint: Option<String>,
    last_fetch: Option<Instant>,
}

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

#[derive(Deserialize)]
struct Claims {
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
            oidc: Mutex::new(Oidc::default()),
            service_cache: Mutex::new(None),
        }))
    }

    /// The mode in force.
    pub fn mode(&self) -> IdentityMode {
        self.mode
    }

    /// The credential for the CLI, which has no inbound request: the configured token.
    pub async fn for_cli(&self, corr: &Correlation) -> Result<CatalogCredential> {
        match self.mode {
            IdentityMode::Direct => Ok(CatalogCredential {
                token: self.static_token.clone(),
                mode: self.mode,
                subject: None,
                scopes: vec![],
            }),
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
            IdentityMode::Direct => Ok(CatalogCredential {
                token: bearer.map(Secret::new),
                mode: self.mode,
                subject: None,
                scopes: vec![],
            }),
            IdentityMode::Service => self.service(corr).await,
            IdentityMode::Exchange => {
                let t = bearer.ok_or_else(|| Error::Unauthorized("missing bearer token".into()))?;
                self.exchange(t, corr).await
            }
        }
    }

    async fn service(&self, corr: &Correlation) -> Result<CatalogCredential> {
        if let Some(t) = &self.static_token {
            return Ok(CatalogCredential {
                token: Some(t.clone()),
                mode: self.mode,
                subject: None,
                scopes: vec![],
            });
        }
        let mut cache = self.service_cache.lock().await;
        if let Some((t, until)) = cache.as_ref()
            && Instant::now() < *until
        {
            return Ok(CatalogCredential {
                token: Some(t.clone()),
                mode: self.mode,
                subject: None,
                scopes: vec![],
            });
        }
        let mut form = vec![("grant_type", "client_credentials".to_string())];
        self.target_params(&mut form);
        let resp = self.token_request(form, corr).await?;
        let ttl = Duration::from_secs(resp.expires_in.unwrap_or(300).saturating_sub(30).max(1));
        let token = Secret::new(resp.access_token);
        *cache = Some((token.clone(), Instant::now() + ttl));
        Ok(CatalogCredential {
            token: Some(token),
            mode: self.mode,
            subject: None,
            scopes: vec![],
        })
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
        let (subject, scopes) = self.validate(inbound, corr).await?;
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
        Ok(CatalogCredential {
            token: Some(Secret::new(resp.access_token)),
            mode: self.mode,
            subject,
            scopes,
        })
    }

    /// Validate an inbound token; returns its subject and scopes.
    async fn validate(
        &self,
        token: &str,
        corr: &Correlation,
    ) -> Result<(Option<String>, Vec<String>)> {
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
        v.set_issuer(&[self.issuer.as_deref().unwrap_or_default()]);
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
        let scopes = data.claims.scopes();
        Ok((data.claims.sub, scopes))
    }

    async fn key_for(
        &self,
        kid: Option<&str>,
        alg: Algorithm,
        corr: &Correlation,
    ) -> Result<DecodingKey> {
        let mut o = self.oidc.lock().await;
        if o.jwks.is_none() {
            self.refresh(&mut o, corr).await?;
        }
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
        if let Some(k) = o.jwks.as_ref().and_then(find) {
            return Ok(k);
        }
        // Unknown key id: follow a rotation, at most once per 30 s.
        if o.last_fetch
            .is_none_or(|t| t.elapsed() > Duration::from_secs(30))
        {
            self.refresh(&mut o, corr).await?;
            if let Some(k) = o.jwks.as_ref().and_then(find) {
                return Ok(k);
            }
        }
        Err(Error::Unauthorized(
            "invalid token: unknown signing key".into(),
        ))
    }

    async fn refresh(&self, o: &mut Oidc, corr: &Correlation) -> Result<()> {
        if o.jwks_uri.is_none() {
            let d = self.discover(corr).await?;
            o.jwks_uri = Some(d.jwks_uri);
            o.token_endpoint = d.token_endpoint;
        }
        let uri = o.jwks_uri.clone().unwrap_or_default();
        let set: JwkSet = self.get_json(&uri, corr).await?;
        o.jwks = Some(set);
        o.last_fetch = Some(Instant::now());
        Ok(())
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
                let mut o = self.oidc.lock().await;
                if o.token_endpoint.is_none() {
                    let d = self.discover(corr).await?;
                    o.jwks_uri.get_or_insert(d.jwks_uri);
                    o.token_endpoint = d.token_endpoint;
                }
                o.token_endpoint
                    .clone()
                    .ok_or_else(|| Error::Config("the identity provider advertises no token_endpoint; set identity.token_url".into()))?
            }
        };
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
            return Err(if status.is_client_error() {
                Error::Unauthorized(format!(
                    "the identity provider refused the token request ({status})"
                ))
            } else {
                Error::Upstream(format!("the identity provider answered {status}"))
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
