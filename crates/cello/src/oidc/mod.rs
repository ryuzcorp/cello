// Copyright 2026 Ryuz Corp. Apache-2.0 license.

//! Cloudflare-compatible OIDC token and federated credential bindings.
//!
//! Cello acts as the fleet's OIDC issuer. Signing keys live in the fleet
//! bucket (or process memory for a bucketless local run); the public listener
//! serves account and `/federated` discovery documents plus the account JWKS.
//! Provider credentials are exchanged and cached host-side, never inside a
//! Worker isolate.

pub mod config;
pub(crate) mod providers;

use crate::bucket::Bucket;
use anyhow::{anyhow, bail, Context};
use base64::Engine;
use config::{FederatedCredentialBinding, FederatedProvider, OidcSigningAlg, OidcTokenBinding};
use providers::ProviderEndpoints;
use serde::{Deserialize, Serialize};
use serde_json::{json, Value};
use sha2::{Digest, Sha256};
use std::collections::HashMap;
use std::sync::{Arc, Mutex, RwLock};
use std::time::Duration;
use tokio::time::Instant;

const KEYS_PREFIX: &str = "oidc/keys";
const KEY_SCHEMA_VERSION: u8 = 1;
const TOKEN_LIFETIME_SECONDS: u64 = 300;
const CREDENTIAL_CACHE_MAX: usize = 4096;

#[derive(Clone, Debug)]
pub struct OidcIdentity {
    pub worker_id: String,
    pub subject: String,
    pub version_id: String,
}

struct SigningKey {
    kid: String,
    material: SigningMaterial,
    public_jwk: Value,
}

enum SigningMaterial {
    Es256(p256::ecdsa::SigningKey),
    Rs256(rsa::PrivateKey),
}

#[derive(Serialize, Deserialize)]
struct StoredKey {
    version: u8,
    alg: String,
    kid: String,
    private_key: String,
    public_jwk: Value,
}

#[derive(Clone)]
struct CachedCredential {
    credential: providers::Credential,
}

/// How long a failed key load or store suppresses retries. Without it, an
/// unauthenticated JWKS flood while the bucket is failing (or the stored
/// key is corrupt) reruns a synchronous RSA-3072 generation per request,
/// each holding the keys mutex and burning a runtime thread.
const KEY_FAILURE_BACKOFF: Duration = Duration::from_secs(30);

fn key_lock_index(alg: OidcSigningAlg) -> usize {
    match alg {
        OidcSigningAlg::Es256 => 0,
        OidcSigningAlg::Rs256 => 1,
    }
}

pub struct OidcService {
    account_id: String,
    issuer: String,
    federated_issuer: String,
    issuer_path: String,
    bucket: Option<Bucket>,
    keys: Mutex<HashMap<OidcSigningAlg, Arc<SigningKey>>>,
    /// One lock per algorithm (single-flights concurrent first use) so a
    /// slow bucket or a key generation never blocks the other algorithm's
    /// issuance. Neither lock is held across bucket I/O longer than the
    /// one algorithm's own load-or-generate needs.
    key_locks: [tokio::sync::Mutex<()>; 2],
    /// When the last load-or-generate for an algorithm failed: JWKS and
    /// issuance fail fast until the backoff expires instead of hammering
    /// the bucket and regenerating keys per request.
    key_failures: Mutex<HashMap<OidcSigningAlg, Instant>>,
    credentials: Mutex<HashMap<String, CachedCredential>>,
    endpoints: ProviderEndpoints,
}

static SERVICE: RwLock<Option<Arc<OidcService>>> = RwLock::new(None);

pub fn install_service(service: Arc<OidcService>) {
    *SERVICE.write().expect("OIDC service lock") = Some(service);
}

pub fn service() -> Option<Arc<OidcService>> {
    SERVICE.read().expect("OIDC service lock").clone()
}

#[cfg(test)]
fn clear_service() {
    *SERVICE.write().expect("OIDC service lock") = None;
}

impl OidcService {
    fn new(
        bucket: Option<Bucket>,
        listen: &str,
        account_id: String,
        endpoints: ProviderEndpoints,
    ) -> anyhow::Result<Self> {
        let issuer = resolve_issuer(&account_id, Some(&format_public_origin(listen)))?;
        let issuer_url = url::Url::parse(&issuer).context("invalid OIDC issuer URL")?;
        let issuer_path = issuer_url.path().trim_end_matches('/').to_string();
        let federated_issuer = format!("{issuer}/federated");
        Ok(Self {
            account_id,
            issuer,
            federated_issuer,
            issuer_path,
            bucket,
            keys: Mutex::new(HashMap::new()),
            key_locks: [tokio::sync::Mutex::new(()), tokio::sync::Mutex::new(())],
            key_failures: Mutex::new(HashMap::new()),
            credentials: Mutex::new(HashMap::new()),
            endpoints,
        })
    }

    pub fn account_id(&self) -> &str {
        &self.account_id
    }

    pub fn issuer(&self) -> &str {
        &self.issuer
    }

    pub fn federated_issuer(&self) -> &str {
        &self.federated_issuer
    }

    fn worker_id(&self, script_name: &str) -> String {
        worker_id_for(&self.account_id, script_name)
    }

    pub fn identity(&self, script_name: &str, version_id: &str) -> OidcIdentity {
        let worker_id = self.worker_id(script_name);
        OidcIdentity {
            subject: format!("worker:{worker_id}"),
            worker_id,
            version_id: version_id.to_string(),
        }
    }

    fn cached_key(&self, alg: OidcSigningAlg) -> Option<Arc<SigningKey>> {
        self.keys.lock().expect("OIDC keys lock").get(&alg).cloned()
    }

    fn key_failure_backed_off(&self, alg: OidcSigningAlg) -> bool {
        self.key_failures
            .lock()
            .expect("OIDC key failure lock")
            .get(&alg)
            .is_some_and(|failed_at| failed_at.elapsed() < KEY_FAILURE_BACKOFF)
    }

    async fn ensure_key(&self, alg: OidcSigningAlg) -> anyhow::Result<Arc<SigningKey>> {
        if let Some(key) = self.cached_key(alg) {
            return Ok(key);
        }
        if self.key_failure_backed_off(alg) {
            bail!(
                "OIDC signing key {} is unavailable (retry backoff)",
                key_file(alg)
            );
        }
        // Single-flight per algorithm: a slow bucket or an RSA generation
        // for one algorithm never blocks issuance with the other.
        let _guard = self.key_locks[key_lock_index(alg)].lock().await;
        if let Some(key) = self.cached_key(alg) {
            return Ok(key);
        }
        if self.key_failure_backed_off(alg) {
            bail!(
                "OIDC signing key {} is unavailable (retry backoff)",
                key_file(alg)
            );
        }
        match self.load_or_generate_key(alg).await {
            Ok(key) => {
                let key = Arc::new(key);
                self.keys
                    .lock()
                    .expect("OIDC keys lock")
                    .insert(alg, key.clone());
                self.key_failures
                    .lock()
                    .expect("OIDC key failure lock")
                    .remove(&alg);
                Ok(key)
            }
            Err(error) => {
                self.key_failures
                    .lock()
                    .expect("OIDC key failure lock")
                    .insert(alg, Instant::now());
                Err(error)
            }
        }
    }

    /// Load the algorithm's key from the bucket, generating and storing one
    /// when absent. Holds no lock across bucket I/O beyond the caller's
    /// per-algorithm single-flight guard; key generation runs on a blocking
    /// thread so an RSA-3072 generation never stalls the async runtime.
    async fn load_or_generate_key(&self, alg: OidcSigningAlg) -> anyhow::Result<SigningKey> {
        if let Some(bucket) = &self.bucket {
            let key_name = key_file(alg);
            if let Some((bytes, _)) = bucket
                .get(&key_name)
                .await
                .with_context(|| format!("read OIDC signing key {}", key_name))?
            {
                return decode_stored_key(alg, &bytes)
                    .with_context(|| format!("decode OIDC signing key {}", key_name));
            }
            let stored = crate::asyncrt::blocking(move || generate_stored_key(alg))
                .await
                .map_err(|panic| anyhow!("OIDC key generation failed: {panic}"))??;
            let encoded = serde_json::to_vec(&stored)?;
            match bucket.put_cas(&key_name, encoded.clone(), None).await {
                Ok(Some(_)) => {}
                Ok(None) => {
                    // Another node won the create race; load its key.
                    let Some((bytes, _)) = bucket
                        .get(&key_name)
                        .await
                        .with_context(|| format!("read OIDC signing key {}", key_name))?
                    else {
                        bail!(
                            "OIDC signing key {} disappeared after create race",
                            key_name
                        );
                    };
                    return decode_stored_key(alg, &bytes);
                }
                Err(error) => {
                    // put_cas can commit before returning an error (for
                    // example, a missing CAS token in the response). Confirm
                    // the authoritative stored key before failing startup;
                    // never sign with an unconfirmed local key.
                    if let Ok(Some((bytes, _))) = bucket.get(&key_name).await {
                        if let Ok(key) = decode_stored_key(alg, &bytes) {
                            return Ok(key);
                        }
                    }
                    return Err(error)
                        .with_context(|| format!("store OIDC signing key {key_name}"));
                }
            }
            return decode_stored_key(alg, &encoded);
        }
        let stored = crate::asyncrt::blocking(move || generate_stored_key(alg))
            .await
            .map_err(|panic| anyhow!("OIDC key generation failed: {panic}"))??;
        let encoded = serde_json::to_vec(&stored)?;
        decode_stored_key(alg, &encoded)
    }

    async fn jwks_json(&self) -> anyhow::Result<(Value, bool)> {
        // Publish both algorithms before returning a cacheable JWKS. The
        // response is cacheable for five minutes, so a verifier must never
        // cache a one-algorithm document and then meet a token signed by the
        // other algorithm's newly created key.
        self.ensure_key(OidcSigningAlg::Es256).await?;
        let mut complete = true;
        if let Err(error) = self.ensure_key(OidcSigningAlg::Rs256).await {
            // A malformed or unreadable RS256 object must not hide a healthy
            // ES256 key. Serve the available key with revalidation required.
            tracing::warn!(
                %error,
                "OIDC RS256 signing key is unavailable; publishing ES256-only JWKS"
            );
            complete = false;
        }
        let keys = self.keys.lock().expect("OIDC keys lock");
        let mut jwks = Vec::with_capacity(keys.len());
        for alg in [OidcSigningAlg::Es256, OidcSigningAlg::Rs256] {
            if let Some(key) = keys.get(&alg) {
                jwks.push(key.public_jwk.clone());
            }
        }
        Ok((json!({ "keys": jwks }), complete))
    }

    pub async fn issue_token(
        &self,
        binding: &OidcTokenBinding,
        identity: &OidcIdentity,
    ) -> anyhow::Result<String> {
        self.sign_jwt(false, binding.alg, &binding.audience, identity, None)
            .await
    }

    async fn sign_jwt(
        &self,
        federated: bool,
        alg: OidcSigningAlg,
        audience: &str,
        identity: &OidcIdentity,
        extra_claims: Option<&serde_json::Map<String, Value>>,
    ) -> anyhow::Result<String> {
        let key = self.ensure_key(alg).await?;
        let now = u64::try_from(crate::asyncrt::wall_ms()).unwrap_or(0) / 1_000;
        let mut payload = serde_json::Map::new();
        payload.insert(
            "iss".into(),
            json!(if federated {
                &self.federated_issuer
            } else {
                &self.issuer
            }),
        );
        payload.insert("sub".into(), json!(identity.subject));
        payload.insert("aud".into(), json!(audience));
        payload.insert("iat".into(), json!(now));
        payload.insert("nbf".into(), json!(now));
        payload.insert("exp".into(), json!(now + TOKEN_LIFETIME_SECONDS));
        payload.insert("jti".into(), json!(random_uuid_v4()));
        payload.insert("execution".into(), json!("deployed"));
        payload.insert("worker_id".into(), json!(identity.worker_id));
        payload.insert("version_id".into(), json!(identity.version_id));
        if let Some(extra) = extra_claims {
            for (name, value) in extra {
                payload.insert(name.clone(), value.clone());
            }
        }
        let header = json!({
            "alg": alg.as_str(),
            "kid": key.kid,
            "typ": "JWT",
        });
        let header = base64url(serde_json::to_string(&header)?.as_bytes());
        let payload = base64url(serde_json::to_string(&Value::Object(payload))?.as_bytes());
        let signing_input = format!("{header}.{payload}");
        let signature = match &key.material {
            SigningMaterial::Es256(signing_key) => {
                use p256::ecdsa::signature::Signer;
                let signature: p256::ecdsa::Signature = signing_key.sign(signing_input.as_bytes());
                signature.to_bytes().to_vec()
            }
            SigningMaterial::Rs256(signing_key) => {
                use rsa::signature::{RandomizedSigner, SignatureEncoding};
                let signing = rsa::pkcs1v15::SigningKey::<sha2::Sha256>::new(signing_key.clone());
                signing
                    .try_sign_with_rng(&mut crate::OsRng, signing_input.as_bytes())
                    .map_err(|_| anyhow!("RSA signing failed"))?
                    .to_vec()
            }
        };
        Ok(format!("{signing_input}.{}", base64url(&signature)))
    }

    async fn federated_jwt(
        &self,
        binding: &FederatedCredentialBinding,
        identity: &OidcIdentity,
        audience: &str,
    ) -> anyhow::Result<String> {
        let mut extra = serde_json::Map::new();
        if let FederatedProvider::Aws { role_arn, .. } = &binding.provider {
            extra.insert("https://aws.amazon.com/roles".into(), json!([role_arn]));
            extra.insert(
                "https://aws.amazon.com/role_session_name".into(),
                json!(format!("worker-{}", identity.worker_id)),
            );
            extra.insert("https://aws.amazon.com/session_duration".into(), json!(900));
        }
        self.sign_jwt(
            true,
            OidcSigningAlg::Es256,
            audience,
            identity,
            (!extra.is_empty()).then_some(&extra),
        )
        .await
    }

    /// Authorize, exchange/refresh credentials, and return the signed request
    /// metadata the host sends. Errors are already Cloudflare-shaped strings.
    pub async fn authorize_federated(
        &self,
        client: &reqwest::Client,
        binding: &FederatedCredentialBinding,
        identity: &OidcIdentity,
        request: &FederatedRequest<'_>,
    ) -> Result<PreparedFederated, String> {
        let authorized =
            providers::authorize_request(binding, request.method, request.url, request.headers)
                .map_err(|error| error.to_string())?;
        let audience = provider_audience(binding);
        let cache_key = credential_cache_key(binding, identity, audience);
        let now = crate::asyncrt::mono_now();
        let cached = {
            let mut cache = self.credentials.lock().expect("credential cache lock");
            let live = cache
                .get(&cache_key)
                .filter(|entry| now < entry.credential.refresh_at)
                .cloned();
            if live.is_none() {
                cache.remove(&cache_key);
            }
            live
        };
        let credential = if let Some(entry) = cached {
            entry.credential
        } else {
            let jwt = self
                .federated_jwt(binding, identity, audience)
                .await
                .map_err(|error| internal_error("sign federated OIDC token", &error))?;
            let exchange_identity = providers::Identity {
                worker_id: identity.worker_id.clone(),
                subject: identity.subject.clone(),
                federated_issuer: self.federated_issuer.clone(),
            };
            let credential = providers::exchange_credentials(
                client,
                binding,
                &exchange_identity,
                &jwt,
                &self.endpoints,
            )
            .await
            .map_err(|error| error.to_string())?;
            let mut cache = self.credentials.lock().expect("credential cache lock");
            let insert_now = crate::asyncrt::mono_now();
            cache.retain(|_, entry| insert_now < entry.credential.expires_at);
            if cache.len() >= CREDENTIAL_CACHE_MAX {
                // Bound unbounded versions/bindings without evicting the
                // entry this request just fetched.
                if let Some(evict) = cache.keys().next().cloned() {
                    cache.remove(&evict);
                }
            }
            cache.insert(
                cache_key.clone(),
                CachedCredential {
                    credential: credential.clone(),
                },
            );
            credential
        };
        let issued_at = credential.issued_at;
        let mut final_headers = authorized.headers.clone();
        providers::apply_credentials(
            binding,
            &authorized,
            &credential,
            request.method,
            &mut final_headers,
            request.has_body,
        )
        .map_err(|error| error.to_string())?;
        Ok(PreparedFederated {
            url: authorized.url,
            headers: final_headers,
            cache_key,
            credential_issued_at: issued_at,
        })
    }

    /// Drop a cached provider credential after a 401 once it has been in use
    /// for at least sixty seconds, matching the documented eviction boundary.
    pub fn evict_after_unauthorized(&self, cache_key: &str, issued_at: Instant) {
        if issued_at.elapsed() < Duration::from_secs(60) {
            return;
        }
        let mut cache = self.credentials.lock().expect("credential cache lock");
        if cache
            .get(cache_key)
            .is_some_and(|entry| entry.credential.issued_at == issued_at)
        {
            cache.remove(cache_key);
        }
    }

    async fn discovery_json(&self, federated: bool) -> Value {
        let issuer = if federated {
            &self.federated_issuer
        } else {
            &self.issuer
        };
        json!({
            "issuer": issuer,
            "jwks_uri": format!("{}/.well-known/jwks.json", self.issuer),
            "response_types_supported": ["id_token"],
            "subject_types_supported": ["public"],
            "id_token_signing_alg_values_supported": ["ES256", "RS256"],
            "claims_supported": [
                "iss", "sub", "aud", "iat", "nbf", "exp", "jti",
                "execution", "worker_id", "version_id"
            ],
        })
    }

    fn is_public_path(&self, path: &str) -> bool {
        let base = self.issuer_path.as_str();
        path == format!("{base}/.well-known/openid-configuration")
            || path == format!("{base}/federated/.well-known/openid-configuration")
            || path == format!("{base}/.well-known/jwks.json")
            || path == format!("{base}/.well-known/jwks")
    }

    pub async fn public_response(&self, method: &str, path: &str) -> Option<PublicOidcResponse> {
        let base = self.issuer_path.as_str();
        let account_discovery = format!("{base}/.well-known/openid-configuration");
        let federated_discovery = format!("{base}/federated/.well-known/openid-configuration");
        let jwks_json = format!("{base}/.well-known/jwks.json");
        let jwks_short = format!("{base}/.well-known/jwks");
        let federated = if path == account_discovery {
            false
        } else if path == federated_discovery {
            true
        } else {
            if path != jwks_json && path != jwks_short {
                return None;
            }
            if !matches!(method, "GET" | "HEAD") {
                return Some(PublicOidcResponse::method_not_allowed());
            }
            let (body, cache_control) = match self.jwks_json().await {
                Ok((value, complete)) => match serde_json::to_string(&value) {
                    Ok(body) => (
                        body,
                        if complete {
                            "public, max-age=300"
                        } else {
                            "no-cache"
                        },
                    ),
                    Err(error) => {
                        tracing::error!(%error, "serialize OIDC JWKS failed");
                        return Some(PublicOidcResponse::internal_error());
                    }
                },
                Err(error) => {
                    tracing::error!(%error, "serve OIDC JWKS failed");
                    return Some(PublicOidcResponse::internal_error());
                }
            };
            return Some(PublicOidcResponse::json_with_cache(
                method,
                body,
                cache_control,
            ));
        };
        if !matches!(method, "GET" | "HEAD") {
            return Some(PublicOidcResponse::method_not_allowed());
        }
        let body = match serde_json::to_string(&self.discovery_json(federated).await) {
            Ok(body) => body,
            Err(error) => {
                tracing::error!(%error, "serialize OIDC discovery failed");
                return Some(PublicOidcResponse::internal_error());
            }
        };
        Some(PublicOidcResponse::json(method, body))
    }
}

pub struct FederatedRequest<'a> {
    pub method: &'a str,
    pub url: &'a str,
    pub headers: &'a [(String, String)],
    pub has_body: bool,
}

pub struct PreparedFederated {
    pub url: String,
    pub headers: Vec<(String, String)>,
    pub cache_key: String,
    pub credential_issued_at: Instant,
}

pub struct PublicOidcResponse {
    pub status: u16,
    pub content_type: &'static str,
    pub body: String,
    pub head_only: bool,
    pub cache_control: &'static str,
}

impl PublicOidcResponse {
    fn json(method: &str, body: String) -> Self {
        Self::json_with_cache(method, body, "public, max-age=300")
    }

    fn json_with_cache(method: &str, body: String, cache_control: &'static str) -> Self {
        Self {
            status: 200,
            content_type: "application/json",
            body,
            head_only: method == "HEAD",
            cache_control,
        }
    }

    fn method_not_allowed() -> Self {
        Self {
            status: 405,
            content_type: "application/json",
            body: r#"{"error":"method_not_allowed"}"#.to_string(),
            head_only: false,
            cache_control: "no-store",
        }
    }

    fn internal_error() -> Self {
        Self {
            status: 500,
            content_type: "application/json",
            body: r#"{"error":"oidc_unavailable"}"#.to_string(),
            head_only: false,
            cache_control: "no-store",
        }
    }
}

fn provider_audience(binding: &FederatedCredentialBinding) -> &str {
    match &binding.provider {
        FederatedProvider::Aws { audience, .. }
        | FederatedProvider::Gcp { audience, .. }
        | FederatedProvider::Anthropic { audience, .. }
        | FederatedProvider::OpenAi { audience, .. } => audience,
    }
}

fn credential_cache_key(
    binding: &FederatedCredentialBinding,
    identity: &OidcIdentity,
    audience: &str,
) -> String {
    let serialized = serde_json::to_vec(&json!({
        "binding": config::federated_credential_metadata(binding),
        "audience": audience,
        "worker_id": identity.worker_id,
        "subject": identity.subject,
        "version_id": identity.version_id,
    }))
    .unwrap_or_default();
    hex::encode(Sha256::digest(serialized))
}

fn internal_error(context: &str, error: &anyhow::Error) -> String {
    let mut bytes = [0_u8; 8];
    getrandom::fill(&mut bytes).expect("OS random source unavailable");
    let reference = hex::encode(bytes);
    tracing::error!(%error, reference = %reference, "OIDC binding: {context}");
    format!("Internal error (reference: {reference})")
}

pub fn worker_id_for(account_id: &str, script_name: &str) -> String {
    let mut hasher = Sha256::new();
    hasher.update(b"cello-oidc-worker-v1:");
    hasher.update(account_id.as_bytes());
    hasher.update(b"\0");
    hasher.update(script_name.as_bytes());
    hex::encode(&hasher.finalize()[..16])
}

/// Account ID derived from the fleet bucket identity, or `CELLO_OIDC_ACCOUNT_ID`.
pub fn account_id_for_bucket(bucket: &Bucket) -> anyhow::Result<String> {
    if let Ok(explicit) = std::env::var("CELLO_OIDC_ACCOUNT_ID") {
        return validate_account_id(&explicit).map(str::to_string);
    }
    let identity = format!("{}://{}/{}", bucket.scheme(), bucket.name, bucket.prefix);
    account_id_for_identity(&identity)
}

pub fn account_id_for_identity(identity: &str) -> anyhow::Result<String> {
    let mut hasher = Sha256::new();
    hasher.update(b"cello-oidc-account-v1:");
    hasher.update(identity.as_bytes());
    Ok(hex::encode(&hasher.finalize()[..16]))
}

pub fn explicit_account_id() -> anyhow::Result<Option<String>> {
    match std::env::var("CELLO_OIDC_ACCOUNT_ID") {
        Ok(value) => validate_account_id(&value).map(|value| Some(value.to_string())),
        Err(std::env::VarError::NotPresent) => Ok(None),
        Err(std::env::VarError::NotUnicode(_)) => {
            bail!("CELLO_OIDC_ACCOUNT_ID must be valid UTF-8")
        }
    }
}

fn validate_account_id(value: &str) -> anyhow::Result<&str> {
    if value.is_empty()
        || value.len() > 64
        || !value
            .bytes()
            .all(|byte| byte.is_ascii_alphanumeric() || matches!(byte, b'.' | b'_' | b'-'))
    {
        bail!(
            "CELLO_OIDC_ACCOUNT_ID must be 1 to 64 ASCII letters, digits, dots, \
             underscores, or hyphens"
        );
    }
    Ok(value)
}

fn format_public_origin(listen: &str) -> String {
    let raw = std::env::var("CELLO_ARTIFACTS_URL")
        .or_else(|_| std::env::var("CELLO_PUBLIC_URL"))
        .unwrap_or_else(|_| format!("http://{listen}"));
    let trimmed = raw.trim().trim_end_matches('/');
    if trimmed.is_empty() {
        format!("http://{listen}")
    } else {
        trimmed.to_string()
    }
}

fn resolve_issuer(account_id: &str, fallback_origin: Option<&str>) -> anyhow::Result<String> {
    if let Ok(value) = std::env::var("CELLO_OIDC_ISSUER") {
        let value = value.trim().trim_end_matches('/');
        return validate_issuer_url(value).map(str::to_string);
    }
    if let Some(origin) = fallback_origin {
        let issuer = format!(
            "{}/_cello/oidc/accounts/{account_id}",
            origin.trim_end_matches('/')
        );
        validate_issuer_url(&issuer)?;
        return Ok(issuer);
    }
    bail!("cannot derive an OIDC issuer URL without CELLO_OIDC_ISSUER or a public origin")
}

fn validate_issuer_url(value: &str) -> anyhow::Result<&str> {
    let url = url::Url::parse(value).context("invalid CELLO_OIDC_ISSUER URL")?;
    if !matches!(url.scheme(), "https" | "http") {
        bail!("CELLO_OIDC_ISSUER must be an http(s) URL");
    }
    if !url.username().is_empty() || url.password().is_some() {
        bail!("CELLO_OIDC_ISSUER must not carry userinfo");
    }
    if url.query().is_some() || url.fragment().is_some() {
        bail!("CELLO_OIDC_ISSUER must not carry a query or fragment");
    }
    if url.host_str().is_none() {
        bail!("CELLO_OIDC_ISSUER has no host");
    }
    if url.path().is_empty() || url.path() == "/" {
        bail!(
            "CELLO_OIDC_ISSUER must include a reserved path prefix (a bare origin would shadow Worker /.well-known routes)"
        );
    }
    if value.ends_with('/') {
        bail!("CELLO_OIDC_ISSUER must not end with a slash");
    }
    Ok(value)
}

/// Issuer shown by `cello deploy` for OIDC token bindings. Unlike a node,
/// deploy has no listener address, so the URL comes from the explicit issuer
/// or public origin environment.
pub fn deploy_issuer(account_id: &str) -> anyhow::Result<Option<String>> {
    if let Ok(value) = std::env::var("CELLO_OIDC_ISSUER") {
        let value = value.trim().trim_end_matches('/');
        validate_issuer_url(value)?;
        return Ok(Some(value.to_string()));
    }
    let origin = std::env::var("CELLO_ARTIFACTS_URL")
        .or_else(|_| std::env::var("CELLO_PUBLIC_URL"))
        .ok()
        .map(|value| value.trim().trim_end_matches('/').to_string())
        .filter(|value| !value.is_empty());
    let Some(origin) = origin else {
        return Ok(None);
    };
    let issuer = format!("{origin}/_cello/oidc/accounts/{account_id}");
    validate_issuer_url(&issuer)?;
    Ok(Some(issuer))
}

/// Install the node's OIDC service. Preloads the ES256 key so discovery and
/// JWKS answer before the first token request.
pub async fn install(bucket: Option<Bucket>, listen: &str) -> anyhow::Result<()> {
    let account_id = if let Some(bucket) = &bucket {
        account_id_for_bucket(bucket)?
    } else if let Ok(explicit) = std::env::var("CELLO_OIDC_ACCOUNT_ID") {
        validate_account_id(&explicit)?.to_string()
    } else {
        let process = crate::asyncrt::process_tag();
        account_id_for_identity(&format!("local:{process}:{listen}"))?
    };
    let service = Arc::new(OidcService::new(
        bucket,
        listen,
        account_id,
        ProviderEndpoints::production(),
    )?);
    if let Err(error) = service.ensure_key(OidcSigningAlg::Es256).await {
        // An unavailable or malformed signing key must not stop unrelated
        // Workers from starting. OIDC endpoints fail closed until the key
        // state is repaired; the next request retries initialization.
        tracing::error!(
            %error,
            "preload OIDC ES256 key failed; OIDC endpoints will fail until repaired"
        );
    }
    install_service(service);
    Ok(())
}

/// Whether `path` belongs to the installed Cello account issuer. Used by the
/// public listener to avoid shadowing a Worker's own `/.well-known` paths.
pub fn is_public_path(path: &str) -> bool {
    service().is_some_and(|service| service.is_public_path(path))
}

pub async fn serve_public(method: &str, path: &str) -> Option<PublicOidcResponse> {
    let service = service()?;
    service.public_response(method, path).await
}

fn key_file(alg: OidcSigningAlg) -> String {
    format!(
        "{KEYS_PREFIX}/{}.json",
        match alg {
            OidcSigningAlg::Es256 => "es256",
            OidcSigningAlg::Rs256 => "rs256",
        }
    )
}

fn base64url(value: &[u8]) -> String {
    base64::engine::general_purpose::URL_SAFE_NO_PAD.encode(value)
}

fn base64std(value: &[u8]) -> String {
    base64::engine::general_purpose::STANDARD.encode(value)
}

fn decode_base64std(value: &str) -> anyhow::Result<Vec<u8>> {
    base64::engine::general_purpose::STANDARD
        .decode(value)
        .context("invalid base64 key")
}

fn random_uuid_v4() -> String {
    let mut bytes = [0_u8; 16];
    getrandom::fill(&mut bytes).expect("OS random source unavailable");
    bytes[6] = (bytes[6] & 0x0f) | 0x40;
    bytes[8] = (bytes[8] & 0x3f) | 0x80;
    format!(
        "{:02x}{:02x}{:02x}{:02x}-{:02x}{:02x}-{:02x}{:02x}-{:02x}{:02x}-{:02x}{:02x}{:02x}{:02x}{:02x}{:02x}",
        bytes[0], bytes[1], bytes[2], bytes[3], bytes[4], bytes[5], bytes[6], bytes[7],
        bytes[8], bytes[9], bytes[10], bytes[11], bytes[12], bytes[13], bytes[14], bytes[15]
    )
}

fn generate_stored_key(alg: OidcSigningAlg) -> anyhow::Result<StoredKey> {
    let (private_der, public_jwk) = match alg {
        OidcSigningAlg::Es256 => {
            use p256::elliptic_curve::Generate as _;
            use p256::pkcs8::EncodePrivateKey as _;
            let secret = p256::SecretKey::generate_from_rng(&mut crate::OsRng);
            let der = secret.to_pkcs8_der()?.as_bytes().to_vec();
            let signing = p256::ecdsa::SigningKey::from(&secret);
            (der, ec_public_jwk(&signing))
        }
        OidcSigningAlg::Rs256 => {
            use rsa::pkcs8::EncodePrivateKey as _;
            use rsa::traits::PublicKeyParts;
            let mut key = rsa::PrivateKey::new_with_exp(
                &mut crate::OsRng,
                3072,
                rsa::BoxedUint::from(65537u64),
            )
            .map_err(|error| anyhow!("generate RSA-3072 key: {error}"))?;
            key.precompute()
                .map_err(|error| anyhow!("precompute RSA-3072 key: {error}"))?;
            let der = key.to_pkcs8_der()?.as_bytes().to_vec();
            let n = rsa_jwk_encode(key.n().as_ref());
            let e = rsa_jwk_encode(key.e());
            (der, rsa_public_jwk(&n, &e))
        }
    };
    let kid = jwk_thumbprint(&public_jwk);
    let public_jwk = with_jwk_metadata(public_jwk, &kid, alg);
    Ok(StoredKey {
        version: KEY_SCHEMA_VERSION,
        alg: alg.as_str().to_string(),
        kid,
        private_key: base64std(&private_der),
        public_jwk,
    })
}

fn decode_stored_key(alg: OidcSigningAlg, bytes: &[u8]) -> anyhow::Result<SigningKey> {
    let stored: StoredKey = serde_json::from_slice(bytes).context("decode stored key JSON")?;
    if stored.version != KEY_SCHEMA_VERSION {
        bail!("unsupported OIDC key version {}", stored.version);
    }
    if stored.alg != alg.as_str() {
        bail!(
            "OIDC key algorithm mismatch: file has {}, expected {}",
            stored.alg,
            alg.as_str()
        );
    }
    let private_der = decode_base64std(&stored.private_key)?;
    let (material, public_params) = match alg {
        OidcSigningAlg::Es256 => {
            use p256::pkcs8::DecodePrivateKey as _;
            let signing = p256::ecdsa::SigningKey::from_pkcs8_der(&private_der)
                .map_err(|_| anyhow!("invalid P-256 PKCS#8 key"))?;
            let params = ec_public_jwk(&signing);
            (SigningMaterial::Es256(signing), params)
        }
        OidcSigningAlg::Rs256 => {
            use rsa::pkcs8::DecodePrivateKey as _;
            use rsa::traits::PublicKeyParts;
            let key = rsa::PrivateKey::from_pkcs8_der(&private_der)
                .map_err(|_| anyhow!("invalid RSA PKCS#8 key"))?;
            let n = rsa_jwk_encode(key.n().as_ref());
            let e = rsa_jwk_encode(key.e());
            (SigningMaterial::Rs256(key), rsa_public_jwk(&n, &e))
        }
    };
    let kid = jwk_thumbprint(&public_params);
    if stored.kid != kid {
        bail!("OIDC key file kid does not match its public key");
    }
    let expected_jwk = with_jwk_metadata(public_params, &kid, alg);
    if stored.public_jwk != expected_jwk {
        bail!("OIDC key file public_jwk does not match its private key");
    }
    Ok(SigningKey {
        kid,
        material,
        public_jwk: expected_jwk,
    })
}

fn ec_public_jwk(signing: &p256::ecdsa::SigningKey) -> Value {
    let point = signing.verifying_key().to_sec1_point(false);
    let encoded = point.as_bytes();
    // Uncompressed SEC1: 0x04 || X (32 bytes) || Y (32 bytes).
    let x = &encoded[1..33];
    let y = &encoded[33..65];
    json!({
        "crv": "P-256",
        "kty": "EC",
        "x": base64url(x),
        "y": base64url(y),
    })
}

fn rsa_jwk_encode(value: &rsa::BoxedUint) -> String {
    base64::engine::general_purpose::URL_SAFE_NO_PAD.encode(value.to_be_bytes_trimmed_vartime())
}

fn rsa_public_jwk(n: &str, e: &str) -> Value {
    json!({
        "e": e,
        "kty": "RSA",
        "n": n,
    })
}

fn jwk_thumbprint(params: &Value) -> String {
    // RFC 7638: required members only, lexicographically ordered.
    let canonical = match params.get("kty").and_then(Value::as_str) {
        Some("EC") => format!(
            r#"{{"crv":"P-256","kty":"EC","x":"{}","y":"{}"}}"#,
            params["x"].as_str().unwrap_or(""),
            params["y"].as_str().unwrap_or("")
        ),
        Some("RSA") => format!(
            r#"{{"e":"{}","kty":"RSA","n":"{}"}}"#,
            params["e"].as_str().unwrap_or(""),
            params["n"].as_str().unwrap_or("")
        ),
        _ => String::new(),
    };
    base64url(Sha256::digest(canonical.as_bytes()).as_slice())
}

fn with_jwk_metadata(mut params: Value, kid: &str, alg: OidcSigningAlg) -> Value {
    if let Some(object) = params.as_object_mut() {
        object.insert("kid".into(), json!(kid));
        object.insert("use".into(), json!("sig"));
        object.insert("alg".into(), json!(alg.as_str()));
    }
    params
}

#[cfg(test)]
mod tests {
    use super::*;

    fn test_service() -> OidcService {
        OidcService {
            account_id: "0123456789abcdef0123456789abcdef".to_string(),
            issuer: "https://cello.example/_cello/oidc/accounts/0123456789abcdef0123456789abcdef".to_string(),
            federated_issuer: "https://cello.example/_cello/oidc/accounts/0123456789abcdef0123456789abcdef/federated".to_string(),
            issuer_path: "/_cello/oidc/accounts/0123456789abcdef0123456789abcdef".to_string(),
            bucket: None,
            keys: Mutex::new(HashMap::new()),
            key_locks: [
                tokio::sync::Mutex::new(()),
                tokio::sync::Mutex::new(()),
            ],
            key_failures: Mutex::new(HashMap::new()),
            credentials: Mutex::new(HashMap::new()),
            endpoints: ProviderEndpoints::production(),
        }
    }

    fn test_service_with_bucket(bucket: Bucket) -> OidcService {
        let mut service = test_service();
        service.bucket = Some(bucket);
        service
    }

    /// A corrupt stored key fails closed, and the failure is cached: a
    /// second request inside the backoff window fails without touching
    /// the bucket again (here proven by deleting the corrupt object first
    /// — without the backoff the retry would find nothing stored and
    /// mint a fresh key instead of failing).
    #[test]
    fn corrupt_key_failure_is_cached_behind_backoff() {
        let runtime = crate::asyncrt::shared_test_runtime();
        runtime.block_on(async {
            let dir = tempfile::tempdir().expect("temp dir");
            let bucket = Bucket::open_dev(&dir.path().join("objects.sqlite3")).expect("dev bucket");
            bucket
                .put("oidc/keys/rs256.json", b"not a key".to_vec())
                .await
                .expect("corrupt key writes");
            let service = test_service_with_bucket(bucket.clone());
            let first = service.ensure_key(OidcSigningAlg::Rs256).await;
            assert!(first.is_err(), "a corrupt stored key must fail");
            bucket
                .delete("oidc/keys/rs256.json")
                .await
                .expect("corrupt key deletes");
            let second = service.ensure_key(OidcSigningAlg::Rs256).await;
            assert!(
                second.is_err(),
                "the backoff must fail fast instead of minting a replacement key"
            );
            assert!(
                service.cached_key(OidcSigningAlg::Rs256).is_none(),
                "no key may be cached from a failed load"
            );
        });
    }

    fn decode_jwt_part(value: &str) -> Value {
        let bytes = base64::engine::general_purpose::URL_SAFE_NO_PAD
            .decode(value)
            .unwrap();
        serde_json::from_slice(&bytes).unwrap()
    }

    #[test]
    fn oidc_token_claims_and_jwks_match() {
        let runtime = crate::asyncrt::shared_test_runtime();
        runtime.block_on(async {
            let service = test_service();
            let identity = service.identity("orders-worker", "version-1");
            let binding = OidcTokenBinding {
                environment: "API_TOKEN".into(),
                audience: "https://api.example.com".into(),
                alg: OidcSigningAlg::Es256,
            };
            let token = service.issue_token(&binding, &identity).await.unwrap();
            let parts = token.split('.').collect::<Vec<_>>();
            assert_eq!(parts.len(), 3);
            let header = decode_jwt_part(parts[0]);
            let payload = decode_jwt_part(parts[1]);
            assert_eq!(header["alg"], "ES256");
            assert_eq!(header["typ"], "JWT");
            assert_eq!(payload["iss"], service.issuer);
            assert_eq!(payload["sub"], format!("worker:{}", identity.worker_id));
            assert_eq!(payload["aud"], "https://api.example.com");
            assert_eq!(payload["execution"], "deployed");
            assert_eq!(payload["worker_id"], identity.worker_id);
            assert_eq!(payload["version_id"], "version-1");
            let issued = payload["iat"].as_u64().unwrap();
            assert_eq!(payload["exp"].as_u64().unwrap() - issued, 300);
            let wall_now = u64::try_from(crate::asyncrt::wall_ms()).unwrap_or(0) / 1_000;
            assert!(
                issued.abs_diff(wall_now) <= 5,
                "iat {issued} must be Unix seconds near {wall_now}"
            );
            assert_eq!(payload["nbf"].as_u64().unwrap(), issued);
            assert!(payload.get("preview_id").is_none());

            let (jwks, complete) = service.jwks_json().await.unwrap();
            assert!(complete);
            let keys = jwks["keys"].as_array().unwrap();
            assert_eq!(keys.len(), 2);
            let es = keys
                .iter()
                .find(|key| key["alg"] == "ES256")
                .expect("ES256 key is published");
            assert_eq!(es["kid"], header["kid"]);
            assert_eq!(es["kty"], "EC");
            assert_eq!(es["crv"], "P-256");
            let rs = keys
                .iter()
                .find(|key| key["alg"] == "RS256")
                .expect("RS256 key is published with the JWKS");
            assert_eq!(rs["kty"], "RSA");

            use base64::Engine as _;
            let decode = |value: &Value| {
                base64::engine::general_purpose::URL_SAFE_NO_PAD
                    .decode(value.as_str().unwrap())
                    .unwrap()
            };
            let x = decode(&es["x"]);
            let y = decode(&es["y"]);
            let mut sec1 = vec![0x04];
            sec1.extend_from_slice(&x);
            sec1.extend_from_slice(&y);
            let verifying =
                p256::ecdsa::VerifyingKey::from_sec1_bytes(&sec1).expect("JWK point parses");
            let signature = p256::ecdsa::Signature::from_slice(&decode(&json!(parts[2]))).unwrap();
            use p256::ecdsa::signature::Verifier;
            verifying
                .verify(format!("{}.{}", parts[0], parts[1]).as_bytes(), &signature)
                .expect("ES256 signature verifies with the published JWK");
        });
    }

    #[test]
    fn discovery_documents_use_separate_issuers_and_one_jwks() {
        let runtime = crate::asyncrt::shared_test_runtime();
        runtime.block_on(async {
        let service = test_service();
        let account = service
            .public_response("GET", "/_cello/oidc/accounts/0123456789abcdef0123456789abcdef/.well-known/openid-configuration")
            .await
            .unwrap();
        assert_eq!(account.status, 200);
        let account: Value = serde_json::from_str(&account.body).unwrap();
        assert_eq!(account["issuer"], service.issuer);
        assert_eq!(
            account["jwks_uri"],
            format!("{}/.well-known/jwks.json", service.issuer)
        );

        let federated = service
            .public_response(
                "GET",
                "/_cello/oidc/accounts/0123456789abcdef0123456789abcdef/federated/.well-known/openid-configuration",
            )
            .await
            .unwrap();
        let federated: Value = serde_json::from_str(&federated.body).unwrap();
        assert_eq!(federated["issuer"], service.federated_issuer);
        assert_eq!(federated["jwks_uri"], account["jwks_uri"]);

        let jwks = service
            .public_response(
                "GET",
                "/_cello/oidc/accounts/0123456789abcdef0123456789abcdef/.well-known/jwks.json",
            )
            .await
            .unwrap();
        assert_eq!(jwks.status, 200);
        let jwks: Value = serde_json::from_str(&jwks.body).unwrap();
        let keys = jwks["keys"].as_array().unwrap();
        assert_eq!(keys.len(), 2);
        assert!(keys.iter().any(|key| key["alg"] == "ES256"));
        assert!(keys.iter().any(|key| key["alg"] == "RS256"));

        assert!(service
            .public_response("GET", "/not/ours/.well-known/openid-configuration")
            .await
            .is_none());
        let bad_method = service
            .public_response(
                "POST",
                "/_cello/oidc/accounts/0123456789abcdef0123456789abcdef/.well-known/jwks.json",
            )
            .await
            .unwrap();
        assert_eq!(bad_method.status, 405);
        });
    }

    #[test]
    fn federated_jwt_carries_aws_claims_and_federated_issuer() {
        let runtime = crate::asyncrt::shared_test_runtime();
        runtime.block_on(async {
            let service = test_service();
            let identity = service.identity("orders-worker", "version-1");
            let binding = FederatedCredentialBinding {
                environment: "AWS".into(),
                provider: FederatedProvider::Aws {
                    role_arn: "arn:aws:iam::123456789012:role/orders-worker".into(),
                    region: "eu-west-1".into(),
                    audience: "sts.amazonaws.com".into(),
                },
            };
            let token = service
                .federated_jwt(&binding, &identity, "sts.amazonaws.com")
                .await
                .unwrap();
            let payload = decode_jwt_part(token.split('.').nth(1).unwrap());
            assert_eq!(payload["iss"], service.federated_issuer);
            assert_eq!(payload["aud"], "sts.amazonaws.com");
            assert_eq!(
                payload["https://aws.amazon.com/roles"],
                json!(["arn:aws:iam::123456789012:role/orders-worker"])
            );
            assert_eq!(
                payload["https://aws.amazon.com/role_session_name"],
                format!("worker-{}", identity.worker_id)
            );
            assert_eq!(payload["https://aws.amazon.com/session_duration"], 900);
        });
    }

    #[test]
    fn issuer_url_requires_reserved_path() {
        assert!(validate_issuer_url("https://issuer.example").is_err());
        assert!(validate_issuer_url("https://issuer.example/").is_err());
        assert!(validate_issuer_url("https://issuer.example/oidc/accounts/abc").is_ok());
        assert!(validate_issuer_url("http://127.0.0.1:8080/_cello/oidc/accounts/abc").is_ok());
    }

    #[test]
    fn ids_are_deterministic_and_distinct() {
        let account = account_id_for_identity("s3://bucket/prefix/").unwrap();
        assert_eq!(account.len(), 32);
        assert_eq!(
            account,
            account_id_for_identity("s3://bucket/prefix/").unwrap()
        );
        assert_ne!(
            account,
            account_id_for_identity("s3://other/prefix/").unwrap()
        );
        let worker = worker_id_for(&account, "orders-worker");
        assert_eq!(worker.len(), 32);
        assert_ne!(worker, worker_id_for(&account, "other-worker"));
        let uuid = random_uuid_v4();
        assert_eq!(uuid.as_bytes()[14], b'4');
        assert!(matches!(uuid.as_bytes()[19], b'8' | b'9' | b'a' | b'b'));
    }

    #[tokio::test]
    async fn service_global_install_and_uninstall() {
        let installed = Arc::new(test_service());
        install_service(installed);
        assert!(service().is_some());
        clear_service();
        assert!(service().is_none());
    }
}
