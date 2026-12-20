// Copyright 2026 Ryuz Corp. Apache-2.0 license.

//! Provider-side URL policy, token exchanges, and request authentication for
//! `federated_credentials` bindings.
//!
//! Credentials and OIDC JWTs stay in this host-side module. Every exchange
//! uses a five-second request timeout and never follows redirects (the client
//! supplied by the runtime also disables redirects).

use super::config::{FederatedCredentialBinding, FederatedProvider};
use hmac::{Hmac, Mac};
use serde_json::{json, Value};
use sha2::{Digest, Sha256};
use std::fmt;
use std::time::Duration;
use tokio::time::Instant;
use url::Url;

const EMPTY_SHA256: &str = "e3b0c44298fc1c149afbf4c8996fb92427ae41e4649b934ca495991b7852b855";
const EXCHANGE_TIMEOUT: Duration = Duration::from_secs(5);
const RESPONSE_LIMIT: usize = 1024 * 1024;
const MAX_CREDENTIAL_LIFETIME_SECONDS: u64 = 24 * 60 * 60;
const GCP_DEFAULT_SCOPE: &str = "https://www.googleapis.com/auth/cloud-platform";

#[derive(Clone, Debug)]
pub(crate) struct Identity {
    pub worker_id: String,
    pub subject: String,
    pub federated_issuer: String,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub(crate) struct ProviderError {
    pub code: &'static str,
    pub message: String,
}

impl ProviderError {
    pub(crate) fn new(code: &'static str, message: impl Into<String>) -> Self {
        Self {
            code,
            message: message.into(),
        }
    }
}

impl fmt::Display for ProviderError {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        if self.message.is_empty() {
            formatter.write_str(self.code)
        } else {
            write!(formatter, "{}: {}", self.code, self.message)
        }
    }
}

impl std::error::Error for ProviderError {}

#[derive(Clone, Debug)]
pub(crate) enum CredentialKind {
    Bearer {
        token: String,
    },
    Aws {
        access_key_id: String,
        secret_access_key: String,
        session_token: String,
    },
}

#[derive(Clone, Debug)]
pub(crate) struct Credential {
    pub kind: CredentialKind,
    pub issued_at: Instant,
    pub refresh_at: Instant,
    pub expires_at: Instant,
}

#[derive(Clone, Debug)]
pub(crate) struct ProviderEndpoints {
    pub aws_sts_base: String,
    pub gcp_sts_base: String,
    pub gcp_iamcredentials_base: String,
    pub gcp_oauth2_base: String,
    pub anthropic_exchange_base: String,
    pub openai_exchange_base: String,
}

impl ProviderEndpoints {
    pub(crate) fn production() -> Self {
        Self {
            aws_sts_base: "https://sts.{region}.amazonaws.com".to_string(),
            gcp_sts_base: "https://sts.googleapis.com".to_string(),
            gcp_iamcredentials_base: "https://iamcredentials.googleapis.com".to_string(),
            gcp_oauth2_base: "https://oauth2.googleapis.com".to_string(),
            anthropic_exchange_base: "https://api.anthropic.com".to_string(),
            openai_exchange_base: "https://auth.openai.com".to_string(),
        }
    }
}

#[derive(Clone, Debug)]
struct AwsTarget {
    service: String,
    region: String,
    is_s3: bool,
}

#[derive(Clone, Debug)]
pub(crate) struct AuthorizedRequest {
    pub url: String,
    pub headers: Vec<(String, String)>,
    aws: Option<AwsTarget>,
    gcp_target_url: bool,
}

pub(crate) fn authorize_request(
    binding: &FederatedCredentialBinding,
    _method: &str,
    url: &str,
    headers: &[(String, String)],
) -> Result<AuthorizedRequest, ProviderError> {
    let mut parsed = Url::parse(url).map_err(|_| {
        ProviderError::new(host_code(&binding.provider), "the request URL is not valid")
    })?;
    match &binding.provider {
        FederatedProvider::Aws { region, .. } => {
            if !valid_https_url(&parsed) {
                return Err(ProviderError::new(
                    "aws_host_not_allowed",
                    "AWS requests must use HTTPS on the default port without userinfo",
                ));
            }
            let host = parsed.host_str().unwrap_or_default().to_ascii_lowercase();
            let allowed = host.ends_with(".amazonaws.com")
                || host.ends_with(".api.aws")
                || host.ends_with(".on.aws");
            if !allowed {
                return Err(ProviderError::new(
                    "aws_host_not_allowed",
                    format!("{host:?} is not an AWS service host"),
                ));
            }
            if host
                .split('.')
                .any(|label| label == "sts" || label.starts_with("sts-"))
            {
                return Err(ProviderError::new(
                    "aws_host_not_allowed",
                    "AWS STS hosts are never reachable through a federated credential binding",
                ));
            }
            let aws = derive_aws_target(&host, region)?;
            let cleaned = strip_headers(headers, |name| {
                is_forbidden_forward_header(name)
                    || matches!(
                        name,
                        "authorization" | "x-amz-date" | "x-amz-security-token" | "accept-encoding"
                    )
            });
            strip_query_params(&mut parsed, |name| {
                matches!(
                    name,
                    "x-amz-algorithm"
                        | "x-amz-credential"
                        | "x-amz-date"
                        | "x-amz-expires"
                        | "x-amz-signedheaders"
                        | "x-amz-signature"
                        | "x-amz-security-token"
                )
            });
            Ok(AuthorizedRequest {
                url: parsed.to_string(),
                headers: cleaned,
                aws: Some(aws),
                gcp_target_url: false,
            })
        }
        FederatedProvider::Gcp { target_url, .. } => {
            if !valid_https_url(&parsed) {
                return Err(ProviderError::new(
                    "gcp_host_not_allowed",
                    "Google Cloud requests must use HTTPS on the default port without userinfo",
                ));
            }
            let host = parsed.host_str().unwrap_or_default().to_ascii_lowercase();
            if let Some(target_url) = target_url {
                let target = Url::parse(target_url).map_err(|_| {
                    ProviderError::new("gcp_host_not_allowed", "invalid target_url")
                })?;
                let target_host = target.host_str().unwrap_or_default().to_ascii_lowercase();
                if host != target_host {
                    return Err(ProviderError::new(
                        "gcp_host_not_allowed",
                        format!("only the configured target_url host {target_host:?} is allowed"),
                    ));
                }
                let cleaned = strip_headers(headers, |name| {
                    is_forbidden_forward_header(name) || name == "x-serverless-authorization"
                });
                strip_query_params(&mut parsed, is_gcp_credential_query);
                Ok(AuthorizedRequest {
                    url: parsed.to_string(),
                    headers: cleaned,
                    aws: None,
                    gcp_target_url: true,
                })
            } else {
                let allowed =
                    host.len() > ".googleapis.com".len() && host.ends_with(".googleapis.com");
                if !allowed {
                    return Err(ProviderError::new(
                        "gcp_host_not_allowed",
                        format!("{host:?} is not a *.googleapis.com host"),
                    ));
                }
                let blocked = host
                    .strip_suffix(".googleapis.com")
                    .unwrap_or("")
                    .split('.')
                    .any(|label| {
                        label == "sts"
                            || label.starts_with("sts-")
                            || label == "iamcredentials"
                            || label.starts_with("iamcredentials-")
                            || label == "oauth2"
                            || label.starts_with("oauth2-")
                    });
                if blocked {
                    return Err(ProviderError::new(
                        "gcp_host_not_allowed",
                        "Google credential endpoints are not reachable through a federated credential binding",
                    ));
                }
                let cleaned = strip_headers(headers, |name| {
                    is_forbidden_forward_header(name)
                        || matches!(
                            name,
                            "authorization"
                                | "x-goog-api-key"
                                | "x-goog-iam-authority-selector"
                                | "x-goog-iam-authorization-token"
                        )
                });
                strip_query_params(&mut parsed, is_gcp_credential_query);
                Ok(AuthorizedRequest {
                    url: parsed.to_string(),
                    headers: cleaned,
                    aws: None,
                    gcp_target_url: false,
                })
            }
        }
        FederatedProvider::Anthropic { .. } => {
            if !valid_https_url(&parsed)
                || !parsed
                    .host_str()
                    .unwrap_or_default()
                    .eq_ignore_ascii_case("api.anthropic.com")
            {
                return Err(ProviderError::new(
                    "anthropic_host_not_allowed",
                    "Anthropic requests must use https://api.anthropic.com",
                ));
            }
            if blocked_anthropic_path(&parsed)? {
                return Err(ProviderError::new(
                    "anthropic_path_not_allowed",
                    "the Anthropic path is blocked or cannot be decoded unambiguously",
                ));
            }
            let cleaned = strip_headers(headers, |name| {
                is_forbidden_forward_header(name) || matches!(name, "authorization" | "x-api-key")
            });
            Ok(AuthorizedRequest {
                url: parsed.to_string(),
                headers: cleaned,
                aws: None,
                gcp_target_url: false,
            })
        }
        FederatedProvider::OpenAi { .. } => {
            if !valid_https_url(&parsed)
                || !parsed
                    .host_str()
                    .unwrap_or_default()
                    .eq_ignore_ascii_case("api.openai.com")
            {
                return Err(ProviderError::new(
                    "openai_host_not_allowed",
                    "OpenAI requests must use https://api.openai.com",
                ));
            }
            if blocked_openai_path(&parsed)? {
                return Err(ProviderError::new(
                    "openai_path_not_allowed",
                    "the OpenAI path is blocked or cannot be decoded unambiguously",
                ));
            }
            let cleaned = strip_headers(headers, |name| {
                is_forbidden_forward_header(name)
                    || matches!(
                        name,
                        "authorization" | "openai-organization" | "openai-project"
                    )
            });
            Ok(AuthorizedRequest {
                url: parsed.to_string(),
                headers: cleaned,
                aws: None,
                gcp_target_url: false,
            })
        }
    }
}

fn host_code(provider: &FederatedProvider) -> &'static str {
    match provider {
        FederatedProvider::Aws { .. } => "aws_host_not_allowed",
        FederatedProvider::Gcp { .. } => "gcp_host_not_allowed",
        FederatedProvider::Anthropic { .. } => "anthropic_host_not_allowed",
        FederatedProvider::OpenAi { .. } => "openai_host_not_allowed",
    }
}

fn valid_https_url(url: &Url) -> bool {
    url.scheme() == "https"
        && url.host_str().is_some()
        && url.username().is_empty()
        && url.password().is_none()
        && url.port_or_known_default() == Some(443)
}

fn is_gcp_credential_query(name: &str) -> bool {
    matches!(
        name,
        "access_token" | "key" | "oauth_token" | "signature" | "googleaccessid"
    ) || name.starts_with("x-goog-")
}

fn is_forbidden_forward_header(name: &str) -> bool {
    matches!(
        name,
        "host"
            | "connection"
            | "keep-alive"
            | "proxy-authenticate"
            | "proxy-authorization"
            | "te"
            | "trailer"
            | "transfer-encoding"
            | "upgrade"
            | "content-length"
    )
}

fn strip_headers(
    headers: &[(String, String)],
    should_strip: impl Fn(&str) -> bool,
) -> Vec<(String, String)> {
    let connection_nominated = headers
        .iter()
        .filter(|(name, _)| name.eq_ignore_ascii_case("connection"))
        .flat_map(|(_, value)| value.split(','))
        .map(|token| token.trim().to_ascii_lowercase())
        .filter(|token| !token.is_empty())
        .collect::<Vec<_>>();
    headers
        .iter()
        .filter(|(name, _)| {
            let lower = name.to_ascii_lowercase();
            !connection_nominated.contains(&lower) && !should_strip(&lower)
        })
        .cloned()
        .collect()
}

fn strip_query_params(url: &mut Url, should_strip: impl Fn(&str) -> bool) {
    let Some(query) = url.query() else {
        return;
    };
    if query.is_empty() {
        return;
    }
    let mut changed = false;
    let mut kept = Vec::new();
    for pair in query.split('&') {
        if pair.is_empty() {
            continue;
        }
        let raw_name = pair.split_once('=').map_or(pair, |(name, _)| name);
        let decoded = percent_decode(raw_name)
            .map(|bytes| String::from_utf8_lossy(&bytes).into_owned())
            .unwrap_or_else(|| raw_name.to_string())
            .to_ascii_lowercase();
        if should_strip(&decoded) {
            changed = true;
        } else {
            kept.push(pair.to_string());
        }
    }
    if changed {
        if kept.is_empty() {
            url.set_query(None);
        } else {
            url.set_query(Some(&kept.join("&")));
        }
    }
}

fn derive_aws_target(host: &str, configured_region: &str) -> Result<AwsTarget, ProviderError> {
    if host.ends_with(".api.aws") || host.ends_with(".on.aws") {
        return Err(ProviderError::new(
            "aws_service_unknown",
            "the AWS service cannot be derived from this hostname; use an AWS SDK host",
        ));
    }
    let Some(prefix) = host.strip_suffix(".amazonaws.com") else {
        return Err(ProviderError::new(
            "aws_service_unknown",
            "the AWS service cannot be derived from this hostname",
        ));
    };
    let labels = prefix.split('.').collect::<Vec<_>>();
    if labels.is_empty() {
        return Err(ProviderError::new(
            "aws_service_unknown",
            "the AWS service cannot be derived from this hostname",
        ));
    }
    if labels.iter().any(|label| label.starts_with("s3express")) {
        return Err(ProviderError::new(
            "aws_s3express_session_unsupported",
            "S3 Express session requests are not supported by this binding",
        ));
    }
    let region_index = labels
        .iter()
        .rposition(|label| looks_like_aws_region(label));
    let (service, region) = if let Some(index) = region_index {
        let region = labels[index];
        if region.starts_with("us-gov-") || region.starts_with("cn-") {
            return Err(ProviderError::new(
                "aws_host_not_allowed",
                "AWS GovCloud and China partitions are not supported",
            ));
        }
        if index == 0 {
            return Err(ProviderError::new(
                "aws_service_unknown",
                "the AWS service cannot be derived from this hostname",
            ));
        }
        let service_index = if labels[index - 1] == "dualstack" && index >= 2 {
            index - 2
        } else {
            index - 1
        };
        (labels[service_index].to_string(), region.to_string())
    } else {
        (
            labels[labels.len() - 1].to_string(),
            configured_region.to_string(),
        )
    };
    if service.is_empty()
        || !service
            .bytes()
            .all(|b| b.is_ascii_lowercase() || b.is_ascii_digit() || b == b'-')
    {
        return Err(ProviderError::new(
            "aws_service_unknown",
            "the AWS service cannot be derived from this hostname",
        ));
    }
    let service = if service == "s3-accelerate" {
        "s3".to_string()
    } else {
        service
    };
    let is_s3 = service == "s3";
    Ok(AwsTarget {
        service,
        region,
        is_s3,
    })
}

fn looks_like_aws_region(label: &str) -> bool {
    let parts = label.split('-').collect::<Vec<_>>();
    parts.len() >= 3
        && parts[0].bytes().all(|b| b.is_ascii_lowercase())
        && parts[1..parts.len() - 1].iter().all(|part| {
            !part.is_empty()
                && part
                    .bytes()
                    .all(|b| b.is_ascii_lowercase() || b.is_ascii_digit())
        })
        && parts[parts.len() - 1].bytes().all(|b| b.is_ascii_digit())
        && !parts[parts.len() - 1].is_empty()
}

fn percent_decode(raw: &str) -> Option<Vec<u8>> {
    let bytes = raw.as_bytes();
    let mut out = Vec::with_capacity(bytes.len());
    let mut index = 0;
    while index < bytes.len() {
        if bytes[index] == b'%' {
            if index + 2 >= bytes.len() {
                return None;
            }
            let high = hex_value(bytes[index + 1])?;
            let low = hex_value(bytes[index + 2])?;
            out.push((high << 4) | low);
            index += 3;
        } else {
            out.push(bytes[index]);
            index += 1;
        }
    }
    Some(out)
}

fn hex_value(byte: u8) -> Option<u8> {
    match byte {
        b'0'..=b'9' => Some(byte - b'0'),
        b'a'..=b'f' => Some(byte - b'a' + 10),
        b'A'..=b'F' => Some(byte - b'A' + 10),
        _ => None,
    }
}

fn blocked_anthropic_path(url: &Url) -> Result<bool, ProviderError> {
    let segments = decoded_path_segments(url)
        .map_err(|error| ProviderError::new("anthropic_path_not_allowed", error.message))?;
    Ok(starts_with_segments(&segments, &["v1", "oauth"])
        || starts_with_segments(&segments, &["v1", "organizations"]))
}

fn blocked_openai_path(url: &Url) -> Result<bool, ProviderError> {
    let segments = decoded_path_segments(url)
        .map_err(|error| ProviderError::new("openai_path_not_allowed", error.message))?;
    Ok(starts_with_segments(&segments, &["v1", "organization"])
        || starts_with_segments(&segments, &["v1", "realtime", "client_secrets"])
        || starts_with_segments(&segments, &["v1", "realtime", "sessions"])
        || starts_with_segments(&segments, &["v1", "realtime", "transcription_sessions"])
        || starts_with_segments(&segments, &["v1", "chatkit", "sessions"]))
}

fn starts_with_segments(segments: &[String], prefix: &[&str]) -> bool {
    segments.len() >= prefix.len()
        && segments
            .iter()
            .zip(prefix.iter())
            .all(|(segment, expected)| segment == expected)
}

fn decoded_path_segments(url: &Url) -> Result<Vec<String>, ProviderError> {
    let raw_path = url.path();
    if raw_path.contains("//") || raw_path.contains('\\') {
        return Err(ProviderError::new("path_not_allowed", "ambiguous path"));
    }
    let rest = raw_path.strip_prefix('/').unwrap_or(raw_path);
    let mut segments = Vec::new();
    for raw in rest.split('/') {
        if raw.is_empty() {
            // A trailing slash or the root path is unambiguous; an interior
            // empty segment was already rejected above.
            segments.push(String::new());
            continue;
        }
        let bytes = percent_decode(raw)
            .ok_or_else(|| ProviderError::new("path_not_allowed", "invalid percent encoding"))?;
        if bytes.contains(&b'/') || bytes.contains(&b'\\') || bytes.contains(&0) {
            return Err(ProviderError::new(
                "path_not_allowed",
                "encoded path separator",
            ));
        }
        let segment = String::from_utf8(bytes)
            .map_err(|_| ProviderError::new("path_not_allowed", "path is not valid UTF-8"))?;
        let lower = segment.to_ascii_lowercase();
        if segment == "." || segment == ".." || lower.contains("%2f") || lower.contains("%5c") {
            return Err(ProviderError::new(
                "path_not_allowed",
                "ambiguous path encoding",
            ));
        }
        segments.push(segment);
    }
    Ok(segments)
}

// ---- token exchanges ------------------------------------------------------

pub(crate) async fn exchange_credentials(
    client: &reqwest::Client,
    binding: &FederatedCredentialBinding,
    identity: &Identity,
    jwt: &str,
    endpoints: &ProviderEndpoints,
) -> Result<Credential, ProviderError> {
    match &binding.provider {
        FederatedProvider::Aws {
            role_arn,
            region,
            audience,
        } => exchange_aws(client, identity, jwt, role_arn, region, audience, endpoints).await,
        FederatedProvider::Gcp {
            workload_identity_provider,
            service_account,
            scopes,
            subject,
            target_url,
            ..
        } => {
            exchange_gcp(
                client,
                identity,
                jwt,
                workload_identity_provider,
                service_account.as_deref(),
                scopes,
                subject.as_deref(),
                target_url.as_deref(),
                endpoints,
            )
            .await
        }
        FederatedProvider::Anthropic {
            organization_id,
            federation_rule_id,
            workspace_id,
            service_account_id,
            ..
        } => {
            exchange_anthropic(
                client,
                jwt,
                organization_id,
                federation_rule_id,
                workspace_id.as_deref(),
                service_account_id.as_deref(),
                endpoints,
            )
            .await
        }
        FederatedProvider::OpenAi {
            identity_provider_id,
            service_account_id,
            ..
        } => {
            exchange_openai(
                client,
                jwt,
                identity_provider_id,
                service_account_id,
                endpoints,
            )
            .await
        }
    }
}

async fn send_exchange(
    request: reqwest::RequestBuilder,
    unavailable_code: &'static str,
) -> Result<(u16, Vec<u8>), ProviderError> {
    let response = request
        .timeout(EXCHANGE_TIMEOUT)
        .send()
        .await
        .map_err(|error| {
            ProviderError::new(
                unavailable_code,
                format!("token exchange request failed: {error}"),
            )
        })?;
    let status = response.status();
    if status.is_redirection() {
        return Err(ProviderError::new(
            unavailable_code,
            "token exchange returned a redirect",
        ));
    }
    let bytes = read_limited(response, RESPONSE_LIMIT)
        .await
        .map_err(|message| ProviderError::new(unavailable_code, message))?;
    Ok((status.as_u16(), bytes))
}

async fn read_limited(mut response: reqwest::Response, limit: usize) -> Result<Vec<u8>, String> {
    let mut out = Vec::new();
    while let Some(chunk) = response
        .chunk()
        .await
        .map_err(|error| format!("read token exchange response failed: {error}"))?
    {
        if out.len().saturating_add(chunk.len()) > limit {
            return Err("token exchange response was too large".to_string());
        }
        out.extend_from_slice(&chunk);
    }
    Ok(out)
}

fn parse_json_body(bytes: &[u8]) -> Option<Value> {
    serde_json::from_slice(bytes).ok()
}

fn oauth_error_fields(value: Option<&Value>) -> (Option<String>, Option<String>) {
    let Some(value) = value else {
        return (None, None);
    };
    let code = value
        .get("error")
        .and_then(|error| {
            error
                .as_str()
                .or_else(|| error.get("type").and_then(Value::as_str))
                .or_else(|| error.get("code").and_then(Value::as_str))
                .or_else(|| error.get("status").and_then(Value::as_str))
        })
        .or_else(|| value.get("code").and_then(Value::as_str))
        .map(str::to_string);
    let description = value
        .get("error_description")
        .and_then(Value::as_str)
        .or_else(|| value.get("message").and_then(Value::as_str))
        .or_else(|| {
            value
                .get("error")
                .and_then(|error| error.get("message").and_then(Value::as_str))
        })
        .map(str::to_string);
    (code, description)
}

/// Classification-only view of a provider error response. Never returned to
/// a Worker or written to logs because a provider may echo the submitted JWT.
fn oauth_error_context(value: Option<&Value>, bytes: &[u8]) -> String {
    let (code, description) = oauth_error_fields(value);
    let fallback = String::from_utf8_lossy(bytes);
    let mut text = String::new();
    for part in [
        code.unwrap_or_default(),
        description.unwrap_or_default(),
        fallback.into_owned(),
    ] {
        if !part.is_empty() {
            text.push_str(&part);
            text.push(' ');
        }
    }
    text.chars().take(4096).collect()
}

/// Worker-visible provider failure detail. Provider bodies and descriptions
/// are never forwarded because they may echo the host-held federated JWT.
fn oauth_error_detail(_value: Option<&Value>, status: u16, _bytes: &[u8]) -> String {
    format!("provider returned HTTP {status}")
}

fn lifetime_credential(
    token: String,
    lifetime_seconds: u64,
    now: Instant,
) -> Result<Credential, ProviderError> {
    if lifetime_seconds == 0 || lifetime_seconds > MAX_CREDENTIAL_LIFETIME_SECONDS {
        return Err(ProviderError::new(
            "unavailable",
            "token response carried an invalid lifetime",
        ));
    }
    let margin = (lifetime_seconds / 3).min(300);
    Ok(Credential {
        kind: CredentialKind::Bearer { token },
        issued_at: now,
        refresh_at: now + Duration::from_secs(lifetime_seconds - margin),
        expires_at: now + Duration::from_secs(lifetime_seconds),
    })
}

// ---- AWS -----------------------------------------------------------------

async fn exchange_aws(
    client: &reqwest::Client,
    identity: &Identity,
    jwt: &str,
    role_arn: &str,
    region: &str,
    audience: &str,
    endpoints: &ProviderEndpoints,
) -> Result<Credential, ProviderError> {
    let base = endpoints.aws_sts_base.replace("{region}", region);
    let endpoint = format!("{}/", base.trim_end_matches('/'));
    let session_name = format!("worker-{}", identity.worker_id);
    let session_name = session_name.chars().take(64).collect::<String>();
    let form = url::form_urlencoded::Serializer::new(String::new())
        .append_pair("Action", "AssumeRoleWithWebIdentity")
        .append_pair("Version", "2011-06-15")
        .append_pair("RoleArn", role_arn)
        .append_pair("RoleSessionName", &session_name)
        .append_pair("WebIdentityToken", jwt)
        .append_pair("DurationSeconds", "900")
        .finish();
    let request = client
        .post(&endpoint)
        .header(
            reqwest::header::CONTENT_TYPE,
            "application/x-www-form-urlencoded",
        )
        .body(form);
    let (status, bytes) = send_exchange(request, "aws_unavailable").await?;
    let text = String::from_utf8_lossy(&bytes);
    if (200..300).contains(&status) {
        let access_key_id = xml_tag(&text, "AccessKeyId");
        let secret_access_key = xml_tag(&text, "SecretAccessKey");
        let session_token = xml_tag(&text, "SessionToken");
        let (Some(access_key_id), Some(secret_access_key), Some(session_token)) =
            (access_key_id, secret_access_key, session_token)
        else {
            return Err(ProviderError::new(
                "aws_unavailable",
                "STS response did not include temporary credentials",
            ));
        };
        let now = crate::asyncrt::mono_now();
        return Ok(Credential {
            kind: CredentialKind::Aws {
                access_key_id,
                secret_access_key,
                session_token,
            },
            issued_at: now,
            refresh_at: now + Duration::from_secs(10 * 60),
            expires_at: now + Duration::from_secs(15 * 60),
        });
    }
    let code = xml_tag(&text, "Code").unwrap_or_else(|| format!("HTTP_{status}"));
    match code.as_str() {
        "AccessDenied" | "IDPRejectedClaim" => Err(ProviderError::new(
            "aws_assume_role_denied",
            format!(
                "AWS STS rejected the role assumption; check the trust policy matches iss={}, sub={}, aud={audience}",
                identity.federated_issuer, identity.subject
            ),
        )),
        "InvalidIdentityToken" | "OpenIdIdpCommunicationError" => Err(ProviderError::new(
            "aws_identity_provider_invalid",
            format!(
                "AWS STS did not accept the configured OIDC identity provider or audience (iss={}, aud={audience})",
                identity.federated_issuer
            ),
        )),
        _ if status == 429 || status >= 500 => Err(ProviderError::new(
            "aws_unavailable",
            format!("AWS STS returned HTTP {status}"),
        )),
        _ if (400..500).contains(&status) => Err(ProviderError::new(
            "aws_assume_role_failed",
            format!("AWS STS returned HTTP {status}"),
        )),
        _ => Err(ProviderError::new(
            "aws_unavailable",
            format!("AWS STS returned HTTP {status}"),
        )),
    }
}

fn xml_tag(xml: &str, tag: &str) -> Option<String> {
    let start = format!("<{tag}>");
    let end = format!("</{tag}>");
    let start_index = xml.find(&start)? + start.len();
    let end_index = xml[start_index..].find(&end)? + start_index;
    Some(unescape_xml(&xml[start_index..end_index]))
}

fn unescape_xml(text: &str) -> String {
    text.replace("&amp;", "&")
        .replace("&lt;", "<")
        .replace("&gt;", ">")
        .replace("&quot;", "\"")
        .replace("&apos;", "'")
}

// ---- Google Cloud ---------------------------------------------------------

#[allow(clippy::too_many_arguments)]
async fn exchange_gcp(
    client: &reqwest::Client,
    _identity: &Identity,
    jwt: &str,
    workload_identity_provider: &str,
    service_account: Option<&str>,
    scopes: &[String],
    subject: Option<&str>,
    target_url: Option<&str>,
    endpoints: &ProviderEndpoints,
) -> Result<Credential, ProviderError> {
    let sts_endpoint = format!("{}/v1/token", endpoints.gcp_sts_base.trim_end_matches('/'));
    // Impersonation calls need a cloud-platform token from STS; custom scopes
    // are sent to generateAccessToken instead.
    let effective_scope = if service_account.is_some() || scopes.is_empty() {
        GCP_DEFAULT_SCOPE.to_string()
    } else {
        scopes.join(" ")
    };
    let sts_body = json!({
        "grantType": "urn:ietf:params:oauth:grant-type:token-exchange",
        "requestedTokenType": "urn:ietf:params:oauth:token-type:access_token",
        "scope": effective_scope,
        "subjectToken": jwt,
        "subjectTokenType": "urn:ietf:params:oauth:token-type:jwt",
        "audience": format!("//iam.googleapis.com/{workload_identity_provider}"),
    });
    let request = client.post(&sts_endpoint).json(&sts_body);
    let (status, bytes) = send_exchange(request, "gcp_unavailable").await?;
    let body = parse_json_body(&bytes);
    if !(200..300).contains(&status) {
        return Err(gcp_sts_error(status, body.as_ref(), &bytes));
    }
    let Some(sts_token) = body
        .as_ref()
        .and_then(|value| value.get("access_token"))
        .and_then(Value::as_str)
        .filter(|token| !token.is_empty())
        .map(str::to_string)
    else {
        return Err(ProviderError::new(
            "gcp_unavailable",
            "Google STS response did not include an access token",
        ));
    };
    let sts_expires = body
        .as_ref()
        .and_then(|value| value.get("expires_in"))
        .and_then(json_u64)
        .unwrap_or(3600);
    let now = crate::asyncrt::mono_now();

    let Some(service_account) = service_account else {
        return lifetime_credential(sts_token, sts_expires, now).map_err(|_| {
            ProviderError::new(
                "gcp_unavailable",
                "Google STS response carried an invalid lifetime",
            )
        });
    };

    let iam_base = endpoints.gcp_iamcredentials_base.trim_end_matches('/');
    let account_path = format!("{iam_base}/v1/projects/-/serviceAccounts/{service_account}");

    if let Some(target_url) = target_url {
        let endpoint = format!("{account_path}:generateIdToken");
        let request = client
            .post(endpoint)
            .bearer_auth(&sts_token)
            .json(&json!({ "audience": target_url }));
        let (status, bytes) = send_exchange(request, "gcp_unavailable").await?;
        let body = parse_json_body(&bytes);
        if !(200..300).contains(&status) {
            return Err(gcp_iam_error(status, body.as_ref(), &bytes));
        }
        let token = body
            .as_ref()
            .and_then(|value| value.get("token"))
            .and_then(Value::as_str)
            .filter(|token| !token.is_empty())
            .map(str::to_string)
            .ok_or_else(|| {
                ProviderError::new("gcp_unavailable", "IAM Credentials returned no ID token")
            })?;
        return Ok(Credential {
            kind: CredentialKind::Bearer { token },
            issued_at: now,
            refresh_at: now + Duration::from_secs(55 * 60),
            expires_at: now + Duration::from_secs(60 * 60),
        });
    }

    if let Some(subject) = subject {
        let now_unix = unix_now_secs();
        let payload = json!({
            "iss": service_account,
            "sub": subject,
            "scope": scopes.join(" "),
            "aud": "https://oauth2.googleapis.com/token",
            "iat": now_unix,
            "exp": now_unix + 3600,
        })
        .to_string();
        let endpoint = format!("{account_path}:signJwt");
        let request = client
            .post(endpoint)
            .bearer_auth(&sts_token)
            .json(&json!({ "payload": payload }));
        let (status, bytes) = send_exchange(request, "gcp_unavailable").await?;
        let body = parse_json_body(&bytes);
        if !(200..300).contains(&status) {
            return Err(gcp_iam_error(status, body.as_ref(), &bytes));
        }
        let signed_jwt = body
            .as_ref()
            .and_then(|value| value.get("signedJwt"))
            .and_then(Value::as_str)
            .filter(|token| !token.is_empty())
            .map(str::to_string)
            .ok_or_else(|| {
                ProviderError::new("gcp_unavailable", "IAM Credentials returned no signed JWT")
            })?;
        let oauth_endpoint = format!("{}/token", endpoints.gcp_oauth2_base.trim_end_matches('/'));
        let form = url::form_urlencoded::Serializer::new(String::new())
            .append_pair("grant_type", "urn:ietf:params:oauth:grant-type:jwt-bearer")
            .append_pair("assertion", &signed_jwt)
            .finish();
        let request = client
            .post(&oauth_endpoint)
            .header(
                reqwest::header::CONTENT_TYPE,
                "application/x-www-form-urlencoded",
            )
            .body(form);
        let (status, bytes) = send_exchange(request, "gcp_unavailable").await?;
        let body = parse_json_body(&bytes);
        if !(200..300).contains(&status) {
            if status == 429 || status >= 500 {
                return Err(ProviderError::new(
                    "gcp_unavailable",
                    oauth_error_detail(body.as_ref(), status, &bytes),
                ));
            }
            return Err(ProviderError::new(
                "gcp_delegation_denied",
                oauth_error_detail(body.as_ref(), status, &bytes),
            ));
        }
        let token = body
            .as_ref()
            .and_then(|value| value.get("access_token"))
            .and_then(Value::as_str)
            .filter(|token| !token.is_empty())
            .map(str::to_string)
            .ok_or_else(|| {
                ProviderError::new("gcp_unavailable", "Google OAuth2 returned no access token")
            })?;
        let expires = body
            .as_ref()
            .and_then(|value| value.get("expires_in"))
            .and_then(json_u64)
            .unwrap_or(3600);
        return lifetime_credential(token, expires, crate::asyncrt::mono_now()).map_err(|_| {
            ProviderError::new(
                "gcp_unavailable",
                "Google OAuth2 response carried an invalid lifetime",
            )
        });
    }

    let endpoint = format!("{account_path}:generateAccessToken");
    let request = client
        .post(endpoint)
        .bearer_auth(&sts_token)
        .json(&json!({ "scope": scopes }));
    let (status, bytes) = send_exchange(request, "gcp_unavailable").await?;
    let body = parse_json_body(&bytes);
    if !(200..300).contains(&status) {
        return Err(gcp_iam_error(status, body.as_ref(), &bytes));
    }
    let body = body.ok_or_else(|| {
        ProviderError::new(
            "gcp_unavailable",
            "IAM Credentials returned an unreadable token response",
        )
    })?;
    let token = body
        .get("accessToken")
        .and_then(Value::as_str)
        .filter(|token| !token.is_empty())
        .map(str::to_string)
        .ok_or_else(|| {
            ProviderError::new(
                "gcp_unavailable",
                "IAM Credentials returned no access token",
            )
        })?;
    let expire_time = body
        .get("expireTime")
        .and_then(Value::as_str)
        .ok_or_else(|| {
            ProviderError::new(
                "gcp_unavailable",
                "IAM Credentials returned no token expiry",
            )
        })?;
    let expires_at_unix = chrono::DateTime::parse_from_rfc3339(expire_time)
        .map_err(|_| {
            ProviderError::new(
                "gcp_unavailable",
                "IAM Credentials returned an invalid token expiry",
            )
        })?
        .timestamp();
    let now_unix = i64::try_from(unix_now_secs()).unwrap_or(i64::MAX);
    if expires_at_unix <= now_unix {
        return Err(ProviderError::new(
            "gcp_unavailable",
            "IAM Credentials returned an already expired token",
        ));
    }
    let lifetime = u64::try_from(expires_at_unix - now_unix).unwrap_or(0);
    lifetime_credential(token, lifetime, crate::asyncrt::mono_now()).map_err(|_| {
        ProviderError::new(
            "gcp_unavailable",
            "IAM Credentials returned an invalid token lifetime",
        )
    })
}

fn gcp_sts_error(status: u16, body: Option<&Value>, bytes: &[u8]) -> ProviderError {
    if status == 429 || status >= 500 {
        return ProviderError::new("gcp_unavailable", oauth_error_detail(body, status, bytes));
    }
    let detail = oauth_error_detail(body, status, bytes);
    let (error_name, _) = oauth_error_fields(body);
    let error_name = error_name.unwrap_or_default().to_ascii_lowercase();
    let lower = oauth_error_context(body, bytes).to_ascii_lowercase();
    if error_name == "invalid_grant"
        || error_name == "invalid_token"
        || error_name == "unauthenticated"
        || lower.contains("invalid_grant")
        || lower.contains("invalid jws")
        || lower.contains("invalid jwt")
    {
        return ProviderError::new("gcp_exchange_denied", detail);
    }
    if lower.contains("workload identity provider")
        || lower.contains("identity provider")
        || lower.contains("not found")
        || lower.contains("not_found")
        || lower.contains("disabled")
        || (lower.contains("audience") && lower.contains("invalid"))
    {
        return ProviderError::new("gcp_identity_provider_invalid", detail);
    }
    ProviderError::new("gcp_exchange_denied", detail)
}

fn gcp_iam_error(status: u16, body: Option<&Value>, bytes: &[u8]) -> ProviderError {
    if status == 429 || status >= 500 {
        return ProviderError::new("gcp_unavailable", oauth_error_detail(body, status, bytes));
    }
    ProviderError::new(
        "gcp_impersonation_denied",
        oauth_error_detail(body, status, bytes),
    )
}

fn json_u64(value: &Value) -> Option<u64> {
    value
        .as_u64()
        .or_else(|| value.as_str().and_then(|text| text.parse().ok()))
        .or_else(|| value.as_i64().and_then(|value| u64::try_from(value).ok()))
}

// ---- Anthropic ------------------------------------------------------------

async fn exchange_anthropic(
    client: &reqwest::Client,
    jwt: &str,
    organization_id: &str,
    federation_rule_id: &str,
    workspace_id: Option<&str>,
    service_account_id: Option<&str>,
    endpoints: &ProviderEndpoints,
) -> Result<Credential, ProviderError> {
    let endpoint = format!(
        "{}/v1/oauth/token",
        endpoints.anthropic_exchange_base.trim_end_matches('/')
    );
    let mut body = serde_json::Map::new();
    body.insert(
        "grant_type".into(),
        json!("urn:ietf:params:oauth:grant-type:jwt-bearer"),
    );
    body.insert("assertion".into(), json!(jwt));
    body.insert("federation_rule_id".into(), json!(federation_rule_id));
    body.insert("organization_id".into(), json!(organization_id));
    if let Some(service_account_id) = service_account_id {
        body.insert("service_account_id".into(), json!(service_account_id));
    }
    if let Some(workspace_id) = workspace_id {
        body.insert("workspace_id".into(), json!(workspace_id));
    }
    let request = client.post(&endpoint).json(&Value::Object(body));
    let (status, bytes) = send_exchange(request, "anthropic_unavailable").await?;
    let body = parse_json_body(&bytes);
    if !(200..300).contains(&status) {
        if status == 429 || status >= 500 {
            return Err(ProviderError::new(
                "anthropic_unavailable",
                oauth_error_detail(body.as_ref(), status, &bytes),
            ));
        }
        let detail = oauth_error_detail(body.as_ref(), status, &bytes);
        if status == 400 || status == 404 || status == 422 {
            return Err(ProviderError::new("anthropic_config_invalid", detail));
        }
        return Err(ProviderError::new("anthropic_exchange_denied", detail));
    }
    let Some(body) = body else {
        return Err(ProviderError::new(
            "anthropic_unavailable",
            "Anthropic returned an unreadable token response",
        ));
    };
    let Some(scope) = body.get("scope").and_then(Value::as_str) else {
        return Err(ProviderError::new(
            "anthropic_scope_not_allowed",
            "Anthropic token response did not include a granted OAuth scope",
        ));
    };
    let scopes = scope.split_whitespace().collect::<Vec<_>>();
    if scopes.is_empty()
        || !scopes
            .iter()
            .all(|scope| matches!(*scope, "workspace:inference" | "workspace:developer"))
    {
        return Err(ProviderError::new(
            "anthropic_scope_not_allowed",
            "the federation rule granted an unsupported OAuth scope",
        ));
    }
    let token = body
        .get("access_token")
        .and_then(Value::as_str)
        .filter(|token| !token.is_empty())
        .map(str::to_string)
        .ok_or_else(|| {
            ProviderError::new(
                "anthropic_unavailable",
                "Anthropic returned no access token",
            )
        })?;
    let expires = body.get("expires_in").and_then(json_u64).ok_or_else(|| {
        ProviderError::new(
            "anthropic_unavailable",
            "Anthropic returned no token lifetime",
        )
    })?;
    lifetime_credential(token, expires, crate::asyncrt::mono_now()).map_err(|_| {
        ProviderError::new(
            "anthropic_unavailable",
            "Anthropic returned an invalid token lifetime",
        )
    })
}

// ---- OpenAI ---------------------------------------------------------------

async fn exchange_openai(
    client: &reqwest::Client,
    jwt: &str,
    identity_provider_id: &str,
    service_account_id: &str,
    endpoints: &ProviderEndpoints,
) -> Result<Credential, ProviderError> {
    let endpoint = format!(
        "{}/oauth/token",
        endpoints.openai_exchange_base.trim_end_matches('/')
    );
    let request = client.post(&endpoint).json(&json!({
        "grant_type": "urn:ietf:params:oauth:grant-type:token-exchange",
        "subject_token_type": "urn:ietf:params:oauth:token-type:jwt",
        "subject_token": jwt,
        "identity_provider_id": identity_provider_id,
        "service_account_id": service_account_id,
    }));
    let (status, bytes) = send_exchange(request, "openai_unavailable").await?;
    let body = parse_json_body(&bytes);
    if !(200..300).contains(&status) {
        if status == 429 || status >= 500 {
            return Err(ProviderError::new(
                "openai_unavailable",
                oauth_error_detail(body.as_ref(), status, &bytes),
            ));
        }
        let detail = oauth_error_detail(body.as_ref(), status, &bytes);
        let lower = oauth_error_context(body.as_ref(), &bytes).to_ascii_lowercase();
        if status == 404
            || lower.contains("identity provider")
            || lower.contains("service account")
            || lower.contains("mapping")
            || lower.contains("not found")
            || lower.contains("unknown")
            || lower.contains("invalid_request")
        {
            return Err(ProviderError::new("openai_config_invalid", detail));
        }
        return Err(ProviderError::new("openai_exchange_denied", detail));
    }
    let Some(body) = body else {
        return Err(ProviderError::new(
            "openai_unavailable",
            "OpenAI returned an unreadable token response",
        ));
    };
    let token = body
        .get("access_token")
        .and_then(Value::as_str)
        .filter(|token| !token.is_empty())
        .map(str::to_string)
        .ok_or_else(|| {
            ProviderError::new("openai_unavailable", "OpenAI returned no access token")
        })?;
    let lifetime = body
        .get("expires_in")
        .and_then(json_u64)
        .or_else(|| {
            let expires_at = body.get("expires_at").and_then(json_u64)?;
            let now = unix_now_secs();
            expires_at.checked_sub(now).filter(|seconds| *seconds > 0)
        })
        .ok_or_else(|| {
            ProviderError::new("openai_unavailable", "OpenAI returned no token lifetime")
        })?;
    lifetime_credential(token, lifetime, crate::asyncrt::mono_now()).map_err(|_| {
        ProviderError::new(
            "openai_unavailable",
            "OpenAI returned an invalid token lifetime",
        )
    })
}

// ---- request authentication ----------------------------------------------

pub(crate) fn apply_credentials(
    binding: &FederatedCredentialBinding,
    authorized: &AuthorizedRequest,
    credential: &Credential,
    method: &str,
    headers: &mut Vec<(String, String)>,
    has_body: bool,
) -> Result<(), ProviderError> {
    match &binding.provider {
        FederatedProvider::Aws { .. } => {
            let CredentialKind::Aws {
                access_key_id,
                secret_access_key,
                session_token,
            } = &credential.kind
            else {
                return Err(ProviderError::new(
                    "authorization_error",
                    "credential kind does not match the AWS binding",
                ));
            };
            let target = authorized.aws.as_ref().ok_or_else(|| {
                ProviderError::new("authorization_error", "AWS target metadata is missing")
            })?;
            sign_aws_request(
                target,
                authorized,
                access_key_id,
                secret_access_key,
                session_token,
                method,
                headers,
                has_body,
            )
        }
        FederatedProvider::Gcp { .. } => {
            let CredentialKind::Bearer { token } = &credential.kind else {
                return Err(ProviderError::new(
                    "authorization_error",
                    "credential kind does not match the GCP binding",
                ));
            };
            let header = if authorized.gcp_target_url {
                "x-serverless-authorization"
            } else {
                "authorization"
            };
            headers.retain(|(name, _)| !name.eq_ignore_ascii_case(header));
            headers.push((header.to_string(), format!("Bearer {token}")));
            Ok(())
        }
        FederatedProvider::Anthropic { .. } | FederatedProvider::OpenAi { .. } => {
            let CredentialKind::Bearer { token } = &credential.kind else {
                return Err(ProviderError::new(
                    "authorization_error",
                    "credential kind does not match the provider binding",
                ));
            };
            headers.retain(|(name, _)| !name.eq_ignore_ascii_case("authorization"));
            headers.push(("authorization".to_string(), format!("Bearer {token}")));
            Ok(())
        }
    }
}

#[allow(clippy::too_many_arguments)]
fn sign_aws_request(
    target: &AwsTarget,
    authorized: &AuthorizedRequest,
    access_key_id: &str,
    secret_access_key: &str,
    session_token: &str,
    method: &str,
    headers: &mut Vec<(String, String)>,
    has_body: bool,
) -> Result<(), ProviderError> {
    let url = Url::parse(&authorized.url)
        .map_err(|_| ProviderError::new("authorization_error", "AWS request URL is invalid"))?;
    let caller_hash = headers
        .iter()
        .find(|(name, _)| name.eq_ignore_ascii_case("x-amz-content-sha256"))
        .map(|(_, value)| value.trim().to_string());
    headers.retain(|(name, _)| {
        !name.eq_ignore_ascii_case("authorization")
            && !name.eq_ignore_ascii_case("host")
            && !name.eq_ignore_ascii_case("x-amz-date")
            && !name.eq_ignore_ascii_case("x-amz-security-token")
            && !name.eq_ignore_ascii_case("x-amz-content-sha256")
    });
    let payload_hash = match caller_hash {
        Some(value) if !value.is_empty() => value,
        Some(_) | None if !has_body => EMPTY_SHA256.to_string(),
        Some(_) | None if target.is_s3 => "UNSIGNED-PAYLOAD".to_string(),
        Some(_) | None => {
            return Err(ProviderError::new(
                "aws_payload_hash_required",
                "requests with a body to non-S3 AWS services need X-Amz-Content-Sha256",
            ))
        }
    };
    let (date_stamp, amz_date, unix_secs) = aws_date_now();
    let host = url
        .host_str()
        .ok_or_else(|| ProviderError::new("aws_host_not_allowed", "request URL has no host"))?
        .to_string();
    let host_header = if url.port().is_some() && url.port() != Some(443) {
        format!("{host}:{}", url.port().unwrap_or(443))
    } else {
        host
    };
    headers.push(("host".to_string(), host_header));
    headers.push(("x-amz-date".to_string(), amz_date.clone()));
    headers.push((
        "x-amz-security-token".to_string(),
        session_token.to_string(),
    ));
    headers.push(("x-amz-content-sha256".to_string(), payload_hash.clone()));

    let mut canonical = std::collections::BTreeMap::<String, Vec<String>>::new();
    for (name, value) in headers.iter() {
        let lower = name.to_ascii_lowercase();
        if matches!(
            lower.as_str(),
            "authorization"
                | "content-length"
                | "expect"
                | "connection"
                | "keep-alive"
                | "proxy-authenticate"
                | "proxy-authorization"
                | "te"
                | "trailer"
                | "transfer-encoding"
                | "upgrade"
        ) {
            continue;
        }
        canonical
            .entry(lower)
            .or_default()
            .push(normalize_header_value(value));
    }
    let signed_headers = canonical.keys().cloned().collect::<Vec<_>>().join(";");
    let mut canonical_headers = String::new();
    for (name, values) in &canonical {
        canonical_headers.push_str(name);
        canonical_headers.push(':');
        canonical_headers.push_str(&values.join(","));
        canonical_headers.push('\n');
    }
    let canonical_uri = canonical_uri(&url);
    let canonical_query = canonical_query(&url);
    let canonical_request = format!(
        "{}\n{}\n{}\n{}\n{}\n{}",
        method.to_ascii_uppercase(),
        canonical_uri,
        canonical_query,
        canonical_headers,
        signed_headers,
        payload_hash
    );
    let scope = format!(
        "{}/{}/{}/aws4_request",
        date_stamp, target.region, target.service
    );
    let string_to_sign = format!(
        "AWS4-HMAC-SHA256\n{}\n{}\n{}",
        amz_date,
        scope,
        hex::encode(Sha256::digest(canonical_request.as_bytes()))
    );
    let mut key = hmac_sha256(
        format!("AWS4{secret_access_key}").as_bytes(),
        date_stamp.as_bytes(),
    );
    key = hmac_sha256(&key, target.region.as_bytes());
    key = hmac_sha256(&key, target.service.as_bytes());
    key = hmac_sha256(&key, b"aws4_request");
    let signature = hex::encode(hmac_sha256(&key, string_to_sign.as_bytes()));
    let authorization = format!(
        "AWS4-HMAC-SHA256 Credential={access_key_id}/{scope}, SignedHeaders={signed_headers}, Signature={signature}"
    );
    headers.push(("authorization".to_string(), authorization));
    let _ = unix_secs;
    Ok(())
}

fn normalize_header_value(value: &str) -> String {
    value
        .trim()
        .split_ascii_whitespace()
        .collect::<Vec<_>>()
        .join(" ")
}

fn hmac_sha256(key: &[u8], data: &[u8]) -> Vec<u8> {
    let mut mac =
        <Hmac<Sha256> as hmac::KeyInit>::new_from_slice(key).expect("HMAC accepts any key length");
    mac.update(data);
    mac.finalize().into_bytes().to_vec()
}

fn canonical_uri(url: &Url) -> String {
    let raw = url.path();
    let rest = raw.strip_prefix('/').unwrap_or(raw);
    let mut out = String::from("/");
    for (index, raw_segment) in rest.split('/').enumerate() {
        if index > 0 {
            out.push('/');
        }
        let decoded =
            percent_decode(raw_segment).unwrap_or_else(|| raw_segment.as_bytes().to_vec());
        out.push_str(&aws_uri_encode(&decoded, true));
    }
    out
}

fn canonical_query(url: &Url) -> String {
    let Some(query) = url.query() else {
        return String::new();
    };
    let mut pairs = Vec::new();
    for part in query.split('&') {
        if part.is_empty() {
            continue;
        }
        let (raw_key, raw_value) = match part.split_once('=') {
            Some((key, value)) => (key, value),
            None => (part, ""),
        };
        let key = percent_decode(raw_key).unwrap_or_else(|| raw_key.as_bytes().to_vec());
        let value = percent_decode(raw_value).unwrap_or_else(|| raw_value.as_bytes().to_vec());
        pairs.push((aws_uri_encode(&key, true), aws_uri_encode(&value, true)));
    }
    pairs.sort();
    pairs
        .into_iter()
        .map(|(key, value)| format!("{key}={value}"))
        .collect::<Vec<_>>()
        .join("&")
}

fn aws_uri_encode(bytes: &[u8], encode_slash: bool) -> String {
    const HEX: &[u8; 16] = b"0123456789ABCDEF";
    let mut out = String::with_capacity(bytes.len());
    for &byte in bytes {
        if byte.is_ascii_alphanumeric() || matches!(byte, b'-' | b'_' | b'.' | b'~') {
            out.push(byte as char);
        } else if byte == b'/' && !encode_slash {
            out.push('/');
        } else {
            out.push('%');
            out.push(HEX[(byte >> 4) as usize] as char);
            out.push(HEX[(byte & 0x0f) as usize] as char);
        }
    }
    out
}

fn unix_now_secs() -> u64 {
    u64::try_from(crate::asyncrt::wall_ms().max(0) / 1_000).unwrap_or(0)
}

fn aws_date_now() -> (String, String, u64) {
    let secs = unix_now_secs();
    let days = (secs / 86_400) as i64;
    let seconds_of_day = secs % 86_400;
    let hour = seconds_of_day / 3600;
    let minute = (seconds_of_day % 3600) / 60;
    let second = seconds_of_day % 60;
    let (year, month, day) = civil_from_days(days);
    let date_stamp = format!("{year:04}{month:02}{day:02}");
    let amz_date = format!("{date_stamp}T{hour:02}{minute:02}{second:02}Z");
    (date_stamp, amz_date, secs)
}

/// Howard Hinnant's civil-from-days algorithm for the UTC calendar.
fn civil_from_days(days_since_epoch: i64) -> (i64, u32, u32) {
    let z = days_since_epoch + 719_468;
    let era = if z >= 0 { z } else { z - 146_096 } / 146_097;
    let doe = z - era * 146_097;
    let yoe = (doe - doe / 1_460 + doe / 36_524 - doe / 146_096) / 365;
    let y = yoe + era * 400;
    let doy = doe - (365 * yoe + yoe / 4 - yoe / 100);
    let mp = (5 * doy + 2) / 153;
    let d = doy - (153 * mp + 2) / 5 + 1;
    let m = if mp < 10 { mp + 3 } else { mp - 9 };
    let y = if m <= 2 { y + 1 } else { y };
    (y, m as u32, d as u32)
}

#[cfg(test)]
mod tests {
    use super::*;

    fn aws_binding() -> FederatedCredentialBinding {
        FederatedCredentialBinding {
            environment: "AWS".into(),
            provider: FederatedProvider::Aws {
                role_arn: "arn:aws:iam::123456789012:role/demo".into(),
                region: "us-east-1".into(),
                audience: "sts.amazonaws.com".into(),
            },
        }
    }

    #[test]
    fn aws_host_policy_derives_service_and_region() {
        let binding = aws_binding();
        let authorized = authorize_request(
            &binding,
            "GET",
            "https://orders-bucket.s3.eu-west-1.amazonaws.com/latest.json?X-Amz-Signature=drop&keep=1",
            &[
                ("Authorization".into(), "Bearer secret".into()),
                ("X-Amz-Date".into(), "old".into()),
                ("X-Amz-Content-Sha256".into(), "abc".into()),
                ("X-Trace".into(), "keep".into()),
            ],
        )
        .unwrap();
        let target = authorized.aws.as_ref().unwrap();
        assert_eq!(target.service, "s3");
        assert_eq!(target.region, "eu-west-1");
        assert!(target.is_s3);
        assert_eq!(authorized.headers.len(), 2);
        assert!(authorized.headers.iter().any(|(n, _)| n == "X-Trace"));
        assert!(!authorized.url.contains("X-Amz-Signature"));
        assert!(authorized.url.contains("keep=1"));
        assert_eq!(
            authorize_request(&binding, "GET", "https://sts.eu-west-1.amazonaws.com/", &[])
                .unwrap_err()
                .code,
            "aws_host_not_allowed"
        );
        let dualstack = authorize_request(
            &binding,
            "GET",
            "https://bucket.s3.dualstack.eu-west-1.amazonaws.com/key",
            &[],
        )
        .unwrap();
        let target = dualstack.aws.as_ref().unwrap();
        assert_eq!(target.service, "s3");
        assert_eq!(target.region, "eu-west-1");
        assert!(target.is_s3);
        assert_eq!(
            authorize_request(&binding, "GET", "https://example.com/", &[])
                .unwrap_err()
                .code,
            "aws_host_not_allowed"
        );
        assert_eq!(
            authorize_request(&binding, "GET", "https://api.example.api.aws/", &[])
                .unwrap_err()
                .code,
            "aws_service_unknown"
        );
        let global = authorize_request(&binding, "GET", "https://iam.amazonaws.com/", &[]).unwrap();
        assert_eq!(global.aws.as_ref().unwrap().service, "iam");
        assert_eq!(global.aws.as_ref().unwrap().region, "us-east-1");
    }

    #[test]
    fn aws_sigv4_matches_a_known_vector_components() {
        // AWS documentation's canonical request example values are checked
        // through the helpers without depending on wall-clock time.
        let url = Url::parse(
            "https://examplebucket.s3.amazonaws.com/test.txt?uploads=&prefix=%20&marker=a%2Fb",
        )
        .unwrap();
        assert_eq!(canonical_uri(&url), "/test.txt");
        assert_eq!(canonical_query(&url), "marker=a%2Fb&prefix=%20&uploads=");
        assert_eq!(normalize_header_value("  a   b\tc "), "a b c");
        assert_eq!(
            hex::encode(hmac_sha256(
                b"key",
                b"The quick brown fox jumps over the lazy dog"
            )),
            "f7bc83f430538424b13298e6aa6fb143ef4d59a14946175997479dbc2d1a3cd8"
        );
        assert_eq!(civil_from_days(0), (1970, 1, 1));
        assert_eq!(civil_from_days(20_513), (2026, 3, 1));
    }

    #[test]
    fn gcp_anthropic_and_openai_host_and_path_policies() {
        let gcp = FederatedCredentialBinding {
            environment: "GCP".into(),
            provider: FederatedProvider::Gcp {
                workload_identity_provider:
                    "projects/123456789012/locations/global/workloadIdentityPools/workers/providers/cello"
                        .into(),
                service_account: None,
                scopes: vec![GCP_DEFAULT_SCOPE.into()],
                subject: None,
                target_url: None,
                audience:
                    "https://iam.googleapis.com/projects/123456789012/locations/global/workloadIdentityPools/workers/providers/cello"
                        .into(),
            },
        };
        let authorized = authorize_request(
            &gcp,
            "GET",
            "https://bigquery.googleapis.com/bigquery/v2/projects/p/queries?key=drop&access_token=drop&keep=1",
            &[
                ("Authorization".into(), "Bearer old".into()),
                ("X-Goog-Api-Key".into(), "drop".into()),
                ("X-Trace".into(), "keep".into()),
            ],
        )
        .unwrap();
        assert!(authorized.headers.iter().all(|(n, _)| n == "X-Trace"));
        assert!(authorized.url.contains("keep=1"));
        assert!(!authorized.url.contains("key=drop"));
        assert_eq!(
            authorize_request(&gcp, "GET", "https://sts.googleapis.com/v1/token", &[])
                .unwrap_err()
                .code,
            "gcp_host_not_allowed"
        );
        assert_eq!(
            authorize_request(&gcp, "GET", "https://iamcredentials.googleapis.com/", &[])
                .unwrap_err()
                .code,
            "gcp_host_not_allowed"
        );
        assert_eq!(
            authorize_request(&gcp, "GET", "https://example.com/", &[])
                .unwrap_err()
                .code,
            "gcp_host_not_allowed"
        );

        let anthropic = FederatedCredentialBinding {
            environment: "CLAUDE".into(),
            provider: FederatedProvider::Anthropic {
                organization_id: "00000000-0000-0000-0000-000000000000".into(),
                federation_rule_id: "fdrl_ok".into(),
                workspace_id: None,
                service_account_id: None,
                audience: "https://api.anthropic.com".into(),
            },
        };
        let authorized = authorize_request(
            &anthropic,
            "POST",
            "https://api.anthropic.com/v1/messages?keep=1",
            &[
                ("Authorization".into(), "Bearer x".into()),
                ("X-Api-Key".into(), "x".into()),
                ("Content-Type".into(), "application/json".into()),
            ],
        )
        .unwrap();
        assert_eq!(
            authorized.headers,
            vec![("Content-Type".into(), "application/json".into())]
        );
        assert_eq!(
            authorize_request(
                &anthropic,
                "POST",
                "https://api.anthropic.com/v1/oauth/token",
                &[]
            )
            .unwrap_err()
            .code,
            "anthropic_path_not_allowed"
        );
        assert_eq!(
            authorize_request(
                &anthropic,
                "POST",
                "https://api.anthropic.com/v1/organizations/x",
                &[]
            )
            .unwrap_err()
            .code,
            "anthropic_path_not_allowed"
        );
        assert_eq!(
            authorize_request(
                &anthropic,
                "POST",
                "https://api.anthropic.com/v1%2Foauth/token",
                &[]
            )
            .unwrap_err()
            .code,
            "anthropic_path_not_allowed"
        );
        assert!(authorize_request(
            &anthropic,
            "GET",
            "https://api.anthropic.com/v1/models",
            &[]
        )
        .is_ok());

        let openai = FederatedCredentialBinding {
            environment: "OPENAI".into(),
            provider: FederatedProvider::OpenAi {
                identity_provider_id: "idp_ok".into(),
                service_account_id: "sa_ok".into(),
                audience: "https://api.openai.com/v1".into(),
            },
        };
        assert!(authorize_request(&openai, "GET", "https://api.openai.com/v1/models", &[]).is_ok());
        for path in [
            "/v1/organization/settings",
            "/v1/realtime/client_secrets",
            "/v1/realtime/sessions",
            "/v1/realtime/transcription_sessions",
            "/v1/chatkit/sessions",
        ] {
            assert_eq!(
                authorize_request(
                    &openai,
                    "POST",
                    &format!("https://api.openai.com{path}"),
                    &[]
                )
                .unwrap_err()
                .code,
                "openai_path_not_allowed",
                "{path}"
            );
        }
        assert_eq!(
            authorize_request(&openai, "GET", "https://example.com/v1/models", &[])
                .unwrap_err()
                .code,
            "openai_host_not_allowed"
        );
    }

    #[test]
    fn apply_credentials_sets_bearer_and_aws_headers() {
        let anthropic = FederatedCredentialBinding {
            environment: "CLAUDE".into(),
            provider: FederatedProvider::Anthropic {
                organization_id: "00000000-0000-0000-0000-000000000000".into(),
                federation_rule_id: "fdrl_ok".into(),
                workspace_id: None,
                service_account_id: None,
                audience: "https://api.anthropic.com".into(),
            },
        };
        let authorized = authorize_request(
            &anthropic,
            "GET",
            "https://api.anthropic.com/v1/models",
            &[],
        )
        .unwrap();
        let now = crate::asyncrt::mono_now();
        let credential = Credential {
            kind: CredentialKind::Bearer {
                token: "sk-ant-oat01-test".into(),
            },
            issued_at: now,
            refresh_at: now + Duration::from_secs(60),
            expires_at: now + Duration::from_secs(120),
        };
        let mut headers = Vec::new();
        apply_credentials(
            &anthropic,
            &authorized,
            &credential,
            "GET",
            &mut headers,
            false,
        )
        .unwrap();
        assert_eq!(
            headers,
            vec![(
                "authorization".to_string(),
                "Bearer sk-ant-oat01-test".to_string()
            )]
        );

        let aws = aws_binding();
        let authorized = authorize_request(
            &aws,
            "PUT",
            "https://orders-bucket.s3.eu-west-1.amazonaws.com/key",
            &[("Content-Type".into(), "text/plain".into())],
        )
        .unwrap();
        let now = crate::asyncrt::mono_now();
        let credential = Credential {
            kind: CredentialKind::Aws {
                access_key_id: "ASIAEXAMPLE".into(),
                secret_access_key: "secret".into(),
                session_token: "token".into(),
            },
            issued_at: now,
            refresh_at: now + Duration::from_secs(60),
            expires_at: now + Duration::from_secs(120),
        };
        let mut headers = authorized.headers.clone();
        apply_credentials(&aws, &authorized, &credential, "PUT", &mut headers, true).unwrap();
        assert!(headers.iter().any(|(n, v)| n == "authorization"
            && v.starts_with("AWS4-HMAC-SHA256 Credential=ASIAEXAMPLE/")));
        assert!(headers
            .iter()
            .any(|(n, v)| n == "x-amz-content-sha256" && v == "UNSIGNED-PAYLOAD"));
        assert!(headers
            .iter()
            .any(|(n, v)| n == "x-amz-security-token" && v == "token"));

        let non_s3 = FederatedCredentialBinding {
            environment: "DYNAMO".into(),
            provider: FederatedProvider::Aws {
                role_arn: "arn:aws:iam::123456789012:role/demo".into(),
                region: "us-east-1".into(),
                audience: "sts.amazonaws.com".into(),
            },
        };
        let authorized = authorize_request(
            &non_s3,
            "POST",
            "https://dynamodb.us-east-1.amazonaws.com/",
            &[],
        )
        .unwrap();
        let mut headers = authorized.headers.clone();
        let error = apply_credentials(
            &non_s3,
            &authorized,
            &credential,
            "POST",
            &mut headers,
            true,
        )
        .unwrap_err();
        assert_eq!(error.code, "aws_payload_hash_required");
    }

    struct MockReply {
        status: u16,
        body: String,
    }

    fn mock_reply(status: u16, body: impl Into<String>) -> MockReply {
        MockReply {
            status,
            body: body.into(),
        }
    }

    fn find_subslice(haystack: &[u8], needle: &[u8]) -> Option<usize> {
        haystack
            .windows(needle.len())
            .position(|window| window == needle)
    }

    #[allow(clippy::disallowed_methods)] // Mock provider server runs outside the node execution domain.
    async fn mock_server(
        replies: Vec<MockReply>,
    ) -> (String, tokio::task::JoinHandle<Vec<String>>) {
        use tokio::io::{AsyncReadExt as _, AsyncWriteExt as _};
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let address = listener.local_addr().unwrap();
        let handle = tokio::spawn(async move {
            let mut requests = Vec::new();
            for reply in replies {
                let Ok((mut socket, _)) = listener.accept().await else {
                    break;
                };
                let mut buffer = Vec::new();
                let mut header_end = None;
                let mut content_length = 0_usize;
                let mut chunk = [0_u8; 4096];
                loop {
                    let read = socket.read(&mut chunk).await.unwrap_or(0);
                    if read == 0 {
                        break;
                    }
                    buffer.extend_from_slice(&chunk[..read]);
                    if header_end.is_none() {
                        if let Some(position) = find_subslice(&buffer, b"\r\n\r\n") {
                            header_end = Some(position + 4);
                            let headers = String::from_utf8_lossy(&buffer[..position]);
                            for line in headers.lines() {
                                let lower = line.to_ascii_lowercase();
                                if let Some(value) = lower.strip_prefix("content-length:") {
                                    content_length = value.trim().parse().unwrap_or(0);
                                }
                            }
                        }
                    }
                    if let Some(end) = header_end {
                        if buffer.len() >= end + content_length {
                            break;
                        }
                    }
                }
                requests.push(String::from_utf8_lossy(&buffer).into_owned());
                let reason = match reply.status {
                    200 => "OK",
                    400 => "Bad Request",
                    401 => "Unauthorized",
                    403 => "Forbidden",
                    404 => "Not Found",
                    _ => "Response",
                };
                let response = format!(
                    "HTTP/1.1 {} {}\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{}",
                    reply.status,
                    reason,
                    reply.body.len(),
                    reply.body
                );
                let _ = socket.write_all(response.as_bytes()).await;
                let _ = socket.shutdown().await;
            }
            requests
        });
        (format!("http://{address}"), handle)
    }

    fn test_client() -> reqwest::Client {
        reqwest::Client::builder()
            .no_proxy()
            .redirect(reqwest::redirect::Policy::none())
            .build()
            .unwrap()
    }

    fn identity() -> Identity {
        Identity {
            worker_id: "0123456789abcdef0123456789abcdef".into(),
            subject: "worker:0123456789abcdef0123456789abcdef".into(),
            federated_issuer:
                "https://cello.example/_cello/oidc/accounts/0123456789abcdef0123456789abcdef/federated"
                    .into(),
        }
    }

    #[tokio::test]
    async fn aws_exchange_and_denial_shapes() {
        let xml = r#"<AssumeRoleWithWebIdentityResponse><AssumeRoleWithWebIdentityResult><Credentials><AccessKeyId>ASIA123</AccessKeyId><SecretAccessKey>secret</SecretAccessKey><SessionToken>session</SessionToken><Expiration>2030-01-01T00:00:00Z</Expiration></Credentials></AssumeRoleWithWebIdentityResult></AssumeRoleWithWebIdentityResponse>"#;
        let (base, handle) = mock_server(vec![mock_reply(200, xml)]).await;
        let endpoints = ProviderEndpoints {
            aws_sts_base: base,
            ..ProviderEndpoints::production()
        };
        let credential = exchange_credentials(
            &test_client(),
            &aws_binding(),
            &identity(),
            "jwt-token",
            &endpoints,
        )
        .await
        .unwrap();
        let CredentialKind::Aws {
            access_key_id,
            secret_access_key,
            session_token,
        } = credential.kind
        else {
            panic!("expected AWS credentials");
        };
        assert_eq!(access_key_id, "ASIA123");
        assert_eq!(secret_access_key, "secret");
        assert_eq!(session_token, "session");
        let requests = handle.await.unwrap();
        assert!(requests[0].starts_with("POST / HTTP/1.1"));
        assert!(requests[0].contains("Action=AssumeRoleWithWebIdentity"));
        assert!(requests[0].contains("RoleSessionName=worker-0123456789abcdef0123456789abcdef"));
        assert!(requests[0].contains("WebIdentityToken=jwt-token"));
        assert!(requests[0].contains("DurationSeconds=900"));

        let denied = r#"<ErrorResponse><Error><Code>IDPRejectedClaim</Code><Message>denied</Message></Error><RequestId>req-1</RequestId></ErrorResponse>"#;
        let (base, _handle) = mock_server(vec![mock_reply(400, denied)]).await;
        let endpoints = ProviderEndpoints {
            aws_sts_base: base,
            ..ProviderEndpoints::production()
        };
        let error = exchange_credentials(
            &test_client(),
            &aws_binding(),
            &identity(),
            "jwt-token",
            &endpoints,
        )
        .await
        .unwrap_err();
        assert_eq!(error.code, "aws_assume_role_denied");
        assert!(error.message.contains("iss="));
        assert!(error
            .message
            .contains("sub=worker:0123456789abcdef0123456789abcdef"));
        assert!(error.message.contains("aud=sts.amazonaws.com"));

        let (base, _handle) = mock_server(vec![mock_reply(
            500,
            r#"<ErrorResponse><Error><Code>EchoedTokenValue</Code><Message>jwt-token</Message></Error><RequestId>req-secret</RequestId></ErrorResponse>"#,
        )])
        .await;
        let endpoints = ProviderEndpoints {
            aws_sts_base: base,
            ..ProviderEndpoints::production()
        };
        let error = exchange_credentials(
            &test_client(),
            &aws_binding(),
            &identity(),
            "jwt-token",
            &endpoints,
        )
        .await
        .unwrap_err();
        assert_eq!(error.code, "aws_unavailable");
        assert!(!error.message.contains("EchoedTokenValue"));
        assert!(!error.message.contains("req-secret"));
    }

    #[tokio::test]
    async fn gcp_direct_and_impersonation_exchanges() {
        let (base, handle) = mock_server(vec![mock_reply(
            200,
            r#"{"access_token":"gcp-token","issued_token_type":"urn:ietf:params:oauth:token-type:access_token","token_type":"Bearer","expires_in":3600}"#,
        )])
        .await;
        let gcp = FederatedCredentialBinding {
            environment: "GCP".into(),
            provider: FederatedProvider::Gcp {
                workload_identity_provider:
                    "projects/123456789012/locations/global/workloadIdentityPools/workers/providers/cello"
                        .into(),
                service_account: None,
                scopes: vec![GCP_DEFAULT_SCOPE.into()],
                subject: None,
                target_url: None,
                audience:
                    "https://iam.googleapis.com/projects/123456789012/locations/global/workloadIdentityPools/workers/providers/cello"
                        .into(),
            },
        };
        let endpoints = ProviderEndpoints {
            gcp_sts_base: base.clone(),
            ..ProviderEndpoints::production()
        };
        let credential =
            exchange_credentials(&test_client(), &gcp, &identity(), "jwt-token", &endpoints)
                .await
                .unwrap();
        assert!(matches!(
            credential.kind,
            CredentialKind::Bearer { ref token } if token == "gcp-token"
        ));
        let requests = handle.await.unwrap();
        assert!(requests[0].starts_with("POST /v1/token HTTP/1.1"));
        assert!(requests[0]
            .contains("\"grantType\":\"urn:ietf:params:oauth:grant-type:token-exchange\""));
        assert!(requests[0].contains("\"audience\":\"//iam.googleapis.com/projects/123456789012/locations/global/workloadIdentityPools/workers/providers/cello\""));
        assert!(requests[0].contains("\"subjectToken\":\"jwt-token\""));

        let now_secs = crate::asyncrt::wall_ms().max(0) as u64 / 1_000;
        let expire_secs = now_secs + 1800;
        let days = expire_secs / 86_400;
        let day_secs = expire_secs % 86_400;
        let (year, month, day) = civil_from_days(days as i64);
        let expire_time = format!(
            "{year:04}-{month:02}-{day:02}T{:02}:{:02}:{:02}Z",
            day_secs / 3600,
            (day_secs % 3600) / 60,
            day_secs % 60
        );
        let (base, handle) = mock_server(vec![
            mock_reply(200, r#"{"access_token":"sts-token","expires_in":3600}"#),
            mock_reply(
                200,
                serde_json::json!({
                    "accessToken": "impersonated-token",
                    "expireTime": expire_time,
                })
                .to_string(),
            ),
        ])
        .await;
        let gcp = FederatedCredentialBinding {
            environment: "GCP".into(),
            provider: FederatedProvider::Gcp {
                workload_identity_provider:
                    "projects/123456789012/locations/global/workloadIdentityPools/workers/providers/cello"
                        .into(),
                service_account: Some("analytics@my-project.iam.gserviceaccount.com".into()),
                scopes: vec!["https://www.googleapis.com/auth/bigquery".into()],
                subject: None,
                target_url: None,
                audience:
                    "https://iam.googleapis.com/projects/123456789012/locations/global/workloadIdentityPools/workers/providers/cello"
                        .into(),
            },
        };
        let endpoints = ProviderEndpoints {
            gcp_sts_base: base.clone(),
            gcp_iamcredentials_base: base.clone(),
            ..ProviderEndpoints::production()
        };
        let credential =
            exchange_credentials(&test_client(), &gcp, &identity(), "jwt-token", &endpoints)
                .await
                .unwrap();
        assert!(matches!(
            credential.kind,
            CredentialKind::Bearer { ref token } if token == "impersonated-token"
        ));
        let requests = handle.await.unwrap();
        assert!(
            requests[0].contains("\"scope\":\"https://www.googleapis.com/auth/cloud-platform\"")
        );
        assert!(!requests[0].contains("\"scope\":\"https://www.googleapis.com/auth/bigquery\""));
        assert!(requests[1].starts_with(
            "POST /v1/projects/-/serviceAccounts/analytics@my-project.iam.gserviceaccount.com:generateAccessToken HTTP/1.1"
        ));
        assert!(requests[1]
            .to_ascii_lowercase()
            .contains("authorization: bearer sts-token\r\n"));
        assert!(requests[1].contains("\"scope\":[\"https://www.googleapis.com/auth/bigquery\"]"));
        let lifetime = credential
            .expires_at
            .saturating_duration_since(credential.issued_at);
        assert!(
            lifetime >= Duration::from_secs(1_790) && lifetime <= Duration::from_secs(1_810),
            "IAM expiry should come from expireTime, got {lifetime:?}"
        );

        let (base, _handle) = mock_server(vec![
            mock_reply(200, r#"{"access_token":"sts-token","expires_in":3600}"#),
            mock_reply(
                200,
                r#"{"accessToken":"old-token","expireTime":"2000-01-01T00:00:00Z"}"#,
            ),
        ])
        .await;
        let endpoints = ProviderEndpoints {
            gcp_sts_base: base.clone(),
            gcp_iamcredentials_base: base,
            ..ProviderEndpoints::production()
        };
        let error =
            exchange_credentials(&test_client(), &gcp, &identity(), "jwt-token", &endpoints)
                .await
                .unwrap_err();
        assert_eq!(error.code, "gcp_unavailable");
    }

    #[tokio::test]
    async fn gcp_target_url_sends_id_token_header() {
        let (base, _handle) = mock_server(vec![
            mock_reply(200, r#"{"access_token":"sts-token","expires_in":3600}"#),
            mock_reply(200, r#"{"token":"id-token"}"#),
        ])
        .await;
        let gcp = FederatedCredentialBinding {
            environment: "GCP".into(),
            provider: FederatedProvider::Gcp {
                workload_identity_provider:
                    "projects/123456789012/locations/global/workloadIdentityPools/workers/providers/cello"
                        .into(),
                service_account: Some("svc@my-project.iam.gserviceaccount.com".into()),
                scopes: Vec::new(),
                subject: None,
                target_url: Some("https://orders-123456789012.us-central1.run.app".into()),
                audience:
                    "https://iam.googleapis.com/projects/123456789012/locations/global/workloadIdentityPools/workers/providers/cello"
                        .into(),
            },
        };
        let endpoints = ProviderEndpoints {
            gcp_sts_base: base.clone(),
            gcp_iamcredentials_base: base,
            ..ProviderEndpoints::production()
        };
        let credential =
            exchange_credentials(&test_client(), &gcp, &identity(), "jwt-token", &endpoints)
                .await
                .unwrap();
        let authorized = authorize_request(
            &gcp,
            "GET",
            "https://orders-123456789012.us-central1.run.app/private?access_token=caller&keep=1",
            &[
                ("Authorization".into(), "caller-auth".into()),
                ("X-Serverless-Authorization".into(), "old".into()),
            ],
        )
        .unwrap();
        assert_eq!(authorized.headers.len(), 1);
        assert_eq!(authorized.headers[0].0, "Authorization");
        assert!(!authorized.url.contains("access_token"));
        assert!(authorized.url.contains("keep=1"));
        let mut headers = authorized.headers.clone();
        apply_credentials(&gcp, &authorized, &credential, "GET", &mut headers, false).unwrap();
        assert!(headers
            .iter()
            .any(|(n, v)| n == "x-serverless-authorization" && v == "Bearer id-token"));
        assert!(headers
            .iter()
            .any(|(n, v)| n == "Authorization" && v == "caller-auth"));
    }

    #[tokio::test]
    async fn anthropic_and_openai_exchange_shapes() {
        let (base, handle) = mock_server(vec![mock_reply(
            200,
            r#"{"access_token":"sk-ant-oat01-token","token_type":"Bearer","expires_in":3600,"scope":"workspace:inference"}"#,
        )])
        .await;
        let anthropic = FederatedCredentialBinding {
            environment: "CLAUDE".into(),
            provider: FederatedProvider::Anthropic {
                organization_id: "00000000-0000-0000-0000-000000000000".into(),
                federation_rule_id: "fdrl_01example".into(),
                workspace_id: Some("wrkspc_01example".into()),
                service_account_id: Some("svac_01example".into()),
                audience: "https://api.anthropic.com".into(),
            },
        };
        let endpoints = ProviderEndpoints {
            anthropic_exchange_base: base,
            ..ProviderEndpoints::production()
        };
        let credential = exchange_credentials(
            &test_client(),
            &anthropic,
            &identity(),
            "jwt-token",
            &endpoints,
        )
        .await
        .unwrap();
        assert!(matches!(
            credential.kind,
            CredentialKind::Bearer { ref token } if token == "sk-ant-oat01-token"
        ));
        let requests = handle.await.unwrap();
        assert!(requests[0].starts_with("POST /v1/oauth/token HTTP/1.1"));
        assert!(
            requests[0].contains("\"grant_type\":\"urn:ietf:params:oauth:grant-type:jwt-bearer\"")
        );
        assert!(requests[0].contains("\"assertion\":\"jwt-token\""));
        assert!(requests[0].contains("\"federation_rule_id\":\"fdrl_01example\""));
        assert!(requests[0].contains("\"workspace_id\":\"wrkspc_01example\""));
        assert!(requests[0].contains("\"service_account_id\":\"svac_01example\""));

        let (base, _handle) = mock_server(vec![mock_reply(
            200,
            r#"{"access_token":"token","expires_in":3600,"scope":"org:admin"}"#,
        )])
        .await;
        let endpoints = ProviderEndpoints {
            anthropic_exchange_base: base,
            ..ProviderEndpoints::production()
        };
        let error = exchange_credentials(
            &test_client(),
            &anthropic,
            &identity(),
            "jwt-token",
            &endpoints,
        )
        .await
        .unwrap_err();
        assert_eq!(error.code, "anthropic_scope_not_allowed");

        let (base, _handle) = mock_server(vec![mock_reply(
            200,
            r#"{"access_token":"token","expires_in":3600}"#,
        )])
        .await;
        let endpoints = ProviderEndpoints {
            anthropic_exchange_base: base,
            ..ProviderEndpoints::production()
        };
        let error = exchange_credentials(
            &test_client(),
            &anthropic,
            &identity(),
            "jwt-token",
            &endpoints,
        )
        .await
        .unwrap_err();
        assert_eq!(
            error.code, "anthropic_scope_not_allowed",
            "a missing scope must fail closed"
        );

        let (base, _handle) = mock_server(vec![mock_reply(
            400,
            r#"{"error":"invalid_request","error_description":"assertion jwt-token rejected"}"#,
        )])
        .await;
        let endpoints = ProviderEndpoints {
            anthropic_exchange_base: base,
            ..ProviderEndpoints::production()
        };
        let error = exchange_credentials(
            &test_client(),
            &anthropic,
            &identity(),
            "jwt-token",
            &endpoints,
        )
        .await
        .unwrap_err();
        assert_eq!(error.code, "anthropic_config_invalid");
        assert!(
            !error.message.contains("jwt-token"),
            "provider error detail must not echo the federated JWT: {}",
            error.message
        );

        let (base, handle) = mock_server(vec![mock_reply(
            200,
            r#"{"access_token":"oa-token","token_type":"Bearer","expires_in":3600}"#,
        )])
        .await;
        let openai = FederatedCredentialBinding {
            environment: "OPENAI".into(),
            provider: FederatedProvider::OpenAi {
                identity_provider_id: "idp_123".into(),
                service_account_id: "sa_123".into(),
                audience: "https://api.openai.com/v1".into(),
            },
        };
        let endpoints = ProviderEndpoints {
            openai_exchange_base: base,
            ..ProviderEndpoints::production()
        };
        let credential = exchange_credentials(
            &test_client(),
            &openai,
            &identity(),
            "jwt-token",
            &endpoints,
        )
        .await
        .unwrap();
        assert!(matches!(
            credential.kind,
            CredentialKind::Bearer { ref token } if token == "oa-token"
        ));
        let requests = handle.await.unwrap();
        assert!(requests[0].starts_with("POST /oauth/token HTTP/1.1"));
        assert!(requests[0]
            .contains("\"grant_type\":\"urn:ietf:params:oauth:grant-type:token-exchange\""));
        assert!(requests[0].contains("\"subject_token\":\"jwt-token\""));
        assert!(requests[0].contains("\"identity_provider_id\":\"idp_123\""));
        assert!(requests[0].contains("\"service_account_id\":\"sa_123\""));

        let (base, _handle) = mock_server(vec![mock_reply(
            404,
            r#"{"error":{"code":"not_found","message":"identity provider not found"}}"#,
        )])
        .await;
        let endpoints = ProviderEndpoints {
            openai_exchange_base: base,
            ..ProviderEndpoints::production()
        };
        let error = exchange_credentials(
            &test_client(),
            &openai,
            &identity(),
            "jwt-token",
            &endpoints,
        )
        .await
        .unwrap_err();
        assert_eq!(error.code, "openai_config_invalid");
    }

    #[test]
    fn credential_lifetimes_are_bounded() {
        let now = crate::asyncrt::mono_now();
        assert!(lifetime_credential("t".into(), 0, now).is_err());
        assert!(lifetime_credential("t".into(), MAX_CREDENTIAL_LIFETIME_SECONDS + 1, now).is_err());
        assert!(lifetime_credential("t".into(), MAX_CREDENTIAL_LIFETIME_SECONDS, now).is_ok());
    }

    #[test]
    fn non_aws_providers_strip_host_and_hop_by_hop_headers() {
        let headers = vec![
            ("Host".into(), "attacker.example".into()),
            ("Connection".into(), "keep-alive, X-Nominated".into()),
            ("Content-Length".into(), "4".into()),
            ("Transfer-Encoding".into(), "chunked".into()),
            ("Proxy-Authorization".into(), "secret".into()),
            ("X-Nominated".into(), "secret".into()),
            ("X-Trace".into(), "keep".into()),
        ];
        let gcp = FederatedCredentialBinding {
            environment: "GCP".into(),
            provider: FederatedProvider::Gcp {
                workload_identity_provider:
                    "projects/123456789012/locations/global/workloadIdentityPools/workers/providers/cello"
                        .into(),
                service_account: None,
                scopes: vec![GCP_DEFAULT_SCOPE.into()],
                subject: None,
                target_url: None,
                audience:
                    "https://iam.googleapis.com/projects/123456789012/locations/global/workloadIdentityPools/workers/providers/cello"
                        .into(),
            },
        };
        let anthropic = FederatedCredentialBinding {
            environment: "CLAUDE".into(),
            provider: FederatedProvider::Anthropic {
                organization_id: "00000000-0000-0000-0000-000000000000".into(),
                federation_rule_id: "fdrl_ok".into(),
                workspace_id: None,
                service_account_id: None,
                audience: "https://api.anthropic.com".into(),
            },
        };
        let openai = FederatedCredentialBinding {
            environment: "OPENAI".into(),
            provider: FederatedProvider::OpenAi {
                identity_provider_id: "idp_123".into(),
                service_account_id: "sa_123".into(),
                audience: "https://api.openai.com/v1".into(),
            },
        };
        for (binding, url) in [
            (&gcp, "https://storage.googleapis.com/bucket/object"),
            (&anthropic, "https://api.anthropic.com/v1/models"),
            (&openai, "https://api.openai.com/v1/models"),
        ] {
            let authorized = authorize_request(binding, "POST", url, &headers).unwrap();
            assert_eq!(
                authorized.headers,
                vec![("X-Trace".to_string(), "keep".to_string())],
                "provider {} forwarded forbidden headers",
                binding.environment
            );
        }
    }
}
