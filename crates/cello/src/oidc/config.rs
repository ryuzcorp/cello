// Copyright 2026 Ryuz Corp. Apache-2.0 license.

//! Configuration and manifest shapes for OIDC token and federated credential
//! bindings. Validation lives here so `cello deploy` and the serving node
//! reject the same configurations for the same reasons.

use anyhow::{anyhow, bail};
use serde_json::{json, Map, Value};

pub const OIDC_TOKENS_BINDING_TYPE: &str = "oidc_tokens";
pub const FEDERATED_CREDENTIALS_BINDING_TYPE: &str = "federated_credentials";

#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
pub enum OidcSigningAlg {
    Es256,
    Rs256,
}

impl OidcSigningAlg {
    pub fn as_str(self) -> &'static str {
        match self {
            Self::Es256 => "ES256",
            Self::Rs256 => "RS256",
        }
    }

    pub fn parse(value: &str) -> Option<Self> {
        match value {
            "ES256" => Some(Self::Es256),
            "RS256" => Some(Self::Rs256),
            _ => None,
        }
    }
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct OidcTokenBinding {
    pub environment: String,
    pub audience: String,
    pub alg: OidcSigningAlg,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct FederatedCredentialBinding {
    pub environment: String,
    pub provider: FederatedProvider,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub enum FederatedProvider {
    Aws {
        role_arn: String,
        region: String,
        audience: String,
    },
    Gcp {
        workload_identity_provider: String,
        service_account: Option<String>,
        scopes: Vec<String>,
        subject: Option<String>,
        target_url: Option<String>,
        audience: String,
    },
    Anthropic {
        organization_id: String,
        federation_rule_id: String,
        workspace_id: Option<String>,
        service_account_id: Option<String>,
        audience: String,
    },
    OpenAi {
        identity_provider_id: String,
        service_account_id: String,
        audience: String,
    },
}

impl FederatedCredentialBinding {
    pub fn provider_name(&self) -> &'static str {
        self.provider.name()
    }
}

impl FederatedProvider {
    pub fn name(&self) -> &'static str {
        match self {
            Self::Aws { .. } => "aws",
            Self::Gcp { .. } => "gcp",
            Self::Anthropic { .. } => "anthropic",
            Self::OpenAi { .. } => "openai",
        }
    }
}

/// Wrangler's `oidc_tokens` array.
pub fn parse_oidc_tokens(entries: &[Value]) -> anyhow::Result<Vec<OidcTokenBinding>> {
    let mut bindings = Vec::with_capacity(entries.len());
    for (index, entry) in entries.iter().enumerate() {
        let context = format!("config `oidc_tokens[{index}]`");
        let object = entry
            .as_object()
            .ok_or_else(|| anyhow!("{context} must be an object"))?;
        if let Some(key) = object
            .keys()
            .find(|key| !matches!(key.as_str(), "binding" | "audience" | "alg"))
        {
            bail!("{context} declares `{key}`, which cello does not model");
        }
        let environment = binding_name(object, &context)?;
        let audience = required_audience(object, "audience", &context)?;
        let alg = match object.get("alg") {
            None => OidcSigningAlg::Es256,
            Some(Value::String(value)) => OidcSigningAlg::parse(value)
                .ok_or_else(|| anyhow!("{context} `alg` must be \"ES256\" or \"RS256\""))?,
            Some(_) => bail!("{context} `alg` must be a string"),
        };
        bindings.push(OidcTokenBinding {
            environment,
            audience,
            alg,
        });
    }
    Ok(bindings)
}

/// Wrangler's `federated_credentials` array.
pub fn parse_federated_credentials(
    entries: &[Value],
) -> anyhow::Result<Vec<FederatedCredentialBinding>> {
    let mut bindings = Vec::with_capacity(entries.len());
    for (index, entry) in entries.iter().enumerate() {
        let context = format!("config `federated_credentials[{index}]`");
        let object = entry
            .as_object()
            .ok_or_else(|| anyhow!("{context} must be an object"))?;
        let environment = binding_name(object, &context)?;
        let provider = object
            .get("provider")
            .and_then(Value::as_str)
            .ok_or_else(|| anyhow!("{context} has no `provider`"))?;
        let provider = match provider {
            "aws" => parse_aws(object, &context)?,
            "gcp" => parse_gcp(object, &context)?,
            "anthropic" => parse_anthropic(object, &context)?,
            "openai" => parse_openai(object, &context)?,
            other => bail!(
                "{context} has unsupported provider {other:?}; \
                 cello supports `aws`, `gcp`, `anthropic`, and `openai`"
            ),
        };
        bindings.push(FederatedCredentialBinding {
            environment,
            provider,
        });
    }
    Ok(bindings)
}

pub fn oidc_token_metadata(binding: &OidcTokenBinding) -> Value {
    json!({
        "type": OIDC_TOKENS_BINDING_TYPE,
        "name": binding.environment,
        "audience": binding.audience,
        "alg": binding.alg.as_str(),
    })
}

pub fn federated_credential_metadata(binding: &FederatedCredentialBinding) -> Value {
    let mut value = match &binding.provider {
        FederatedProvider::Aws {
            role_arn,
            region,
            audience,
        } => json!({
            "type": FEDERATED_CREDENTIALS_BINDING_TYPE,
            "name": binding.environment,
            "provider": "aws",
            "role_arn": role_arn,
            "region": region,
            "audience": audience,
        }),
        FederatedProvider::Gcp {
            workload_identity_provider,
            service_account,
            scopes,
            subject,
            target_url,
            audience,
        } => {
            let mut value = json!({
                "type": FEDERATED_CREDENTIALS_BINDING_TYPE,
                "name": binding.environment,
                "provider": "gcp",
                "workload_identity_provider": workload_identity_provider,
                "scopes": scopes,
                "audience": audience,
            });
            if let Some(service_account) = service_account {
                value["service_account"] = json!(service_account);
            }
            if let Some(subject) = subject {
                value["subject"] = json!(subject);
            }
            if let Some(target_url) = target_url {
                value["target_url"] = json!(target_url);
            }
            value
        }
        FederatedProvider::Anthropic {
            organization_id,
            federation_rule_id,
            workspace_id,
            service_account_id,
            audience,
        } => {
            let mut value = json!({
                "type": FEDERATED_CREDENTIALS_BINDING_TYPE,
                "name": binding.environment,
                "provider": "anthropic",
                "organization_id": organization_id,
                "federation_rule_id": federation_rule_id,
                "audience": audience,
            });
            if let Some(workspace_id) = workspace_id {
                value["workspace_id"] = json!(workspace_id);
            }
            if let Some(service_account_id) = service_account_id {
                value["service_account_id"] = json!(service_account_id);
            }
            value
        }
        FederatedProvider::OpenAi {
            identity_provider_id,
            service_account_id,
            audience,
        } => json!({
            "type": FEDERATED_CREDENTIALS_BINDING_TYPE,
            "name": binding.environment,
            "provider": "openai",
            "identity_provider_id": identity_provider_id,
            "service_account_id": service_account_id,
            "audience": audience,
        }),
    };
    debug_assert!(value.get("type").is_some());
    // Keep the mutable binding explicit for future provider additions.
    let _ = &mut value;
    value
}

pub fn parse_oidc_token_metadata(value: &Value) -> anyhow::Result<OidcTokenBinding> {
    let context = "manifest `oidc_tokens` binding";
    let object = value
        .as_object()
        .ok_or_else(|| anyhow!("{context} must be an object"))?;
    if let Some(key) = object
        .keys()
        .find(|key| !matches!(key.as_str(), "type" | "name" | "audience" | "alg"))
    {
        bail!("{context} declares `{key}`");
    }
    let environment = metadata_name(object, context)?;
    let audience = required_audience(object, "audience", context)?;
    let alg = match object.get("alg") {
        None => OidcSigningAlg::Es256,
        Some(Value::String(value)) => OidcSigningAlg::parse(value)
            .ok_or_else(|| anyhow!("{context} `alg` must be \"ES256\" or \"RS256\""))?,
        Some(_) => bail!("{context} `alg` must be a string"),
    };
    Ok(OidcTokenBinding {
        environment,
        audience,
        alg,
    })
}

pub fn parse_federated_credential_metadata(
    value: &Value,
) -> anyhow::Result<FederatedCredentialBinding> {
    let context = "manifest `federated_credentials` binding";
    let object = value
        .as_object()
        .ok_or_else(|| anyhow!("{context} must be an object"))?;
    let environment = metadata_name(object, context)?;
    let provider = object
        .get("provider")
        .and_then(Value::as_str)
        .ok_or_else(|| anyhow!("{context} has no `provider`"))?;
    let provider = match provider {
        "aws" => parse_aws_metadata(object, context)?,
        "gcp" => parse_gcp_metadata(object, context)?,
        "anthropic" => parse_anthropic_metadata(object, context)?,
        "openai" => parse_openai_metadata(object, context)?,
        other => bail!("{context} has unsupported provider {other:?}"),
    };
    Ok(FederatedCredentialBinding {
        environment,
        provider,
    })
}

fn binding_name(object: &Map<String, Value>, context: &str) -> anyhow::Result<String> {
    let name = object
        .get("binding")
        .and_then(Value::as_str)
        .ok_or_else(|| anyhow!("{context} has no `binding`"))?;
    validate_binding_name(name, context)?;
    Ok(name.to_string())
}

fn metadata_name(object: &Map<String, Value>, context: &str) -> anyhow::Result<String> {
    let name = object
        .get("name")
        .and_then(Value::as_str)
        .ok_or_else(|| anyhow!("{context} has no `name`"))?;
    validate_binding_name(name, context)?;
    Ok(name.to_string())
}

fn validate_binding_name(name: &str, context: &str) -> anyhow::Result<()> {
    // Same rule as every other Cello binding (deploy::valid_binding).
    let valid = name != "__proto__"
        && name.len() <= 128
        && name
            .chars()
            .next()
            .is_some_and(|value| value == '_' || value == '$' || value.is_ascii_alphabetic())
        && name
            .chars()
            .skip(1)
            .all(|value| value == '_' || value == '$' || value.is_ascii_alphanumeric());
    if !valid {
        bail!("{context} has an invalid binding name {name:?}");
    }
    Ok(())
}

fn required_audience(
    object: &Map<String, Value>,
    field: &str,
    context: &str,
) -> anyhow::Result<String> {
    let audience = object
        .get(field)
        .and_then(Value::as_str)
        .ok_or_else(|| anyhow!("{context} has no `{field}`"))?;
    validate_audience(audience).map_err(|error| anyhow!("{context} `{field}` {error}"))?;
    Ok(audience.to_string())
}

fn optional_audience(
    object: &Map<String, Value>,
    context: &str,
    default: &str,
) -> anyhow::Result<String> {
    match object.get("audience") {
        None => Ok(default.to_string()),
        Some(Value::String(value)) => {
            validate_audience(value).map_err(|error| anyhow!("{context} `audience` {error}"))?;
            Ok(value.clone())
        }
        Some(_) => bail!("{context} `audience` must be a string"),
    }
}

pub fn validate_audience(audience: &str) -> Result<(), &'static str> {
    if audience.is_empty() {
        return Err("must not be empty");
    }
    if audience.len() > 2048 {
        return Err("must be at most 2048 bytes");
    }
    if !audience.bytes().all(|byte| (0x21..=0x7e).contains(&byte)) {
        return Err("must contain printable ASCII characters without whitespace");
    }
    Ok(())
}

fn reject_unknown_keys(
    object: &Map<String, Value>,
    allowed: &[&str],
    context: &str,
) -> anyhow::Result<()> {
    if let Some(key) = object.keys().find(|key| !allowed.contains(&key.as_str())) {
        bail!("{context} declares `{key}`, which cello does not model");
    }
    Ok(())
}

fn required_string(
    object: &Map<String, Value>,
    field: &str,
    context: &str,
) -> anyhow::Result<String> {
    let value = object
        .get(field)
        .and_then(Value::as_str)
        .ok_or_else(|| anyhow!("{context} has no `{field}`"))?;
    if value.trim().is_empty() {
        bail!("{context} `{field}` must not be empty");
    }
    Ok(value.to_string())
}

fn optional_string(
    object: &Map<String, Value>,
    field: &str,
    context: &str,
) -> anyhow::Result<Option<String>> {
    match object.get(field) {
        None => Ok(None),
        Some(Value::String(value)) if !value.trim().is_empty() => Ok(Some(value.clone())),
        Some(Value::String(_)) => bail!("{context} `{field}` must not be empty"),
        Some(_) => bail!("{context} `{field}` must be a string"),
    }
}

// ---- AWS -----------------------------------------------------------------

const AWS_DEFAULT_AUDIENCE: &str = "sts.amazonaws.com";

fn parse_aws(object: &Map<String, Value>, context: &str) -> anyhow::Result<FederatedProvider> {
    reject_unknown_keys(
        object,
        &["binding", "provider", "role_arn", "region", "audience"],
        context,
    )?;
    let role_arn = required_string(object, "role_arn", context)?;
    if !valid_aws_role_arn(&role_arn) {
        bail!(
            "{context} `role_arn` must be a full IAM role ARN \
             (arn:aws:iam::<12-digit-account-id>:role/<role-name>)"
        );
    }
    let region = required_string(object, "region", context)?;
    if !valid_aws_region(&region) {
        bail!("{context} `region` must be an AWS region such as `us-east-1` or `eu-west-1`");
    }
    let audience = optional_audience(object, context, AWS_DEFAULT_AUDIENCE)?;
    Ok(FederatedProvider::Aws {
        role_arn,
        region,
        audience,
    })
}

fn parse_aws_metadata(
    object: &Map<String, Value>,
    context: &str,
) -> anyhow::Result<FederatedProvider> {
    reject_unknown_keys(
        object,
        &["type", "name", "provider", "role_arn", "region", "audience"],
        context,
    )?;
    let role_arn = required_string(object, "role_arn", context)?;
    if !valid_aws_role_arn(&role_arn) {
        bail!("{context} `role_arn` is not a valid IAM role ARN");
    }
    let region = required_string(object, "region", context)?;
    if !valid_aws_region(&region) {
        bail!("{context} `region` is not a valid AWS region");
    }
    let audience = optional_audience(object, context, AWS_DEFAULT_AUDIENCE)?;
    Ok(FederatedProvider::Aws {
        role_arn,
        region,
        audience,
    })
}

fn valid_aws_role_arn(role_arn: &str) -> bool {
    let Some(rest) = role_arn.strip_prefix("arn:aws:iam::") else {
        return false;
    };
    let Some((account, role)) = rest.split_once(":role/") else {
        return false;
    };
    account.len() == 12
        && account.bytes().all(|byte| byte.is_ascii_digit())
        && !role.is_empty()
        && role.len() <= 512
        && role.split('/').all(|segment| {
            !segment.is_empty()
                && segment.len() <= 64
                && segment
                    .bytes()
                    .all(|byte| byte.is_ascii_alphanumeric() || b"+=,.@_-".contains(&byte))
        })
}

fn valid_aws_region(region: &str) -> bool {
    if region.is_empty() || region.len() > 32 {
        return false;
    }
    let parts = region.split('-').collect::<Vec<_>>();
    if parts.len() < 3 {
        return false;
    }
    let valid_part = |part: &str| {
        !part.is_empty()
            && part
                .bytes()
                .all(|byte| byte.is_ascii_lowercase() || byte.is_ascii_digit())
    };
    if !parts.iter().all(|part| valid_part(part)) {
        return false;
    }
    if !parts
        .last()
        .is_some_and(|part| !part.is_empty() && part.bytes().all(|byte| byte.is_ascii_digit()))
    {
        return false;
    }
    // AWS China and GovCloud live in different partitions, which this
    // binding's `arn:aws` validation and host allowlist do not serve.
    if region.starts_with("cn-") || region.starts_with("us-gov-") {
        return false;
    }
    // The first label is the area code (us, eu, ap, ca, sa, me, af, il, mx).
    parts[0].bytes().all(|byte| byte.is_ascii_lowercase())
}

// ---- Google Cloud ---------------------------------------------------------

const GCP_DEFAULT_SCOPE: &str = "https://www.googleapis.com/auth/cloud-platform";
const GCP_SCOPE_PREFIX: &str = "https://www.googleapis.com/auth/";

fn parse_gcp(object: &Map<String, Value>, context: &str) -> anyhow::Result<FederatedProvider> {
    reject_unknown_keys(
        object,
        &[
            "binding",
            "provider",
            "workload_identity_provider",
            "service_account",
            "scopes",
            "subject",
            "target_url",
            "audience",
        ],
        context,
    )?;
    let workload_identity_provider =
        required_string(object, "workload_identity_provider", context)?;
    if !valid_gcp_workload_identity_provider(&workload_identity_provider) {
        bail!(
            "{context} `workload_identity_provider` must be \
             `projects/<numeric-project-number>/locations/global/\
             workloadIdentityPools/<pool-id>/providers/<provider-id>` \
             with 4-32 character `[a-z0-9-]` pool/provider IDs that do not start with `gcp-`"
        );
    }
    let service_account = optional_string(object, "service_account", context)?;
    let subject = optional_string(object, "subject", context)?;
    let target_url = optional_string(object, "target_url", context)?;
    let scopes = match object.get("scopes") {
        None => Vec::new(),
        Some(Value::Array(values)) => {
            let mut scopes = Vec::with_capacity(values.len());
            for value in values {
                let Some(scope) = value.as_str() else {
                    bail!("{context} `scopes` must be an array of strings");
                };
                if !valid_gcp_scope(scope) {
                    bail!(
                        "{context} `scopes` entries must start with \
                         `https://www.googleapis.com/auth/` and contain no whitespace"
                    );
                }
                scopes.push(scope.to_string());
            }
            scopes
        }
        Some(_) => bail!("{context} `scopes` must be an array of strings"),
    };
    let validated =
        validate_gcp_combination(context, service_account, subject, target_url, scopes)?;
    let audience = optional_audience(
        object,
        context,
        &format!("https://iam.googleapis.com/{workload_identity_provider}"),
    )?;
    Ok(FederatedProvider::Gcp {
        workload_identity_provider,
        service_account: validated.service_account,
        scopes: validated.scopes,
        subject: validated.subject,
        target_url: validated.target_url,
        audience,
    })
}

fn parse_gcp_metadata(
    object: &Map<String, Value>,
    context: &str,
) -> anyhow::Result<FederatedProvider> {
    reject_unknown_keys(
        object,
        &[
            "type",
            "name",
            "provider",
            "workload_identity_provider",
            "service_account",
            "scopes",
            "subject",
            "target_url",
            "audience",
        ],
        context,
    )?;
    let workload_identity_provider =
        required_string(object, "workload_identity_provider", context)?;
    if !valid_gcp_workload_identity_provider(&workload_identity_provider) {
        bail!("{context} `workload_identity_provider` is invalid");
    }
    let service_account = optional_string(object, "service_account", context)?;
    let subject = optional_string(object, "subject", context)?;
    let target_url = optional_string(object, "target_url", context)?;
    let scopes = match object.get("scopes") {
        None => Vec::new(),
        Some(Value::Array(values)) => values
            .iter()
            .map(|value| {
                value
                    .as_str()
                    .filter(|scope| valid_gcp_scope(scope))
                    .map(str::to_string)
                    .ok_or_else(|| anyhow!("{context} has an invalid `scopes` entry"))
            })
            .collect::<anyhow::Result<Vec<_>>>()?,
        Some(_) => bail!("{context} `scopes` must be an array"),
    };
    let validated =
        validate_gcp_combination(context, service_account, subject, target_url, scopes)?;
    let audience = optional_audience(
        object,
        context,
        &format!("https://iam.googleapis.com/{workload_identity_provider}"),
    )?;
    Ok(FederatedProvider::Gcp {
        workload_identity_provider,
        service_account: validated.service_account,
        scopes: validated.scopes,
        subject: validated.subject,
        target_url: validated.target_url,
        audience,
    })
}

struct GcpCombination {
    service_account: Option<String>,
    scopes: Vec<String>,
    subject: Option<String>,
    target_url: Option<String>,
}

fn validate_gcp_combination(
    context: &str,
    service_account: Option<String>,
    subject: Option<String>,
    target_url: Option<String>,
    mut scopes: Vec<String>,
) -> anyhow::Result<GcpCombination> {
    if let Some(service_account) = &service_account {
        if !valid_service_account_email(service_account) {
            bail!(
                "{context} `service_account` must be a service account email \
                 ending in `.gserviceaccount.com`"
            );
        }
    }
    if let Some(target_url) = &target_url {
        let Some(normalized) = normalize_gcp_target_url(target_url) else {
            bail!(
                "{context} `target_url` must be an HTTPS public DNS origin (not an \
                 IP literal or local hostname) without a path, query, fragment, \
                 userinfo, or Cloud Run tag URL"
            );
        };
        if scopes.is_empty() && subject.is_none() {
            // Store the origin exactly as validated.
            let target_url = Some(normalized);
            if service_account.is_none() {
                bail!("{context} `target_url` requires `service_account`");
            }
            if !scopes.is_empty() {
                bail!("{context} `target_url` cannot be combined with `scopes`");
            }
            if subject.is_some() {
                bail!("{context} `target_url` cannot be combined with `subject`");
            }
            return Ok(GcpCombination {
                service_account,
                scopes,
                subject,
                target_url,
            });
        }
        if !scopes.is_empty() {
            bail!("{context} `target_url` cannot be combined with `scopes`");
        }
        if subject.is_some() {
            bail!("{context} `target_url` cannot be combined with `subject`");
        }
        if service_account.is_none() {
            bail!("{context} `target_url` requires `service_account`");
        }
        return Ok(GcpCombination {
            service_account,
            scopes,
            subject,
            target_url: Some(normalized),
        });
    }
    if subject.is_some() && service_account.is_none() {
        bail!("{context} `subject` requires `service_account`");
    }
    if subject.is_some() && scopes.is_empty() {
        bail!("{context} `subject` requires explicit `scopes`");
    }
    if let Some(subject) = &subject {
        if !valid_workspace_email(subject) {
            bail!("{context} `subject` must be a Google Workspace user email");
        }
    }
    if scopes.is_empty() {
        scopes.push(GCP_DEFAULT_SCOPE.to_string());
    }
    if scopes.len() > 20 {
        bail!("{context} `scopes` may contain at most 20 entries");
    }
    Ok(GcpCombination {
        service_account,
        scopes,
        subject,
        target_url: None,
    })
}

fn valid_gcp_workload_identity_provider(value: &str) -> bool {
    let parts = value.split('/').collect::<Vec<_>>();
    if parts.len() != 8
        || parts[0] != "projects"
        || parts[2] != "locations"
        || parts[3] != "global"
        || parts[4] != "workloadIdentityPools"
        || parts[6] != "providers"
    {
        return false;
    }
    let project = parts[1];
    if project.is_empty() || project.len() > 20 || !project.bytes().all(|b| b.is_ascii_digit()) {
        return false;
    }
    let valid_id = |id: &str| {
        (4..=32).contains(&id.len())
            && !id.starts_with("gcp-")
            && id
                .bytes()
                .all(|byte| byte.is_ascii_lowercase() || byte.is_ascii_digit() || byte == b'-')
    };
    valid_id(parts[5]) && valid_id(parts[7])
}

fn valid_gcp_scope(scope: &str) -> bool {
    scope.strip_prefix(GCP_SCOPE_PREFIX).is_some_and(|rest| {
        !rest.is_empty() && !rest.bytes().any(|b| b.is_ascii_control() || b == b' ')
    }) && scope.len() <= 2048
}

fn valid_service_account_email(email: &str) -> bool {
    let Some((local, domain)) = email.split_once('@') else {
        return false;
    };
    if local.is_empty()
        || local.len() > 64
        || domain.len() > 255
        || domain.contains('@')
        || !domain.ends_with(".gserviceaccount.com")
        || domain.len() <= ".gserviceaccount.com".len()
    {
        return false;
    }
    let local_ok = local
        .bytes()
        .all(|b| b.is_ascii_alphanumeric() || matches!(b, b'.' | b'_' | b'-'))
        && !local.starts_with('.')
        && !local.ends_with('.')
        && !local.contains("..");
    let domain_ok = domain
        .bytes()
        .all(|b| b.is_ascii_lowercase() || b.is_ascii_digit() || matches!(b, b'.' | b'-'));
    local_ok && domain_ok
}

fn valid_workspace_email(email: &str) -> bool {
    let Some((local, domain)) = email.split_once('@') else {
        return false;
    };
    !local.is_empty()
        && !domain.is_empty()
        && !domain.contains('@')
        && !email
            .bytes()
            .any(|b| b.is_ascii_whitespace() || b.is_ascii_control())
        && domain.contains('.')
        && !domain.starts_with('.')
        && !domain.ends_with('.')
}

fn normalize_gcp_target_url(value: &str) -> Option<String> {
    let url = url::Url::parse(value).ok()?;
    if url.scheme() != "https"
        || !url.username().is_empty()
        || url.password().is_some()
        || url.port().is_some()
        || url.query().is_some()
        || url.fragment().is_some()
    {
        return None;
    }
    let Some(url::Host::Domain(host)) = url.host() else {
        return None;
    };
    let host = host.to_ascii_lowercase();
    if host.is_empty()
        || host.ends_with('.')
        || !host.contains('.')
        || host.contains("---")
        || host == "localhost"
        || host.ends_with(".localhost")
        || host.ends_with(".local")
        || host.ends_with(".internal")
    {
        return None;
    }
    let path = url.path();
    if path != "/" && !path.is_empty() {
        return None;
    }
    Some(format!("https://{host}"))
}

// ---- Anthropic ------------------------------------------------------------

const ANTHROPIC_DEFAULT_AUDIENCE: &str = "https://api.anthropic.com";

fn parse_anthropic(
    object: &Map<String, Value>,
    context: &str,
) -> anyhow::Result<FederatedProvider> {
    reject_unknown_keys(
        object,
        &[
            "binding",
            "provider",
            "organization_id",
            "federation_rule_id",
            "workspace_id",
            "service_account_id",
            "audience",
        ],
        context,
    )?;
    let organization_id = required_string(object, "organization_id", context)?;
    if !valid_lowercase_uuid(&organization_id) {
        bail!("{context} `organization_id` must be a lowercase UUID");
    }
    let federation_rule_id = required_string(object, "federation_rule_id", context)?;
    if !valid_anthropic_id(&federation_rule_id, "fdrl_") {
        bail!("{context} `federation_rule_id` must be a tagged ID starting with `fdrl_`");
    }
    let workspace_id = optional_string(object, "workspace_id", context)?;
    if let Some(workspace_id) = &workspace_id {
        if !valid_anthropic_id(workspace_id, "wrkspc_") {
            bail!("{context} `workspace_id` must be a tagged ID starting with `wrkspc_`");
        }
    }
    let service_account_id = optional_string(object, "service_account_id", context)?;
    if let Some(service_account_id) = &service_account_id {
        if !valid_anthropic_id(service_account_id, "svac_") {
            bail!("{context} `service_account_id` must be a tagged ID starting with `svac_`");
        }
    }
    let audience = optional_audience(object, context, ANTHROPIC_DEFAULT_AUDIENCE)?;
    Ok(FederatedProvider::Anthropic {
        organization_id,
        federation_rule_id,
        workspace_id,
        service_account_id,
        audience,
    })
}

fn parse_anthropic_metadata(
    object: &Map<String, Value>,
    context: &str,
) -> anyhow::Result<FederatedProvider> {
    reject_unknown_keys(
        object,
        &[
            "type",
            "name",
            "provider",
            "organization_id",
            "federation_rule_id",
            "workspace_id",
            "service_account_id",
            "audience",
        ],
        context,
    )?;
    let organization_id = required_string(object, "organization_id", context)?;
    if !valid_lowercase_uuid(&organization_id) {
        bail!("{context} `organization_id` must be a lowercase UUID");
    }
    let federation_rule_id = required_string(object, "federation_rule_id", context)?;
    if !valid_anthropic_id(&federation_rule_id, "fdrl_") {
        bail!("{context} `federation_rule_id` is invalid");
    }
    let workspace_id = optional_string(object, "workspace_id", context)?;
    if let Some(workspace_id) = &workspace_id {
        if !valid_anthropic_id(workspace_id, "wrkspc_") {
            bail!("{context} `workspace_id` is invalid");
        }
    }
    let service_account_id = optional_string(object, "service_account_id", context)?;
    if let Some(service_account_id) = &service_account_id {
        if !valid_anthropic_id(service_account_id, "svac_") {
            bail!("{context} `service_account_id` is invalid");
        }
    }
    let audience = optional_audience(object, context, ANTHROPIC_DEFAULT_AUDIENCE)?;
    Ok(FederatedProvider::Anthropic {
        organization_id,
        federation_rule_id,
        workspace_id,
        service_account_id,
        audience,
    })
}

fn valid_lowercase_uuid(value: &str) -> bool {
    value.len() == 36
        && value.bytes().enumerate().all(|(index, byte)| match index {
            8 | 13 | 18 | 23 => byte == b'-',
            _ => byte.is_ascii_digit() || (b'a'..=b'f').contains(&byte),
        })
}

fn valid_anthropic_id(value: &str, prefix: &str) -> bool {
    value.strip_prefix(prefix).is_some_and(|rest| {
        !rest.is_empty()
            && rest.len() <= 128
            && rest
                .bytes()
                .all(|byte| byte.is_ascii_alphanumeric() || byte == b'_' || byte == b'-')
    })
}

// ---- OpenAI ---------------------------------------------------------------

const OPENAI_DEFAULT_AUDIENCE: &str = "https://api.openai.com/v1";

fn parse_openai(object: &Map<String, Value>, context: &str) -> anyhow::Result<FederatedProvider> {
    reject_unknown_keys(
        object,
        &[
            "binding",
            "provider",
            "identity_provider_id",
            "service_account_id",
            "audience",
        ],
        context,
    )?;
    let identity_provider_id = required_string(object, "identity_provider_id", context)?;
    let service_account_id = required_string(object, "service_account_id", context)?;
    validate_openai_id(&identity_provider_id, "identity_provider_id", context)?;
    validate_openai_id(&service_account_id, "service_account_id", context)?;
    let audience = optional_audience(object, context, OPENAI_DEFAULT_AUDIENCE)?;
    Ok(FederatedProvider::OpenAi {
        identity_provider_id,
        service_account_id,
        audience,
    })
}

fn parse_openai_metadata(
    object: &Map<String, Value>,
    context: &str,
) -> anyhow::Result<FederatedProvider> {
    reject_unknown_keys(
        object,
        &[
            "type",
            "name",
            "provider",
            "identity_provider_id",
            "service_account_id",
            "audience",
        ],
        context,
    )?;
    let identity_provider_id = required_string(object, "identity_provider_id", context)?;
    let service_account_id = required_string(object, "service_account_id", context)?;
    validate_openai_id(&identity_provider_id, "identity_provider_id", context)?;
    validate_openai_id(&service_account_id, "service_account_id", context)?;
    let audience = optional_audience(object, context, OPENAI_DEFAULT_AUDIENCE)?;
    Ok(FederatedProvider::OpenAi {
        identity_provider_id,
        service_account_id,
        audience,
    })
}

fn validate_openai_id(value: &str, field: &str, context: &str) -> anyhow::Result<()> {
    if value.is_empty()
        || value.len() > 256
        || !value.bytes().all(|byte| (0x21..=0x7e).contains(&byte))
    {
        bail!("{context} `{field}` must be 1 to 256 printable ASCII characters without whitespace");
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    fn object(value: Value) -> Map<String, Value> {
        value.as_object().unwrap().clone()
    }

    #[test]
    fn oidc_tokens_parse_and_round_trip() {
        let bindings = parse_oidc_tokens(&[
            json!({"binding": "API_TOKEN", "audience": "https://api.example.com"}),
            json!({"binding": "RSA_TOKEN", "audience": "api://AzureADTokenExchange", "alg": "RS256"}),
        ])
        .unwrap();
        assert_eq!(bindings[0].environment, "API_TOKEN");
        assert_eq!(bindings[0].alg, OidcSigningAlg::Es256);
        assert_eq!(bindings[1].alg, OidcSigningAlg::Rs256);
        for binding in &bindings {
            let metadata = oidc_token_metadata(binding);
            assert_eq!(&parse_oidc_token_metadata(&metadata).unwrap(), binding);
        }
        assert!(parse_oidc_tokens(&[json!({
            "binding": "BAD",
            "audience": "has space"
        })])
        .is_err());
        assert!(parse_oidc_tokens(&[json!({
            "binding": "BAD",
            "audience": "https://api.example.com",
            "alg": "HS256"
        })])
        .is_err());
    }

    #[test]
    fn federated_provider_configs_validate_and_round_trip() {
        let bindings = parse_federated_credentials(&[
            json!({
                "binding": "AWS",
                "provider": "aws",
                "role_arn": "arn:aws:iam::123456789012:role/orders-worker",
                "region": "eu-west-1"
            }),
            json!({
                "binding": "GCP",
                "provider": "gcp",
                "workload_identity_provider":
                    "projects/123456789012/locations/global/workloadIdentityPools/workers/providers/cloudflare"
            }),
            json!({
                "binding": "CLAUDE",
                "provider": "anthropic",
                "organization_id": "00000000-0000-0000-0000-000000000000",
                "federation_rule_id": "fdrl_01example"
            }),
            json!({
                "binding": "OPENAI",
                "provider": "openai",
                "identity_provider_id": "idp_123",
                "service_account_id": "sa_123"
            }),
        ])
        .unwrap();
        assert_eq!(bindings.len(), 4);
        for binding in &bindings {
            let metadata = federated_credential_metadata(binding);
            assert_eq!(
                &parse_federated_credential_metadata(&metadata).unwrap(),
                binding
            );
        }
        let FederatedProvider::Aws { audience, .. } = &bindings[0].provider else {
            panic!("expected aws");
        };
        assert_eq!(audience, "sts.amazonaws.com");
        let FederatedProvider::Gcp {
            audience, scopes, ..
        } = &bindings[1].provider
        else {
            panic!("expected gcp");
        };
        assert_eq!(audience, "https://iam.googleapis.com/projects/123456789012/locations/global/workloadIdentityPools/workers/providers/cloudflare");
        assert_eq!(scopes, &[GCP_DEFAULT_SCOPE.to_string()]);
        let FederatedProvider::Anthropic { audience, .. } = &bindings[2].provider else {
            panic!("expected anthropic");
        };
        assert_eq!(audience, "https://api.anthropic.com");
        let FederatedProvider::OpenAi { audience, .. } = &bindings[3].provider else {
            panic!("expected openai");
        };
        assert_eq!(audience, "https://api.openai.com/v1");
    }

    #[test]
    fn gcp_combinations_follow_the_documented_constraints() {
        let base = json!({
            "binding": "GCP",
            "provider": "gcp",
            "workload_identity_provider":
                "projects/123456789012/locations/global/workloadIdentityPools/workers/providers/cloudflare"
        });
        let mut input = object(base.clone());
        input.insert(
            "target_url".into(),
            json!("https://svc-123.us-central1.run.app"),
        );
        assert!(
            parse_gcp(&input, "gcp").is_err(),
            "target_url needs service_account"
        );
        input.insert(
            "service_account".into(),
            json!("svc@proj.iam.gserviceaccount.com"),
        );
        let parsed = parse_gcp(&input, "gcp").unwrap();
        assert!(matches!(
            parsed,
            FederatedProvider::Gcp {
                target_url: Some(_),
                ..
            }
        ));

        input.insert(
            "scopes".into(),
            json!(["https://www.googleapis.com/auth/bigquery"]),
        );
        assert!(
            parse_gcp(&input, "gcp").is_err(),
            "target_url forbids scopes"
        );

        let mut subject = object(base.clone());
        subject.insert(
            "service_account".into(),
            json!("svc@proj.iam.gserviceaccount.com"),
        );
        subject.insert("subject".into(), json!("admin@example.com"));
        assert!(
            parse_gcp(&subject, "gcp").is_err(),
            "subject needs explicit scopes"
        );
        subject.insert(
            "scopes".into(),
            json!(["https://www.googleapis.com/auth/admin.directory.user.readonly"]),
        );
        assert!(parse_gcp(&subject, "gcp").is_ok());

        for bad_target in [
            "https://127.0.0.1",
            "https://[::1]",
            "https://10.0.0.1",
            "https://localhost",
            "https://svc",
            "https://svc.internal",
            "https://svc.local",
        ] {
            let mut bad = object(base.clone());
            bad.insert(
                "service_account".into(),
                json!("svc@proj.iam.gserviceaccount.com"),
            );
            bad.insert("target_url".into(), json!(bad_target));
            assert!(
                parse_gcp(&bad, "gcp").is_err(),
                "{bad_target} must be refused"
            );
        }

        let mut tag = object(base);
        tag.insert(
            "service_account".into(),
            json!("svc@proj.iam.gserviceaccount.com"),
        );
        tag.insert(
            "target_url".into(),
            json!("https://tag---svc-abc-us-central1.a.run.app"),
        );
        assert!(parse_gcp(&tag, "gcp").is_err(), "tag URLs are refused");
    }

    #[test]
    fn aws_and_anthropic_reject_bad_shapes() {
        let mut aws = object(json!({
            "binding": "AWS",
            "provider": "aws",
            "role_arn": "arn:aws:iam::123456789012:role/ok",
            "region": "us-east-1"
        }));
        assert!(parse_aws(&aws, "aws").is_ok());
        aws.insert("role_arn".into(), json!("arn:aws:iam::123:role/ok"));
        assert!(parse_aws(&aws, "aws").is_err());
        aws.insert(
            "role_arn".into(),
            json!("arn:aws:iam::123456789012:role/ok"),
        );
        aws.insert("region".into(), json!("us-gov-west-1"));
        assert!(parse_aws(&aws, "aws").is_err());

        let anthropic = object(json!({
            "binding": "CLAUDE",
            "provider": "anthropic",
            "organization_id": "00000000-0000-0000-0000-000000000000",
            "federation_rule_id": "fdrl_ok",
            "workspace_id": "workspace_bad"
        }));
        assert!(parse_anthropic(&anthropic, "anthropic").is_err());
    }
}
