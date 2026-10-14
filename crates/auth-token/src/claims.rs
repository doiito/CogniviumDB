use std::collections::BTreeSet;

use serde_json::{Map, Value};

use crate::VerifiedCapability;
use crate::error::{TokenError, TokenErrorKind, malformed};
use crate::trust::IssuerPolicy;

const MAXIMUM_IDENTIFIER_BYTES: usize = 128;
const MAXIMUM_SUBJECT_BYTES: usize = 256;
const MAXIMUM_ISSUER_BYTES: usize = 512;
const MAXIMUM_AUDIENCES: usize = 16;
const MAXIMUM_AUDIENCE_BYTES: usize = 256;
const MAXIMUM_AUDIENCE_TOTAL_BYTES: usize = 2_048;
const MAXIMUM_SET_ITEMS: usize = 64;
const MAXIMUM_SET_TOTAL_BYTES: usize = 4_096;

pub(crate) fn untrusted_issuer(payload: &Value) -> Result<&str, TokenError> {
    let payload = payload
        .as_object()
        .ok_or_else(|| malformed("signed token payload must be an object"))?;
    required_text(payload, "iss", MAXIMUM_ISSUER_BYTES)
}

pub(crate) fn validate(
    payload: &Value,
    policy: &IssuerPolicy,
    policy_generation: u64,
    trust_digest: [u8; 32],
    now_seconds: u64,
) -> Result<VerifiedCapability, TokenError> {
    let payload = payload
        .as_object()
        .ok_or_else(|| malformed("signed token payload must be an object"))?;
    let issuer = required_text(payload, "iss", MAXIMUM_ISSUER_BYTES)?;
    if issuer != policy.issuer() {
        return Err(error(
            TokenErrorKind::InvalidIssuer,
            "signed token issuer is not trusted",
        ));
    }
    let subject = required_text(payload, "sub", MAXIMUM_SUBJECT_BYTES)?;
    validate_identifier(subject)?;
    let token_id = required_text(payload, "jti", MAXIMUM_SUBJECT_BYTES)?;
    validate_identifier(token_id)?;
    let audiences = parse_audiences(
        payload
            .get("aud")
            .ok_or_else(|| malformed("signed token audience is missing"))?,
    )?;
    if audiences.is_disjoint(policy.audiences()) {
        return Err(error(
            TokenErrorKind::InvalidAudience,
            "signed token audience is not accepted",
        ));
    }

    let issued_at_seconds = required_u64(payload, "iat")?;
    let expires_at_seconds = required_u64(payload, "exp")?;
    let not_before_seconds = optional_u64(payload, "nbf")?;
    validate_time(
        policy,
        issued_at_seconds,
        not_before_seconds,
        expires_at_seconds,
        now_seconds,
    )?;

    let cognivium = payload
        .get("cognivium")
        .and_then(Value::as_object)
        .ok_or_else(|| malformed("signed token cognivium claim is missing or invalid"))?;
    validate_cognivium_members(cognivium)?;
    let tenant = required_text(cognivium, "tenant", MAXIMUM_IDENTIFIER_BYTES)?;
    validate_identifier(tenant)?;
    let capabilities = required_identifier_set(cognivium, "capabilities")?;
    let resources = required_identifier_set(cognivium, "resources")?;
    let workspaces = optional_identifier_set(cognivium, "workspaces")?;
    let purposes = optional_identifier_set(cognivium, "purposes")?;

    if !capabilities.is_subset(policy.capability_ceiling()) {
        return Err(error(
            TokenErrorKind::CapabilityDenied,
            "signed token exceeds the issuer capability ceiling",
        ));
    }
    if policy.workspace_required() && workspaces.is_empty() {
        return Err(error(
            TokenErrorKind::ConstraintDenied,
            "signed token requires a workspace constraint",
        ));
    }
    if policy.purpose_required() && purposes.is_empty() {
        return Err(error(
            TokenErrorKind::ConstraintDenied,
            "signed token requires a purpose constraint",
        ));
    }

    Ok(VerifiedCapability {
        issuer: issuer.to_owned(),
        subject: subject.to_owned(),
        tenant: tenant.to_owned(),
        audiences,
        capabilities,
        resources,
        workspaces,
        purposes,
        issued_at_seconds,
        not_before_seconds,
        expires_at_seconds,
        policy_generation,
        workspace_required: policy.workspace_required(),
        purpose_required: policy.purpose_required(),
        trust_digest,
    })
}

pub(crate) fn revalidate(
    capability: &VerifiedCapability,
    policy: &IssuerPolicy,
    policy_generation: u64,
    trust_digest: &[u8; 32],
    now_seconds: u64,
) -> Result<(), TokenError> {
    if capability.policy_generation != policy_generation
        || capability.issuer != policy.issuer()
        || &capability.trust_digest != trust_digest
    {
        return Err(error(
            TokenErrorKind::InvalidIssuer,
            "cached signed token belongs to a different trust snapshot",
        ));
    }
    if capability.audiences.is_disjoint(policy.audiences()) {
        return Err(error(
            TokenErrorKind::InvalidAudience,
            "signed token audience is not accepted",
        ));
    }
    if !capability
        .capabilities
        .is_subset(policy.capability_ceiling())
    {
        return Err(error(
            TokenErrorKind::CapabilityDenied,
            "signed token exceeds the issuer capability ceiling",
        ));
    }
    if (policy.workspace_required() && capability.workspaces.is_empty())
        || (policy.purpose_required() && capability.purposes.is_empty())
    {
        return Err(error(
            TokenErrorKind::ConstraintDenied,
            "signed token is missing a required context constraint",
        ));
    }
    validate_time(
        policy,
        capability.issued_at_seconds,
        capability.not_before_seconds,
        capability.expires_at_seconds,
        now_seconds,
    )
}

fn validate_time(
    policy: &IssuerPolicy,
    issued_at: u64,
    not_before: Option<u64>,
    expires_at: u64,
    now: u64,
) -> Result<(), TokenError> {
    if issued_at >= expires_at
        || expires_at.saturating_sub(issued_at) > policy.maximum_lifetime_seconds()
    {
        return Err(malformed("signed token lifetime is invalid"));
    }
    if not_before.is_some_and(|value| value < issued_at || value >= expires_at) {
        return Err(malformed(
            "signed token not-before time is outside its lifetime",
        ));
    }
    if policy
        .minimum_issued_at()
        .is_some_and(|minimum| issued_at < minimum)
    {
        return Err(error(
            TokenErrorKind::Revoked,
            "signed token has been revoked",
        ));
    }
    let latest_accepted = now.saturating_add(policy.clock_skew_seconds());
    if issued_at > latest_accepted || not_before.is_some_and(|value| value > latest_accepted) {
        return Err(error(
            TokenErrorKind::NotYetValid,
            "signed token is not yet valid",
        ));
    }
    let expiration_with_skew = expires_at.saturating_add(policy.clock_skew_seconds());
    if now >= expiration_with_skew {
        return Err(error(TokenErrorKind::Expired, "signed token has expired"));
    }
    Ok(())
}

fn parse_audiences(value: &Value) -> Result<BTreeSet<String>, TokenError> {
    let mut audiences = BTreeSet::new();
    let mut total_bytes = 0_usize;
    match value {
        Value::String(value) => insert_audience(&mut audiences, &mut total_bytes, value)?,
        Value::Array(values) if !values.is_empty() && values.len() <= MAXIMUM_AUDIENCES => {
            for value in values {
                insert_audience(
                    &mut audiences,
                    &mut total_bytes,
                    value.as_str().ok_or_else(|| {
                        malformed("signed token audience entries must be strings")
                    })?,
                )?;
            }
        }
        _ => return Err(malformed("signed token audience is invalid")),
    }
    Ok(audiences)
}

fn insert_audience(
    audiences: &mut BTreeSet<String>,
    total_bytes: &mut usize,
    value: &str,
) -> Result<(), TokenError> {
    if value.is_empty()
        || value.len() > MAXIMUM_AUDIENCE_BYTES
        || value.trim() != value
        || value.chars().any(char::is_control)
    {
        return Err(malformed("signed token audience entry is invalid"));
    }
    *total_bytes = total_bytes
        .checked_add(value.len())
        .ok_or_else(|| malformed("signed token audience size overflow"))?;
    if *total_bytes > MAXIMUM_AUDIENCE_TOTAL_BYTES || !audiences.insert(value.to_owned()) {
        return Err(malformed(
            "signed token audiences are duplicate or too large",
        ));
    }
    Ok(())
}

fn validate_cognivium_members(value: &Map<String, Value>) -> Result<(), TokenError> {
    if value.keys().any(|name| {
        !matches!(
            name.as_str(),
            "tenant" | "capabilities" | "resources" | "workspaces" | "purposes"
        )
    }) {
        return Err(malformed("cognivium claim contains an unknown member"));
    }
    Ok(())
}

fn required_identifier_set(
    value: &Map<String, Value>,
    name: &'static str,
) -> Result<BTreeSet<String>, TokenError> {
    let values = value
        .get(name)
        .ok_or_else(|| malformed("signed token requires a constraint set"))?;
    parse_identifier_set(values, false)
}

fn optional_identifier_set(
    value: &Map<String, Value>,
    name: &'static str,
) -> Result<BTreeSet<String>, TokenError> {
    value.get(name).map_or_else(
        || Ok(BTreeSet::new()),
        |values| parse_identifier_set(values, false),
    )
}

fn parse_identifier_set(value: &Value, allow_empty: bool) -> Result<BTreeSet<String>, TokenError> {
    let values = value
        .as_array()
        .filter(|values| values.len() <= MAXIMUM_SET_ITEMS && (allow_empty || !values.is_empty()))
        .ok_or_else(|| malformed("signed token constraint set is invalid"))?;
    let mut result = BTreeSet::new();
    let mut total_bytes = 0_usize;
    for value in values {
        let value = value
            .as_str()
            .ok_or_else(|| malformed("signed token constraint entries must be strings"))?;
        validate_identifier(value)?;
        total_bytes = total_bytes
            .checked_add(value.len())
            .ok_or_else(|| malformed("signed token constraint size overflow"))?;
        if total_bytes > MAXIMUM_SET_TOTAL_BYTES || !result.insert(value.to_owned()) {
            return Err(malformed(
                "signed token constraints are duplicate or too large",
            ));
        }
    }
    Ok(result)
}

fn required_text<'a>(
    object: &'a Map<String, Value>,
    name: &'static str,
    maximum_bytes: usize,
) -> Result<&'a str, TokenError> {
    object
        .get(name)
        .and_then(Value::as_str)
        .filter(|value| !value.is_empty() && value.len() <= maximum_bytes && value.trim() == *value)
        .ok_or_else(|| malformed("signed token string claim is missing or invalid"))
}

fn required_u64(object: &Map<String, Value>, name: &'static str) -> Result<u64, TokenError> {
    object
        .get(name)
        .and_then(Value::as_u64)
        .ok_or_else(|| malformed("signed token time claim is missing or invalid"))
}

fn optional_u64(
    object: &Map<String, Value>,
    name: &'static str,
) -> Result<Option<u64>, TokenError> {
    object
        .get(name)
        .map(|value| {
            value
                .as_u64()
                .ok_or_else(|| malformed("signed token optional time claim is invalid"))
        })
        .transpose()
}

fn validate_identifier(value: &str) -> Result<(), TokenError> {
    if value.is_empty()
        || value.len() > MAXIMUM_IDENTIFIER_BYTES
        || value.trim() != value
        || value
            .chars()
            .any(|character| character.is_control() || matches!(character, '|' | '+' | ',' | '='))
    {
        return Err(malformed("signed token identifier is invalid"));
    }
    Ok(())
}

const fn error(kind: TokenErrorKind, message: &'static str) -> TokenError {
    TokenError::new(kind, message)
}
