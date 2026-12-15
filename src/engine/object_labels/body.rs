use super::*;

pub(super) fn valid(value: &str) -> bool {
    !value.is_empty()
        && value.len() <= 256
        && value.trim() == value
        && !value.chars().any(char::is_control)
}
pub(super) fn validate_target(target: &ObjectLabelTarget) -> Result<()> {
    if target.kind == ObjectKind::SecurityPolicy || !valid(&target.id) {
        return Err(Error::InvalidInput("invalid business label target".into()));
    }
    Ok(())
}
pub(super) fn validate_metadata(value: &ObjectLabelMetadata) -> Result<()> {
    if [
        &value.workspace,
        &value.owner,
        &value.classification,
        &value.source,
    ]
    .into_iter()
    .flatten()
    .any(|x| !valid(x))
        || value.labels.len() > 32
        || value
            .labels
            .iter()
            .any(|(k, v)| k.len() > 128 || !valid(k) || !valid(v))
    {
        return Err(Error::InvalidInput(
            "trusted label metadata is invalid or excessive".into(),
        ));
    }
    Ok(())
}
pub(super) fn validate_request(request: &ObjectLabelUpdateRequest) -> Result<Deadline> {
    validate_target(&request.target)?;
    validate_metadata(&request.metadata)?;
    if request.expected_object_version == 0
        || request.expected_object_commit == 0
        || request.expected_object_version > request.expected_object_commit
        || request.expected_revision == Some(0)
    {
        return Err(Error::InvalidInput(
            "label object/version expectation is invalid".into(),
        ));
    }
    object_policy::deadline(request.deadline_ms)
}
impl ObjectLabelUpdateRequest {
    /// Network adapters must call this duplicate-safe bounded decoder, rather
    /// than decoding a security body through a permissive business JSON path.
    pub fn from_json(bytes: &[u8]) -> Result<Self> {
        let value =
            cognivium_strict_json::parse_strict_json(bytes, 64 * 1024, 4, 128).map_err(|_| {
                Error::InvalidInput("trusted label request JSON is invalid or excessive".into())
            })?;
        let request: Self = serde_json::from_value(value)
            .map_err(|_| Error::InvalidInput("trusted label request fields are invalid".into()))?;
        validate_request(&request)?;
        Ok(request)
    }
}
pub(super) fn canonical(value: &StoredObjectLabels) -> Result<Vec<u8>> {
    canonical_with_commit_relation(value, false)
}
pub(super) fn canonical_created(value: &StoredObjectLabels) -> Result<Vec<u8>> {
    canonical_with_commit_relation(value, true)
}
fn canonical_with_commit_relation(
    value: &StoredObjectLabels,
    same_commit_creation: bool,
) -> Result<Vec<u8>> {
    validate_target(&value.target)?;
    validate_metadata(&value.metadata)?;
    if !valid(&value.tenant)
        || value.format_version != 1
        || value.revision == 0
        || value.commit_seq == 0
        || value.object_version == 0
        || value.object_commit == 0
        || value.object_version > value.object_commit
        || if same_commit_creation {
            value.object_version != 1
                || value.revision != 1
                || value.object_commit != value.commit_seq
        } else {
            value.object_commit >= value.commit_seq
        }
    {
        return Err(corrupt_message(
            "trusted label identity or version is invalid",
        ));
    }
    let bytes = serde_json::to_vec(value)?;
    if bytes.len() > cognivium_authenticated_map::MAXIMUM_VALUE_BYTES {
        return Err(Error::InvalidInput(
            "trusted label canonical value exceeds 16 KiB".into(),
        ));
    }
    Ok(bytes)
}
pub(super) fn decode(
    bytes: &[u8],
    tenant: &str,
    target: &ObjectLabelTarget,
) -> Result<StoredObjectLabels> {
    let json = cognivium_strict_json::parse_strict_json(
        bytes,
        cognivium_authenticated_map::MAXIMUM_VALUE_BYTES,
        4,
        128,
    )
    .map_err(|_| corrupt_message("trusted label leaf JSON is invalid"))?;
    let value: StoredObjectLabels = serde_json::from_value(json)
        .map_err(|_| corrupt_message("trusted label leaf fields are invalid"))?;
    let canonical = if value.object_commit == value.commit_seq {
        canonical_created(&value)?
    } else {
        canonical(&value)?
    };
    if value.tenant != tenant || &value.target != target || canonical != bytes {
        return Err(corrupt_message(
            "trusted label leaf identity or canonical encoding differs",
        ));
    }
    Ok(value)
}
