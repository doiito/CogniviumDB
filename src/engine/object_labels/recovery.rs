//! Validate identity at the exact verified predecessor, never at a user chosen
//! historic snapshot and never by scanning the process's business history Vecs.
use super::*;

pub(in crate::engine) fn validate_target_history(
    storage: &LocalStorage,
    record: &DurableRecord,
    prefix_source: [u8; 32],
    deadline: Deadline,
) -> Result<()> {
    let DurableRecord::Integration(record) = record else {
        return Ok(());
    };
    let (target, expected, created) = match &record.operation {
        IntegrationOperation::UpdateObjectLabels { application: app } => (
            &app.value.target,
            Some((app.value.object_version, app.value.object_commit)),
            false,
        ),
        IntegrationOperation::CreateLabeledResource {
            application: app, ..
        } => (&app.value.target, None, true),
        _ => return Ok(()),
    };
    check_deadline(deadline)?;
    let before = record
        .commit_seq
        .checked_sub(1)
        .ok_or_else(|| corrupt_message("label history sequence is invalid"))?;
    let head = storage.head().map_err(storage_error)?.0;
    let snapshot = authority::AuthorityRepository::capture_authority(storage, head, before)?;
    let actual = snapshot.object_identity_at_verified_history(
        &record.tenant_id,
        target.kind,
        &target.id,
        prefix_source,
        deadline,
    );
    if created {
        match actual {
            Err(Error::NotFound) => {}
            Ok(_) => {
                return Err(corrupt_message(
                    "atomic creation identity existed in history",
                ));
            }
            Err(error) => return Err(error),
        }
    } else {
        let actual = actual.map_err(|error| match error {
            Error::NotFound => corrupt_message("label history target has no identity"),
            other => other,
        })?;
        if expected != Some((actual.version, actual.commit_seq)) {
            return Err(corrupt_message("label history target is missing or stale"));
        }
    }
    check_deadline(deadline)
}
