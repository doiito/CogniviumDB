//! Bidirectional integrity proof between current authority and expiry schedule.

use cognivium_storage_api::StorageEngine;
use cognivium_types::CommitSeq;

use super::super::*;
use super::format;
use super::validate_observation_shape;

pub(in crate::engine) fn verify_persistent_schedule(
    storage: &LocalStorage,
    state: &State,
) -> Result<()> {
    verify_persistent_schedule_inner(storage, state, None)
}

pub(in crate::engine) fn verify_persistent_schedule_with_deadline(
    storage: &LocalStorage,
    state: &State,
    deadline: Deadline,
) -> Result<()> {
    let result = verify_persistent_schedule_inner(storage, state, Some(deadline));
    deadline.check().map_err(|_| Error::DeadlineExceeded)?;
    result
}

fn check_deadline(deadline: Option<Deadline>) -> Result<()> {
    deadline
        .map(Deadline::check)
        .transpose()
        .map_err(|_| Error::DeadlineExceeded)?;
    Ok(())
}

fn verify_persistent_schedule_inner(
    storage: &LocalStorage,
    state: &State,
    deadline: Option<Deadline>,
) -> Result<()> {
    check_deadline(deadline)?;
    if storage.head().map_err(storage_error)?.0 != state.commit_seq {
        return Err(corrupt_message(
            "observation expiry verification head mismatch",
        ));
    }
    let snapshot = storage
        .snapshot(CommitSeq(state.commit_seq))
        .map_err(storage_error)?;
    let mut expected = 0usize;
    for observation in state.knowledge.observations.values() {
        check_deadline(deadline)?;
        validate_observation_shape(observation)?;
        let Some(_) = observation.quarantine else {
            continue;
        };
        expected = expected
            .checked_add(1)
            .ok_or_else(|| corrupt_message("observation expiry count overflows"))?;
        let key = format::schedule_key(observation)?;
        let row = snapshot
            .get_row(&key)
            .map_err(storage_error)?
            .ok_or_else(|| {
                corrupt_message(format!(
                    "observation {} expiry schedule is missing",
                    observation.id
                ))
            })?;
        let decoded = format::decode(&row)?;
        format::verify_schedule_binding(&decoded, observation)?;
    }

    let mut actual = 0usize;
    let mut domain_error = None;
    snapshot
        .scan_type_batches(format::TYPE_URL, 256, &mut |batch| {
            if let Err(error) = check_deadline(deadline) {
                domain_error = Some(error);
                return Ok(false);
            }
            for row in batch {
                if let Err(error) = check_deadline(deadline) {
                    domain_error = Some(error);
                    return Ok(false);
                }
                actual = match actual.checked_add(1) {
                    Some(value) => value,
                    None => {
                        domain_error = Some(corrupt_message(
                            "observation expiry schedule count overflows",
                        ));
                        return Ok(false);
                    }
                };
                let result = format::decode(row).and_then(|decoded| {
                    let observation = state
                        .knowledge
                        .observations
                        .get(&decoded.observation_id)
                        .ok_or_else(|| {
                            corrupt_message(
                                "observation expiry schedule points to missing authority",
                            )
                        })?;
                    format::verify_schedule_binding(&decoded, observation)
                });
                if let Err(error) = result {
                    domain_error = Some(error);
                    return Ok(false);
                }
            }
            Ok(true)
        })
        .map_err(storage_error)?;
    if let Some(error) = domain_error {
        return Err(error);
    }
    check_deadline(deadline)?;
    if actual != expected {
        return Err(corrupt_message(
            "observation expiry schedule cardinality disagrees with authority",
        ));
    }
    Ok(())
}
