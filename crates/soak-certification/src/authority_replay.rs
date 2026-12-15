use std::fs;
use std::io::ErrorKind;
use std::path::Path;

use cognivium_common::Result;

use crate::authority_progress::AuthorityProgress;
use crate::authority_state::{DirectoryStamp, VerifiedAuthorityState};
use crate::diagnostic_wire::DIAGNOSTIC_BYTES;
use crate::error::{corrupt, io};
use crate::store::{
    DIAGNOSTICS_DIRECTORY, EVENTS_DIRECTORY, decode_event_for_workload, diagnostic_name,
    event_name, pending_diagnostic_name, pending_name, read_exact_file,
};
use crate::wire::EVENT_BYTES;
use crate::{AttemptDiagnostic, SoakPlan, WorkloadPlan};

pub(crate) fn resume_unchanged(
    root: &Path,
    plan: &SoakPlan,
    workload: &WorkloadPlan,
    selected: Option<&VerifiedAuthorityState>,
) -> Result<Option<AuthorityProgress>> {
    let Some(selected) = selected else {
        return Ok(None);
    };
    let progress = &selected.state.progress;
    if progress.full_rescan_due(plan)? {
        return Ok(None);
    }
    let events = root.join(EVENTS_DIRECTORY);
    let diagnostics = root.join(DIAGNOSTICS_DIRECTORY);
    let events_stamp = DirectoryStamp::capture(&events, "inspect soak events directory stamp")?;
    let diagnostics_stamp =
        DirectoryStamp::capture(&diagnostics, "inspect soak diagnostics directory stamp")?;
    if events_stamp != selected.state.events_stamp
        || diagnostics_stamp != selected.state.diagnostics_stamp
    {
        return Ok(None);
    }
    if !event_anchor_matches(&events, plan, workload, progress)?
        || !diagnostic_anchor_matches(&diagnostics, plan, progress)?
        || !tail_boundary_is_empty(&events, &diagnostics, progress)?
    {
        return Ok(None);
    }
    Ok(Some(progress.clone()))
}

fn tail_boundary_is_empty(
    events: &Path,
    diagnostics: &Path,
    progress: &AuthorityProgress,
) -> Result<bool> {
    let event_sequence = progress.aggregate.event_count;
    let diagnostic_attempt = progress
        .current_failed_attempts
        .checked_add(1)
        .ok_or_else(|| corrupt("soak authority diagnostic boundary overflows"))?;
    exact_tail_boundary_is_empty(
        events,
        diagnostics,
        event_sequence,
        diagnostic_attempt,
        progress.last_diagnostic_identity,
    )
}

fn exact_tail_boundary_is_empty(
    events: &Path,
    diagnostics: &Path,
    event_sequence: u64,
    diagnostic_attempt: u32,
    last_diagnostic_identity: Option<(u64, u32)>,
) -> Result<bool> {
    for path in [
        events.join(event_name(event_sequence)),
        events.join(pending_name(event_sequence)),
        diagnostics.join(diagnostic_name(event_sequence, diagnostic_attempt)),
        diagnostics.join(pending_diagnostic_name(event_sequence, diagnostic_attempt)),
    ] {
        if boundary_member_exists(&path)? {
            return Ok(false);
        }
    }
    if let Some(previous_sequence) = event_sequence.checked_sub(1)
        && boundary_member_exists(&events.join(pending_name(previous_sequence)))?
    {
        return Ok(false);
    }
    if let Some((sequence, attempt)) = last_diagnostic_identity
        && boundary_member_exists(&diagnostics.join(pending_diagnostic_name(sequence, attempt)))?
    {
        return Ok(false);
    }
    Ok(true)
}

fn boundary_member_exists(path: &Path) -> Result<bool> {
    match fs::symlink_metadata(path) {
        Ok(_) => Ok(true),
        Err(error) if error.kind() == ErrorKind::NotFound => Ok(false),
        Err(error) => Err(io("inspect soak authority tail boundary", error)),
    }
}

pub(crate) fn replay_suffix(
    root: &Path,
    plan: &SoakPlan,
    workload: &WorkloadPlan,
    base: &AuthorityProgress,
    event_count: u64,
    diagnostic_count: u64,
) -> Result<Option<AuthorityProgress>> {
    if event_count < base.aggregate.event_count || diagnostic_count < base.diagnostic_count {
        return Ok(None);
    }
    let suffix_records = event_count
        .checked_sub(base.aggregate.event_count)
        .and_then(|events| {
            diagnostic_count
                .checked_sub(base.diagnostic_count)
                .and_then(|diagnostics| events.checked_add(diagnostics))
        })
        .ok_or_else(|| corrupt("soak authority suffix record count is invalid"))?;
    if suffix_records > plan.authority_state.max_tail_records {
        return Ok(None);
    }
    let events = root.join(EVENTS_DIRECTORY);
    let diagnostics = root.join(DIAGNOSTICS_DIRECTORY);
    if !event_anchor_matches(&events, plan, workload, base)?
        || !diagnostic_anchor_matches(&diagnostics, plan, base)?
    {
        return Ok(None);
    }
    let mut progress = base.clone();
    while progress.aggregate.event_count < event_count {
        let sequence = progress.aggregate.event_count;
        let bytes = read_exact_file::<EVENT_BYTES>(
            &events.join(event_name(sequence)),
            "soak committed event suffix",
        )?;
        let event = decode_event_for_workload(plan, workload, &bytes)?;
        if event.event().sequence != sequence {
            return Err(corrupt(
                "soak suffix event filename and payload sequence differ",
            ));
        }
        let failed_attempts = event
            .event()
            .attempt
            .checked_sub(1)
            .ok_or_else(|| corrupt("soak suffix event attempt is zero"))?;
        while progress.current_failed_attempts < failed_attempts {
            let attempt = progress
                .current_failed_attempts
                .checked_add(1)
                .ok_or_else(|| corrupt("soak suffix diagnostic attempt overflows"))?;
            apply_diagnostic(&diagnostics, plan, &mut progress, sequence, attempt)?;
        }
        progress.apply_event(plan, workload, &event)?;
    }
    while progress.diagnostic_count < diagnostic_count {
        let sequence = progress.aggregate.event_count;
        let attempt = progress
            .current_failed_attempts
            .checked_add(1)
            .ok_or_else(|| corrupt("soak suffix diagnostic attempt overflows"))?;
        apply_diagnostic(&diagnostics, plan, &mut progress, sequence, attempt)?;
    }
    if progress.aggregate.event_count != event_count
        || progress.diagnostic_count != diagnostic_count
    {
        return Err(corrupt("soak authority suffix did not reach its inventory"));
    }
    if progress.full_rescan_due(plan)? {
        return Ok(None);
    }
    Ok(Some(progress))
}

fn apply_diagnostic(
    directory: &Path,
    plan: &SoakPlan,
    progress: &mut AuthorityProgress,
    sequence: u64,
    attempt: u32,
) -> Result<()> {
    let bytes = read_exact_file::<DIAGNOSTIC_BYTES>(
        &require_suffix_file(
            &directory.join(diagnostic_name(sequence, attempt)),
            "soak diagnostic chain has a missing suffix member",
        )?,
        "soak committed diagnostic suffix",
    )?;
    let verified = AttemptDiagnostic::decode(plan, &bytes)?;
    if verified.diagnostic().sequence != sequence || verified.diagnostic().attempt != attempt {
        return Err(corrupt(
            "soak suffix diagnostic filename and payload identity differ",
        ));
    }
    progress.apply_diagnostic(plan, &verified)
}

fn event_anchor_matches(
    directory: &Path,
    plan: &SoakPlan,
    workload: &WorkloadPlan,
    progress: &AuthorityProgress,
) -> Result<bool> {
    let Some(sequence) = progress.aggregate.event_count.checked_sub(1) else {
        return Ok(true);
    };
    let path = directory.join(event_name(sequence));
    if !anchor_file_exists(&path, "inspect soak authority event anchor")? {
        return Ok(false);
    }
    let bytes = match read_exact_file::<EVENT_BYTES>(&path, "soak authority state event anchor") {
        Ok(bytes) => bytes,
        Err(error) if error.code == "SOAK_CORRUPT" => return Ok(false),
        Err(error) => return Err(error),
    };
    let verified = match decode_event_for_workload(plan, workload, &bytes) {
        Ok(verified) => verified,
        Err(error) if error.code == "SOAK_CORRUPT" => return Ok(false),
        Err(error) => return Err(error),
    };
    let event = verified.event();
    Ok(event.sequence == sequence
        && verified.digest() == progress.aggregate.final_event_digest
        && event.database_head_after == progress.aggregate.final_database_head
        && Some(event.database_identity_digest) == progress.last_database_identity_digest
        && Some(event.finished_unix_ms) == progress.last_finished_unix_ms)
}

fn diagnostic_anchor_matches(
    directory: &Path,
    plan: &SoakPlan,
    progress: &AuthorityProgress,
) -> Result<bool> {
    let Some((sequence, attempt)) = progress.last_diagnostic_identity else {
        return Ok(true);
    };
    let path = directory.join(diagnostic_name(sequence, attempt));
    if !anchor_file_exists(&path, "inspect soak authority diagnostic anchor")? {
        return Ok(false);
    }
    let bytes = match read_exact_file::<DIAGNOSTIC_BYTES>(
        &path,
        "soak authority state diagnostic anchor",
    ) {
        Ok(bytes) => bytes,
        Err(error) if error.code == "SOAK_CORRUPT" => return Ok(false),
        Err(error) => return Err(error),
    };
    let verified = match AttemptDiagnostic::decode(plan, &bytes) {
        Ok(verified) => verified,
        Err(error) if error.code == "SOAK_CORRUPT" => return Ok(false),
        Err(error) => return Err(error),
    };
    if verified.diagnostic().sequence != sequence || verified.diagnostic().attempt != attempt {
        return Err(corrupt(
            "soak authority state diagnostic anchor identity differs",
        ));
    }
    Ok(verified.digest() == progress.last_diagnostic_digest)
}

fn anchor_file_exists(path: &Path, context: &str) -> Result<bool> {
    match fs::symlink_metadata(path) {
        Ok(metadata) => Ok(!metadata.file_type().is_symlink() && metadata.is_file()),
        Err(error) if error.kind() == ErrorKind::NotFound => Ok(false),
        Err(error) => Err(io(context, error)),
    }
}

fn require_suffix_file(path: &Path, missing: &str) -> Result<std::path::PathBuf> {
    match fs::symlink_metadata(path) {
        Ok(metadata) if !metadata.file_type().is_symlink() && metadata.is_file() => {
            Ok(path.to_path_buf())
        }
        Ok(_) => Err(corrupt("soak authority suffix member is not a real file")),
        Err(error) if error.kind() == ErrorKind::NotFound => Err(corrupt(missing)),
        Err(error) => Err(io("inspect soak authority suffix member", error)),
    }
}

#[cfg(test)]
mod tests {
    use std::fs;

    use tempfile::tempdir;

    use super::exact_tail_boundary_is_empty;
    use crate::store::{pending_diagnostic_name, pending_name};

    #[test]
    fn exact_tail_boundary_checks_just_committed_pending_members() {
        let temporary = tempdir().unwrap();
        let events = temporary.path().join("events");
        let diagnostics = temporary.path().join("diagnostics");
        fs::create_dir(&events).unwrap();
        fs::create_dir(&diagnostics).unwrap();

        assert!(exact_tail_boundary_is_empty(&events, &diagnostics, 1, 1, Some((0, 1))).unwrap());

        let previous_event_pending = events.join(pending_name(0));
        fs::write(&previous_event_pending, []).unwrap();
        assert!(!exact_tail_boundary_is_empty(&events, &diagnostics, 1, 1, Some((0, 1))).unwrap());
        fs::remove_file(previous_event_pending).unwrap();

        fs::write(diagnostics.join(pending_diagnostic_name(0, 1)), []).unwrap();
        assert!(!exact_tail_boundary_is_empty(&events, &diagnostics, 1, 1, Some((0, 1))).unwrap());
    }
}
