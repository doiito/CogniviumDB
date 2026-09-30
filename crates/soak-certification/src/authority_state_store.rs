use std::fs::{self, File, OpenOptions};
use std::io::{ErrorKind, Read, Write};
use std::os::unix::fs::{DirBuilderExt, OpenOptionsExt, PermissionsExt};
use std::path::{Path, PathBuf};

use cognivium_common::Result;

use crate::authority_faults::{AuthorityStateFaultPoint as P, AuthorityStateHooks};
use crate::authority_progress::AuthorityProgress;
use crate::authority_state::{AuthorityState, DirectoryStamp, VerifiedAuthorityState};
use crate::authority_state_wire::{self, AUTHORITY_STATE_BYTES};
use crate::error::{corrupt, invalid, io};
use crate::{SoakPlan, WorkloadPlan};

pub(crate) const AUTHORITY_STATE_DIRECTORY: &str = "authority";
const SLOT_NAMES: [&str; 2] = ["slot-0.bin", "slot-1.bin"];

#[derive(Debug)]
pub(crate) struct AuthorityStateStore {
    root: PathBuf,
    current: Option<VerifiedAuthorityState>,
    reset_required: bool,
    hooks: AuthorityStateHooks,
}

impl AuthorityStateStore {
    pub(crate) fn initialize(state_root: &Path) -> Result<()> {
        require_real_directory(state_root, "soak state directory")?;
        let root = state_root.join(AUTHORITY_STATE_DIRECTORY);
        match fs::symlink_metadata(&root) {
            Ok(_) => return Err(corrupt("soak authority state namespace already exists")),
            Err(error) if error.kind() == ErrorKind::NotFound => {}
            Err(error) => return Err(io("inspect soak authority state namespace", error)),
        }
        let mut builder = fs::DirBuilder::new();
        builder.mode(0o700);
        builder
            .create(&root)
            .map_err(|error| io("create soak authority state namespace", error))?;
        sync_directory(&root)?;
        sync_directory(state_root)
    }

    pub(crate) fn open(
        state_root: &Path,
        plan: &SoakPlan,
        workload: &WorkloadPlan,
        hooks: AuthorityStateHooks,
    ) -> Result<Self> {
        require_real_directory(state_root, "soak state directory")?;
        validate_state_root(state_root)?;
        let root = state_root.join(AUTHORITY_STATE_DIRECTORY);
        require_private_directory(&root)?;
        let mut paths: [Option<PathBuf>; 2] = [None, None];
        for entry in
            fs::read_dir(&root).map_err(|error| io("read soak authority state namespace", error))?
        {
            let entry = entry.map_err(|error| io("read soak authority state entry", error))?;
            let kind = entry
                .file_type()
                .map_err(|error| io("inspect soak authority state entry", error))?;
            if kind.is_symlink() || !kind.is_file() {
                return Err(corrupt("soak authority state entry is not a real file"));
            }
            let name = entry
                .file_name()
                .into_string()
                .map_err(|_| corrupt("soak authority state filename is not UTF-8"))?;
            let slot = SLOT_NAMES
                .iter()
                .position(|expected| *expected == name)
                .ok_or_else(|| {
                    corrupt("soak authority state namespace contains an unknown entry")
                })?;
            if entry
                .metadata()
                .map_err(|error| io("inspect soak authority state permissions", error))?
                .permissions()
                .mode()
                & 0o077
                != 0
            {
                return Err(invalid(
                    "soak authority state slot grants group or other access",
                ));
            }
            if paths[slot].replace(entry.path()).is_some() {
                return Err(corrupt("soak authority state slot is duplicated"));
            }
        }
        let mut valid: [Option<VerifiedAuthorityState>; 2] = [None, None];
        let mut invalid_present = false;
        for slot in 0..2 {
            let Some(path) = paths[slot].as_ref() else {
                continue;
            };
            let bytes = match read_exact_state(path) {
                Ok(bytes) => bytes,
                Err(error) if error.code == "SOAK_CORRUPT" => {
                    invalid_present = true;
                    continue;
                }
                Err(error) => return Err(error),
            };
            match authority_state_wire::decode(&bytes, plan, workload) {
                Ok(state) if state.state.generation % 2 == slot as u64 => {
                    valid[slot] = Some(state);
                }
                Ok(_) | Err(_) => invalid_present = true,
            }
        }
        let (current, reset_required) = select(valid, invalid_present)?;
        Ok(Self {
            root,
            current,
            reset_required,
            hooks,
        })
    }

    pub(crate) const fn current(&self) -> Option<&VerifiedAuthorityState> {
        self.current.as_ref()
    }

    pub(crate) fn require_rebuild(&mut self) {
        self.current = None;
        self.reset_required = true;
    }

    pub(crate) fn publish(
        &mut self,
        plan: &SoakPlan,
        workload: &WorkloadPlan,
        progress: AuthorityProgress,
        events_stamp: DirectoryStamp,
        diagnostics_stamp: DirectoryStamp,
    ) -> Result<&VerifiedAuthorityState> {
        progress.validate(plan)?;
        if self.reset_required {
            self.remove_slot(0)?;
            self.hooks.hit(P::ResetSlotZeroRemoved)?;
            self.remove_slot(1)?;
            self.hooks.hit(P::ResetSlotOneRemoved)?;
            sync_directory(&self.root)?;
            self.hooks.hit(P::ResetDirectorySynced)?;
            self.current = None;
            self.reset_required = false;
        }
        let state = match self.current.as_ref() {
            Some(previous) => previous.state.successor(
                plan,
                workload,
                previous.digest,
                progress,
                events_stamp,
                diagnostics_stamp,
            )?,
            None => AuthorityState::new(
                plan,
                workload,
                0,
                [0; 32],
                progress,
                events_stamp,
                diagnostics_stamp,
            )?,
        };
        let bytes = authority_state_wire::encode(&state, plan, workload)?;
        let target = (state.generation % 2) as usize;
        self.remove_slot(target)?;
        self.hooks.hit(P::TargetRemoved)?;
        sync_directory(&self.root)?;
        self.hooks.hit(P::RemovalDirectorySynced)?;
        let path = self.root.join(SLOT_NAMES[target]);
        let mut file = OpenOptions::new()
            .write(true)
            .create_new(true)
            .mode(0o600)
            .open(&path)
            .map_err(|error| io("create soak authority state slot", error))?;
        self.hooks.hit(P::SlotCreated)?;
        file.write_all(&bytes)
            .map_err(|error| io("write soak authority state slot", error))?;
        self.hooks.hit(P::SlotWritten)?;
        file.sync_all()
            .map_err(|error| io("sync soak authority state slot", error))?;
        self.hooks.hit(P::SlotSynced)?;
        drop(file);
        let readback = read_exact_state(&path)?;
        if readback.as_slice() != bytes {
            return Err(corrupt("soak authority state readback changed"));
        }
        let verified = authority_state_wire::decode(&readback, plan, workload)?;
        if verified.state != state {
            return Err(corrupt("soak authority state readback differs"));
        }
        self.hooks.hit(P::SlotReadbackVerified)?;
        sync_directory(&self.root)?;
        self.hooks.hit(P::StateDirectorySynced)?;
        self.current = Some(verified);
        Ok(self.current.as_ref().expect("published authority state"))
    }

    fn remove_slot(&self, slot: usize) -> Result<()> {
        let path = self.root.join(SLOT_NAMES[slot]);
        match fs::symlink_metadata(&path) {
            Ok(metadata) => {
                if metadata.file_type().is_symlink() || !metadata.is_file() {
                    return Err(corrupt("soak authority state slot is not a real file"));
                }
                fs::remove_file(&path)
                    .map_err(|error| io("remove old soak authority state slot", error))
            }
            Err(error) if error.kind() == ErrorKind::NotFound => Ok(()),
            Err(error) => Err(io("inspect old soak authority state slot", error)),
        }
    }
}

fn validate_state_root(root: &Path) -> Result<()> {
    let mut authority_seen = false;
    let mut requests_seen = false;
    for entry in fs::read_dir(root).map_err(|error| io("read soak state namespace", error))? {
        let entry = entry.map_err(|error| io("read soak state entry", error))?;
        let kind = entry
            .file_type()
            .map_err(|error| io("inspect soak state entry", error))?;
        if kind.is_symlink() || !kind.is_dir() {
            return Err(corrupt("soak state entry is not a real directory"));
        }
        match entry.file_name().to_str() {
            Some(AUTHORITY_STATE_DIRECTORY) if !authority_seen => authority_seen = true,
            Some("requests") if !requests_seen => requests_seen = true,
            Some(AUTHORITY_STATE_DIRECTORY | "requests") => {
                return Err(corrupt("soak state directory entry is duplicated"));
            }
            _ => return Err(corrupt("soak state namespace contains an unknown entry")),
        }
    }
    if !authority_seen {
        return Err(corrupt("soak authority state namespace is missing"));
    }
    Ok(())
}

fn select(
    mut states: [Option<VerifiedAuthorityState>; 2],
    invalid_present: bool,
) -> Result<(Option<VerifiedAuthorityState>, bool)> {
    match (states[0].take(), states[1].take()) {
        (None, None) => Ok((None, invalid_present)),
        (Some(state), None) | (None, Some(state)) => Ok((Some(state), false)),
        (Some(first), Some(second)) => {
            let (older, newer) = if first.state.generation < second.state.generation {
                (first, second)
            } else {
                (second, first)
            };
            if older.state.generation.checked_add(1) != Some(newer.state.generation)
                || newer.state.previous_state_digest != older.digest
            {
                return Ok((None, true));
            }
            Ok((Some(newer), false))
        }
    }
}

fn require_private_directory(path: &Path) -> Result<()> {
    let metadata = fs::symlink_metadata(path)
        .map_err(|error| io("inspect soak authority state namespace", error))?;
    if metadata.file_type().is_symlink() || !metadata.is_dir() {
        return Err(corrupt(
            "soak authority state namespace is not a real directory",
        ));
    }
    if metadata.permissions().mode() & 0o077 != 0 {
        return Err(invalid(
            "soak authority state namespace grants group or other access",
        ));
    }
    Ok(())
}

fn require_real_directory(path: &Path, context: &str) -> Result<()> {
    let metadata = fs::symlink_metadata(path).map_err(|error| io(context, error))?;
    if metadata.file_type().is_symlink() || !metadata.is_dir() {
        return Err(corrupt(format!("{context} is not a real directory")));
    }
    Ok(())
}

fn read_exact_state(path: &Path) -> Result<[u8; AUTHORITY_STATE_BYTES]> {
    let metadata = fs::symlink_metadata(path)
        .map_err(|error| io("inspect soak authority state slot", error))?;
    if metadata.file_type().is_symlink()
        || !metadata.is_file()
        || metadata.len() != AUTHORITY_STATE_BYTES as u64
    {
        return Err(corrupt("soak authority state slot shape is invalid"));
    }
    let mut file = File::open(path).map_err(|error| io("open soak authority state slot", error))?;
    let mut output = [0_u8; AUTHORITY_STATE_BYTES];
    file.read_exact(&mut output)
        .map_err(|error| io("read soak authority state slot", error))?;
    let mut trailing = [0_u8; 1];
    if file
        .read(&mut trailing)
        .map_err(|error| io("read soak authority state trailing byte", error))?
        != 0
    {
        return Err(corrupt("soak authority state slot grew while read"));
    }
    Ok(output)
}

fn sync_directory(path: &Path) -> Result<()> {
    File::open(path)
        .and_then(|directory| directory.sync_all())
        .map_err(|error| io("sync soak authority state directory", error))
}
