use std::fs::{self, File, OpenOptions};
use std::io::{ErrorKind, Read, Write};
use std::os::unix::fs::{DirBuilderExt, OpenOptionsExt, PermissionsExt};
use std::path::{Path, PathBuf};

use cognivium_common::Result;
use cognivium_soak_certification::{SoakPlan, WINDOW_REQUEST_BYTES, WindowRequest, WorkloadPlan};

use crate::error::{corrupt, invalid, io, limit};

const STATE_DIRECTORY: &str = "state";
const REQUESTS_DIRECTORY: &str = "requests";

#[derive(Debug)]
pub(crate) struct PublishedRequest {
    pub(crate) request: WindowRequest,
    pub(crate) path: PathBuf,
}

#[derive(Debug, Clone, Copy)]
struct Binding {
    plan_digest: [u8; 32],
    workload_digest: [u8; 32],
    records: u64,
}

#[derive(Debug)]
pub(crate) struct RequestStore {
    root: PathBuf,
    binding: Option<Binding>,
}

impl RequestStore {
    pub(crate) fn open(control_root: &Path) -> Result<Self> {
        let control_root = canonical_directory(control_root, "soak control root")?;
        let state = control_root.join(STATE_DIRECTORY);
        canonical_directory(&state, "soak state directory")?;
        let root = state.join(REQUESTS_DIRECTORY);
        match fs::symlink_metadata(&root) {
            Ok(metadata) => {
                if metadata.file_type().is_symlink() || !metadata.is_dir() {
                    return Err(corrupt("soak request namespace is not a real directory"));
                }
                if metadata.permissions().mode() & 0o077 != 0 {
                    return Err(invalid(
                        "soak request namespace must not grant group or other access",
                    ));
                }
            }
            Err(error) if error.kind() == ErrorKind::NotFound => {
                let mut builder = fs::DirBuilder::new();
                builder.mode(0o700);
                builder
                    .create(&root)
                    .map_err(|error| io("create soak request namespace", error))?;
                sync_directory(&state)?;
            }
            Err(error) => return Err(io("inspect soak request namespace", error)),
        }
        sync_directory(&root)?;
        Ok(Self {
            root,
            binding: None,
        })
    }

    pub(crate) fn publish_or_reuse(
        &mut self,
        plan: &SoakPlan,
        workload: &WorkloadPlan,
        proposed: &WindowRequest,
    ) -> Result<PublishedRequest> {
        proposed.validate(plan, workload)?;
        self.bind(plan, workload)?;
        let final_path = self
            .root
            .join(request_name(proposed.sequence, proposed.attempt));
        if path_exists(&final_path)? {
            let existing = read_request(&final_path, plan, workload, "persisted soak request")?;
            require_identity(&existing, proposed)?;
            if existing.issued_unix_ms > proposed.issued_unix_ms {
                return Err(invalid(
                    "persisted soak request moves the proposed issue time forward",
                ));
            }
            return Ok(PublishedRequest {
                request: existing,
                path: final_path,
            });
        }

        let binding = self
            .binding
            .as_mut()
            .ok_or_else(|| corrupt("soak request store is not bound"))?;
        let next_records = binding
            .records
            .checked_add(1)
            .ok_or_else(|| limit("soak request record count overflows"))?;
        validate_capacity(plan, next_records)?;

        let pending_path = self
            .root
            .join(pending_name(proposed.sequence, proposed.attempt));
        if path_exists(&pending_path)? {
            return Err(corrupt(
                "soak request namespace gained an unreconciled pending file",
            ));
        }
        let bytes = proposed.encode(plan, workload)?;
        write_new_synced(&pending_path, &bytes)?;
        let readback = read_exact_file(&pending_path, "pending soak request")?;
        if readback.as_slice() != bytes.as_slice() {
            return Err(corrupt("pending soak request readback differs"));
        }
        fs::hard_link(&pending_path, &final_path)
            .map_err(|error| io("publish soak request", error))?;
        sync_directory(&self.root)?;
        fs::remove_file(&pending_path).map_err(|error| io("remove pending soak request", error))?;
        sync_directory(&self.root)?;
        let existing = read_request(&final_path, plan, workload, "published soak request")?;
        if existing != *proposed {
            return Err(corrupt("published soak request differs from its proposal"));
        }
        binding.records = next_records;
        Ok(PublishedRequest {
            request: existing,
            path: final_path,
        })
    }

    fn bind(&mut self, plan: &SoakPlan, workload: &WorkloadPlan) -> Result<()> {
        workload.validate_for_plan(plan)?;
        let plan_digest = plan.digest()?;
        let workload_digest = workload.digest()?;
        if let Some(binding) = self.binding {
            if binding.plan_digest != plan_digest || binding.workload_digest != workload_digest {
                return Err(invalid(
                    "soak request store cannot be rebound to another plan",
                ));
            }
            return Ok(());
        }
        let records = scan_and_reconcile(&self.root, plan, workload)?;
        validate_capacity(plan, records)?;
        self.binding = Some(Binding {
            plan_digest,
            workload_digest,
            records,
        });
        Ok(())
    }
}

fn scan_and_reconcile(root: &Path, plan: &SoakPlan, workload: &WorkloadPlan) -> Result<u64> {
    let inventory = inventory(root)?;
    let mut final_identities = Vec::with_capacity(inventory.finals.len());
    for (identity, path) in &inventory.finals {
        let request = read_request(path, plan, workload, "committed soak request")?;
        if (request.sequence, request.attempt) != *identity {
            return Err(corrupt(
                "committed soak request name disagrees with its payload",
            ));
        }
        final_identities.push(*identity);
    }
    validate_capacity(plan, final_identities.len() as u64)?;

    let Some((pending_identity, pending_path)) = inventory.pending else {
        return Ok(final_identities.len() as u64);
    };
    if final_identities.contains(&pending_identity) {
        fs::remove_file(&pending_path)
            .map_err(|error| io("remove post-publication soak request", error))?;
        sync_directory(root)?;
        return Ok(final_identities.len() as u64);
    }

    let pending_bytes = match read_exact_file(&pending_path, "recoverable pending soak request") {
        Ok(bytes) => bytes,
        Err(error) if error.code == "SOAK_PROCESS_CORRUPT" => {
            discard_pending(
                root,
                &pending_path,
                "remove incomplete pending soak request",
            )?;
            return Ok(final_identities.len() as u64);
        }
        Err(error) => return Err(error),
    };
    let pending = match WindowRequest::decode(plan, workload, &pending_bytes) {
        Ok(pending) => pending,
        Err(_) => {
            discard_pending(root, &pending_path, "remove invalid pending soak request")?;
            return Ok(final_identities.len() as u64);
        }
    };
    if (pending.sequence, pending.attempt) != pending_identity {
        discard_pending(root, &pending_path, "remove misnamed pending soak request")?;
        return Ok(final_identities.len() as u64);
    }
    let next_records = (final_identities.len() as u64)
        .checked_add(1)
        .ok_or_else(|| limit("soak request recovery record count overflows"))?;
    validate_capacity(plan, next_records)?;
    let final_path = root.join(request_name(pending.sequence, pending.attempt));
    fs::hard_link(&pending_path, &final_path)
        .map_err(|error| io("recover pending soak request", error))?;
    sync_directory(root)?;
    fs::remove_file(&pending_path)
        .map_err(|error| io("remove recovered pending soak request", error))?;
    sync_directory(root)?;
    read_request(&final_path, plan, workload, "recovered soak request")?;
    Ok(next_records)
}

#[derive(Debug)]
struct Inventory {
    finals: Vec<((u64, u32), PathBuf)>,
    pending: Option<((u64, u32), PathBuf)>,
}

fn inventory(root: &Path) -> Result<Inventory> {
    let mut finals = Vec::new();
    let mut pending = None;
    for entry in fs::read_dir(root).map_err(|error| io("read soak request namespace", error))? {
        let entry = entry.map_err(|error| io("read soak request entry", error))?;
        let kind = entry
            .file_type()
            .map_err(|error| io("inspect soak request entry", error))?;
        if kind.is_symlink() || !kind.is_file() {
            return Err(corrupt("soak request entry is not a real file"));
        }
        let name = entry
            .file_name()
            .into_string()
            .map_err(|_| corrupt("soak request entry name is not UTF-8"))?;
        if let Some(identity) = parse_request_name(&name) {
            finals.push((identity, entry.path()));
        } else if let Some(identity) = parse_pending_name(&name) {
            if pending.replace((identity, entry.path())).is_some() {
                return Err(corrupt(
                    "soak request namespace contains multiple pending files",
                ));
            }
        } else {
            return Err(corrupt("soak request namespace contains an unknown entry"));
        }
    }
    finals.sort_unstable_by_key(|entry| entry.0);
    Ok(Inventory { finals, pending })
}

fn validate_capacity(plan: &SoakPlan, records: u64) -> Result<()> {
    if records > plan.limits.max_request_records()? {
        return Err(limit("soak request record capacity is exhausted"));
    }
    let bytes = records
        .checked_mul(WINDOW_REQUEST_BYTES as u64)
        .ok_or_else(|| limit("soak request byte count overflows"))?;
    if bytes > plan.limits.max_request_bytes()? {
        return Err(limit("soak request byte capacity is exhausted"));
    }
    Ok(())
}

fn require_identity(existing: &WindowRequest, proposed: &WindowRequest) -> Result<()> {
    if !existing.has_same_execution_identity(proposed) {
        return Err(corrupt(
            "persisted soak request conflicts with the proposed execution identity",
        ));
    }
    Ok(())
}

pub(crate) fn canonical_directory(path: &Path, context: &str) -> Result<PathBuf> {
    if !path.is_absolute() {
        return Err(invalid(format!("{context} path must be absolute")));
    }
    let canonical = fs::canonicalize(path).map_err(|error| io(context, error))?;
    if canonical != path {
        return Err(invalid(format!(
            "{context} path must be canonical and contain no symlink"
        )));
    }
    let metadata = fs::symlink_metadata(path).map_err(|error| io(context, error))?;
    if metadata.file_type().is_symlink() || !metadata.is_dir() {
        return Err(corrupt(format!("{context} is not a real directory")));
    }
    Ok(canonical)
}

pub(crate) fn read_request(
    path: &Path,
    plan: &SoakPlan,
    workload: &WorkloadPlan,
    context: &str,
) -> Result<WindowRequest> {
    let bytes = read_exact_file(path, context)?;
    WindowRequest::decode(plan, workload, &bytes)
        .map_err(|_| corrupt(format!("{context} is not a valid request")))
}

fn read_exact_file(path: &Path, context: &str) -> Result<[u8; WINDOW_REQUEST_BYTES]> {
    let metadata = fs::symlink_metadata(path).map_err(|error| io(context, error))?;
    if metadata.file_type().is_symlink()
        || !metadata.is_file()
        || metadata.len() != WINDOW_REQUEST_BYTES as u64
        || metadata.permissions().mode() & 0o777 != 0o600
    {
        return Err(corrupt(format!("{context} type or length is invalid")));
    }
    let mut file = File::open(path).map_err(|error| io(context, error))?;
    let mut bytes = [0_u8; WINDOW_REQUEST_BYTES];
    file.read_exact(&mut bytes)
        .map_err(|error| io(context, error))?;
    let mut trailing = [0_u8; 1];
    if file
        .read(&mut trailing)
        .map_err(|error| io(context, error))?
        != 0
    {
        return Err(corrupt(format!("{context} grew while being read")));
    }
    Ok(bytes)
}

fn write_new_synced(path: &Path, bytes: &[u8]) -> Result<()> {
    let mut file = OpenOptions::new()
        .write(true)
        .create_new(true)
        .mode(0o600)
        .open(path)
        .map_err(|error| io("create pending soak request", error))?;
    file.write_all(bytes)
        .map_err(|error| io("write pending soak request", error))?;
    file.sync_all()
        .map_err(|error| io("sync pending soak request", error))
}

fn sync_directory(path: &Path) -> Result<()> {
    File::open(path)
        .and_then(|directory| directory.sync_all())
        .map_err(|error| io("sync soak request directory", error))
}

fn discard_pending(root: &Path, path: &Path, context: &str) -> Result<()> {
    fs::remove_file(path).map_err(|error| io(context, error))?;
    sync_directory(root)
}

fn path_exists(path: &Path) -> Result<bool> {
    match fs::symlink_metadata(path) {
        Ok(_) => Ok(true),
        Err(error) if error.kind() == ErrorKind::NotFound => Ok(false),
        Err(error) => Err(io("inspect soak request path", error)),
    }
}

fn request_name(sequence: u64, attempt: u32) -> String {
    format!("{sequence:020}-{attempt:010}.request")
}

fn pending_name(sequence: u64, attempt: u32) -> String {
    format!(".{sequence:020}-{attempt:010}.pending")
}

pub(crate) fn parse_request_name(name: &str) -> Option<(u64, u32)> {
    parse_name(name, "", ".request")
}

fn parse_pending_name(name: &str) -> Option<(u64, u32)> {
    parse_name(name, ".", ".pending")
}

fn parse_name(name: &str, prefix: &str, suffix: &str) -> Option<(u64, u32)> {
    let body = name.strip_prefix(prefix)?.strip_suffix(suffix)?;
    if body.len() != 31 || body.as_bytes().get(20) != Some(&b'-') {
        return None;
    }
    let sequence = &body[..20];
    let attempt = &body[21..];
    if !sequence.bytes().all(|byte| byte.is_ascii_digit())
        || !attempt.bytes().all(|byte| byte.is_ascii_digit())
    {
        return None;
    }
    Some((sequence.parse().ok()?, attempt.parse().ok()?))
}
