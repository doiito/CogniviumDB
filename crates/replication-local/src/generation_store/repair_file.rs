use std::{
    io::{Read, Seek, SeekFrom, Write},
    path::{Component, Path, PathBuf},
};

use cognivium_common::{
    Deadline, Digest, Result, StableError, io_errors::stable_io_error, stream_io::FileIntegrity,
};
use cognivium_resource_governor::{
    DeviceIoGovernor, IoContext,
    stream_io::{GovernedReader, GovernedWriter},
};

use crate::{
    GenerationRepairFileIdentity, error,
    faults::{RepairWorkspaceFaultPoint, RepairWorkspaceHooks},
    generation_manifest::{integrity_sidecar_path, validate_path},
    io,
};

use super::{
    file_identity::{FileIdentity, open_frozen, verify_frozen},
    repair_source::ValidatedGenerationRepairExtent,
};

#[derive(Debug, Clone, PartialEq, Eq)]
pub(super) struct RepairFileProof {
    pub(super) integrity: FileIntegrity,
    pub(super) proof_digest: Digest,
    pub(super) target_identity: FileIdentity,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub(super) struct RepairMemberProof {
    pub(super) integrity: FileIntegrity,
    pub(super) target_identity: FileIdentity,
}

#[derive(Debug, Clone, Copy)]
pub(super) struct RepairFileRuntime<'a> {
    governor: &'a DeviceIoGovernor,
    context: IoContext,
    deadline: Deadline,
    transfer_buffer_bytes: usize,
}

impl<'a> RepairFileRuntime<'a> {
    pub(super) fn new(
        governor: &'a DeviceIoGovernor,
        context: IoContext,
        deadline: Deadline,
        transfer_buffer_bytes: usize,
    ) -> Result<Self> {
        let runtime = Self {
            governor,
            context,
            deadline,
            transfer_buffer_bytes,
        };
        runtime.check()?;
        Ok(runtime)
    }

    pub(super) fn install_reused_flat(
        &self,
        workspace_root: &Path,
        basis_root: &Path,
        relative_path: &str,
        expected: &GenerationRepairFileIdentity,
    ) -> Result<RepairFileProof> {
        let expected = require_flat(expected)?;
        let readback =
            self.install_reused_member(workspace_root, basis_root, relative_path, &expected)?;
        Ok(RepairFileProof {
            integrity: readback.integrity.clone(),
            proof_digest: proof_digest(RepairFileActionKind::Reuse, &readback.integrity),
            target_identity: readback.target_identity,
        })
    }

    pub(super) fn install_reused_member(
        &self,
        workspace_root: &Path,
        basis_root: &Path,
        relative_path: &str,
        expected: &FileIntegrity,
    ) -> Result<RepairMemberProof> {
        self.install_reused_member_from(
            workspace_root,
            basis_root,
            relative_path,
            relative_path,
            expected,
        )
    }

    pub(super) fn install_reused_member_from(
        &self,
        workspace_root: &Path,
        basis_root: &Path,
        source_relative_path: &str,
        target_relative_path: &str,
        expected: &FileIntegrity,
    ) -> Result<RepairMemberProof> {
        self.check()?;
        let target = ensure_parent_directories(
            workspace_root,
            target_relative_path,
            self.governor,
            self.context,
            self.deadline,
        )?;
        validate_member_path(source_relative_path)?;
        let source_path = basis_root.join(source_relative_path);
        let (source, source_identity) =
            open_frozen(&source_path, expected.bytes, self.governor, self.context)?;
        let mut source = GovernedReader::new(source, self.governor.clone(), self.context);
        let target_file = io::create_new_file(&target, self.governor, self.context)?;
        let mut target_writer =
            GovernedWriter::new(target_file, self.governor.clone(), self.context);
        let observed = copy_exact(
            &mut source,
            &mut target_writer,
            expected.bytes,
            self.transfer_buffer_bytes,
            self.deadline,
            InputKind::FrozenBasis,
        )?;
        require_integrity(&observed, expected, "repair basis payload")?;
        let source = source.into_inner();
        verify_frozen(
            &source_path,
            &source,
            source_identity,
            self.governor,
            self.context,
        )?;
        let target_file = target_writer.into_inner();
        io::sync_file(&target_file, self.governor, self.context)?;
        drop(target_file);
        self.finish_member_target(&target, expected)
    }

    pub(super) fn install_replaced_flat(
        &self,
        workspace_root: &Path,
        relative_path: &str,
        expected: &GenerationRepairFileIdentity,
        extent: ValidatedGenerationRepairExtent,
    ) -> Result<RepairFileProof> {
        let expected = require_flat(expected)?;
        let readback =
            self.install_replaced_member(workspace_root, relative_path, &expected, extent)?;
        Ok(RepairFileProof {
            integrity: readback.integrity.clone(),
            proof_digest: proof_digest(RepairFileActionKind::Replace, &readback.integrity),
            target_identity: readback.target_identity,
        })
    }

    pub(super) fn install_replaced_member(
        &self,
        workspace_root: &Path,
        relative_path: &str,
        expected: &FileIntegrity,
        extent: ValidatedGenerationRepairExtent,
    ) -> Result<RepairMemberProof> {
        self.check()?;
        if extent.declared_digest() != &expected.digest {
            return Err(protocol(
                "repair replacement declaration differs from the target file digest",
            ));
        }
        let target = ensure_parent_directories(
            workspace_root,
            relative_path,
            self.governor,
            self.context,
            self.deadline,
        )?;
        let mut source = extent.into_reader();
        let target_file = io::create_new_file(&target, self.governor, self.context)?;
        let mut target_writer =
            GovernedWriter::new(target_file, self.governor.clone(), self.context);
        let observed = copy_exact(
            source.as_mut(),
            &mut target_writer,
            expected.bytes,
            self.transfer_buffer_bytes,
            self.deadline,
            InputKind::RemoteExtent,
        )?;
        require_integrity(&observed, expected, "repair replacement payload")?;
        let target_file = target_writer.into_inner();
        io::sync_file(&target_file, self.governor, self.context)?;
        drop(target_file);
        self.finish_member_target(&target, expected)
    }

    pub(super) fn verify_completed_reused_flat(
        &self,
        workspace_root: &Path,
        relative_path: &str,
        expected: &GenerationRepairFileIdentity,
    ) -> Result<RepairFileProof> {
        self.verify_completed_flat(
            workspace_root,
            relative_path,
            expected,
            RepairFileActionKind::Reuse,
        )
    }

    pub(super) fn overwrite_replaced_range(
        &self,
        target: &Path,
        offset: u64,
        bytes: u64,
        extent: ValidatedGenerationRepairExtent,
        hooks: &RepairWorkspaceHooks,
    ) -> Result<FileIntegrity> {
        self.check()?;
        let mut file = io::open_read_write_regular(target, self.governor, self.context)?;
        let length = io::regular_file_length(target, self.governor, self.context)?;
        let end = offset
            .checked_add(bytes)
            .ok_or_else(|| limit("repair range end overflows"))?;
        if bytes == 0 || end > length {
            return Err(invalid("repair range exceeds its target file"));
        }
        let mut writer = GovernedWriter::new(file, self.governor.clone(), self.context);
        writer
            .seek(SeekFrom::Start(offset))
            .map_err(|value| stable_io_error("REPLICATION_IO", value))?;
        let declared = extent.declared_digest().clone();
        let mut source = extent.into_reader();
        let observed = copy_exact(
            source.as_mut(),
            &mut writer,
            bytes,
            self.transfer_buffer_bytes,
            self.deadline,
            InputKind::RemoteExtent,
        )?;
        if observed.digest != declared {
            return Err(protocol(
                "repair range body digest differs from its declaration",
            ));
        }
        hooks.hit(RepairWorkspaceFaultPoint::MerkleRangeBodyWritten)?;
        file = writer.into_inner();
        io::sync_file(&file, self.governor, self.context)?;
        hooks.hit(RepairWorkspaceFaultPoint::MerkleRangePayloadSynced)?;
        self.check()?;
        Ok(observed)
    }

    pub(super) fn verify_completed_replaced_flat(
        &self,
        workspace_root: &Path,
        relative_path: &str,
        expected: &GenerationRepairFileIdentity,
    ) -> Result<RepairFileProof> {
        self.verify_completed_flat(
            workspace_root,
            relative_path,
            expected,
            RepairFileActionKind::Replace,
        )
    }

    fn verify_completed_flat(
        &self,
        workspace_root: &Path,
        relative_path: &str,
        expected: &GenerationRepairFileIdentity,
        action: RepairFileActionKind,
    ) -> Result<RepairFileProof> {
        self.check()?;
        let expected = require_flat(expected)?;
        let target = workspace_root.join(relative_path);
        let readback = readback_flat(
            &target,
            expected.bytes,
            self.transfer_buffer_bytes,
            self.governor,
            self.context,
            self.deadline,
        )?;
        require_integrity(
            &readback.integrity,
            &expected,
            "repair completed file readback",
        )?;
        Ok(RepairFileProof {
            integrity: readback.integrity.clone(),
            proof_digest: proof_digest(action, &readback.integrity),
            target_identity: readback.target_identity,
        })
    }

    fn finish_member_target(
        &self,
        target: &Path,
        expected: &FileIntegrity,
    ) -> Result<RepairMemberProof> {
        self.check()?;
        let readback = readback_flat(
            target,
            expected.bytes,
            self.transfer_buffer_bytes,
            self.governor,
            self.context,
            self.deadline,
        )?;
        require_integrity(&readback.integrity, expected, "repair target readback")?;
        let parent = target
            .parent()
            .ok_or_else(|| invalid("repair target has no parent directory"))?;
        io::sync_directory(parent, self.governor, self.context)?;
        self.check()?;
        Ok(readback)
    }

    fn check(&self) -> Result<()> {
        self.deadline.check()?;
        if self.transfer_buffer_bytes == 0 {
            return Err(limit("repair transfer buffer must be nonzero"));
        }
        let maximum = usize::try_from(self.governor.config().max_request_bytes)
            .map_err(|_| limit("repair device request limit exceeds usize"))?;
        if self.transfer_buffer_bytes > maximum {
            return Err(limit(
                "repair transfer buffer exceeds the device request limit",
            ));
        }
        Ok(())
    }
}

#[derive(Debug, Clone, Copy)]
enum InputKind {
    FrozenBasis,
    RemoteExtent,
    TargetReadback,
}

#[derive(Debug, Clone, Copy)]
enum RepairFileActionKind {
    Reuse,
    Replace,
}

fn ensure_parent_directories(
    workspace_root: &Path,
    relative_path: &str,
    governor: &DeviceIoGovernor,
    context: IoContext,
    deadline: Deadline,
) -> Result<PathBuf> {
    validate_member_path(relative_path)?;
    io::require_real_directory(workspace_root, governor, context)?;
    let relative = Path::new(relative_path);
    let parent = relative
        .parent()
        .ok_or_else(|| invalid("repair target relative path has no parent"))?;
    let mut cursor = workspace_root.to_path_buf();
    for component in parent.components() {
        deadline.check()?;
        let Component::Normal(name) = component else {
            return Err(invalid("repair target directory is not canonical"));
        };
        let child = cursor.join(name);
        if io::path_exists(&child, governor, context)? {
            io::require_real_directory(&child, governor, context)?;
        } else {
            io::create_directory(&child, governor, context)?;
            io::sync_directory(&cursor, governor, context)?;
        }
        cursor = child;
    }
    deadline.check()?;
    Ok(workspace_root.join(relative))
}

fn copy_exact(
    reader: &mut dyn Read,
    writer: &mut dyn Write,
    bytes: u64,
    buffer_bytes: usize,
    deadline: Deadline,
    kind: InputKind,
) -> Result<FileIntegrity> {
    if buffer_bytes == 0 {
        return Err(limit("repair transfer buffer must be nonzero"));
    }
    let mut buffer = Vec::new();
    buffer
        .try_reserve_exact(buffer_bytes)
        .map_err(|_| limit("repair transfer buffer allocation failed"))?;
    buffer.resize(buffer_bytes, 0);
    let buffer_bytes =
        u64::try_from(buffer_bytes).map_err(|_| limit("repair transfer buffer exceeds u64"))?;
    let mut remaining = bytes;
    let mut hasher = blake3::Hasher::new();
    while remaining != 0 {
        deadline.check()?;
        let count = usize::try_from(remaining.min(buffer_bytes))
            .map_err(|_| limit("repair transfer chunk exceeds usize"))?;
        read_exact(reader, &mut buffer[..count], deadline, kind)?;
        write_all(writer, &buffer[..count], deadline)?;
        hasher.update(&buffer[..count]);
        remaining -= count as u64;
    }
    require_eof(reader, deadline, kind)?;
    deadline.check()?;
    Ok(FileIntegrity {
        bytes,
        digest: Digest::from_blake3_bytes(*hasher.finalize().as_bytes()),
    })
}

fn readback_flat(
    path: &Path,
    bytes: u64,
    buffer_bytes: usize,
    governor: &DeviceIoGovernor,
    context: IoContext,
    deadline: Deadline,
) -> Result<RepairMemberProof> {
    let (file, identity) = open_frozen(path, bytes, governor, context)?;
    let mut reader = GovernedReader::new(file, governor.clone(), context);
    let mut sink = std::io::sink();
    let integrity = copy_exact(
        &mut reader,
        &mut sink,
        bytes,
        buffer_bytes,
        deadline,
        InputKind::TargetReadback,
    )?;
    let file = reader.into_inner();
    verify_frozen(path, &file, identity, governor, context)?;
    Ok(RepairMemberProof {
        integrity,
        target_identity: identity,
    })
}

fn read_exact(
    reader: &mut dyn Read,
    mut output: &mut [u8],
    deadline: Deadline,
    kind: InputKind,
) -> Result<()> {
    while !output.is_empty() {
        deadline.check()?;
        match reader.read(output) {
            Ok(0) => return Err(short_input(kind)),
            Ok(read) if read <= output.len() => output = &mut output[read..],
            Ok(_) => return Err(corrupt("repair reader exceeded its supplied buffer")),
            Err(value) if value.kind() == std::io::ErrorKind::Interrupted => {}
            Err(value) => return Err(map_read_error(value, kind)),
        }
    }
    Ok(())
}

fn require_eof(reader: &mut dyn Read, deadline: Deadline, kind: InputKind) -> Result<()> {
    let mut extra = [0_u8; 1];
    loop {
        deadline.check()?;
        match reader.read(&mut extra) {
            Ok(0) => return Ok(()),
            Ok(_) => return Err(long_input(kind)),
            Err(value) if value.kind() == std::io::ErrorKind::Interrupted => {}
            Err(value) => return Err(map_read_error(value, kind)),
        }
    }
}

fn write_all(writer: &mut dyn Write, mut input: &[u8], deadline: Deadline) -> Result<()> {
    while !input.is_empty() {
        deadline.check()?;
        match writer.write(input) {
            Ok(0) => {
                return Err(stable_io_error(
                    "REPLICATION_IO",
                    std::io::Error::new(
                        std::io::ErrorKind::WriteZero,
                        "repair target writer made no progress",
                    ),
                ));
            }
            Ok(written) if written <= input.len() => input = &input[written..],
            Ok(_) => return Err(corrupt("repair writer exceeded its supplied buffer")),
            Err(value) if value.kind() == std::io::ErrorKind::Interrupted => {}
            Err(value) => return Err(stable_io_error("REPLICATION_IO", value)),
        }
    }
    Ok(())
}

fn require_flat(identity: &GenerationRepairFileIdentity) -> Result<FileIntegrity> {
    identity.validate().map_err(map_invalid)?;
    if identity.merkle.is_some() {
        return Err(invalid("repair flat file kernel received a Merkle member"));
    }
    Ok(FileIntegrity {
        bytes: identity.bytes,
        digest: identity.file_digest.clone(),
    })
}

fn require_integrity(
    observed: &FileIntegrity,
    expected: &FileIntegrity,
    label: &str,
) -> Result<()> {
    if observed != expected {
        return Err(corrupt(format!("{label} differs from its bound identity")));
    }
    Ok(())
}

fn map_read_error(value: std::io::Error, kind: InputKind) -> StableError {
    if let Some(stable) = value
        .get_ref()
        .and_then(|source| source.downcast_ref::<StableError>())
    {
        return stable.clone();
    }
    match kind {
        InputKind::RemoteExtent => stable_io_error("REPLICA_REPAIR_SOURCE_IO", value),
        InputKind::FrozenBasis | InputKind::TargetReadback => {
            stable_io_error("REPLICATION_IO", value)
        }
    }
}

fn short_input(kind: InputKind) -> StableError {
    match kind {
        InputKind::RemoteExtent => protocol("repair extent body is shorter than declared"),
        InputKind::FrozenBasis => corrupt("repair basis file became shorter while scanning"),
        InputKind::TargetReadback => corrupt("repair target became shorter during readback"),
    }
}

fn long_input(kind: InputKind) -> StableError {
    match kind {
        InputKind::RemoteExtent => protocol("repair extent body exceeds its declaration"),
        InputKind::FrozenBasis => corrupt("repair basis file grew while scanning"),
        InputKind::TargetReadback => corrupt("repair target grew during readback"),
    }
}

fn proof_digest(action: RepairFileActionKind, integrity: &FileIntegrity) -> Digest {
    let mut hasher = blake3::Hasher::new();
    hasher.update(b"cognivium-generation-repair-flat-proof-v1\0");
    hasher.update(&[match action {
        RepairFileActionKind::Reuse => 1,
        RepairFileActionKind::Replace => 2,
    }]);
    hasher.update(&integrity.bytes.to_be_bytes());
    update_digest(&mut hasher, &integrity.digest);
    Digest::from_blake3_bytes(*hasher.finalize().as_bytes())
}

fn update_digest(hasher: &mut blake3::Hasher, digest: &Digest) {
    update_bytes(hasher, digest.algorithm.as_bytes());
    update_bytes(hasher, digest.value.as_bytes());
}

fn update_bytes(hasher: &mut blake3::Hasher, bytes: &[u8]) {
    hasher.update(&(bytes.len() as u64).to_be_bytes());
    hasher.update(bytes);
}

fn map_invalid(value: StableError) -> StableError {
    invalid(format!("repair file identity is invalid: {value}"))
}

fn validate_member_path(path: &str) -> Result<()> {
    if validate_path(path).is_ok() {
        return Ok(());
    }
    let Some(ordinal) = path
        .strip_prefix("integrity/f-")
        .and_then(|value| value.strip_suffix(".mtree"))
        .filter(|value| value.len() == 20 && value.bytes().all(|byte| byte.is_ascii_digit()))
        .and_then(|value| value.parse::<u64>().ok())
    else {
        return Err(invalid("repair member relative path is not canonical"));
    };
    if integrity_sidecar_path(ordinal) != path {
        return Err(invalid("repair sidecar path is not canonical"));
    }
    Ok(())
}

fn invalid(message: impl Into<String>) -> StableError {
    error("REPLICA_REPAIR_FILE_INVALID", message)
}

fn corrupt(message: impl Into<String>) -> StableError {
    error("REPLICA_REPAIR_FILE_CORRUPT", message)
}

fn protocol(message: impl Into<String>) -> StableError {
    error("REPLICA_REPAIR_SOURCE_PROTOCOL", message)
}

fn limit(message: impl Into<String>) -> StableError {
    error("REPLICA_REPAIR_FILE_LIMIT", message)
}

#[cfg(test)]
mod tests {
    use std::{
        fs,
        io::{self, Cursor},
        time::Duration,
    };

    use cognivium_resource_governor::IoGovernorConfig;

    use super::*;

    #[derive(Debug)]
    struct ShortInterruptedReader {
        bytes: Cursor<Vec<u8>>,
        maximum: usize,
        interrupt_next: bool,
    }

    impl Read for ShortInterruptedReader {
        fn read(&mut self, output: &mut [u8]) -> io::Result<usize> {
            if self.interrupt_next {
                self.interrupt_next = false;
                return Err(io::ErrorKind::Interrupted.into());
            }
            self.interrupt_next = true;
            let count = output.len().min(self.maximum);
            self.bytes.read(&mut output[..count])
        }
    }

    fn governor() -> DeviceIoGovernor {
        DeviceIoGovernor::new(IoGovernorConfig {
            max_request_bytes: 64 * 1024,
            ..IoGovernorConfig::default()
        })
        .unwrap()
    }

    fn runtime(governor: &DeviceIoGovernor) -> RepairFileRuntime<'_> {
        RepairFileRuntime::new(
            governor,
            IoContext::maintenance(),
            Deadline::after(Duration::from_secs(10)),
            64 * 1024,
        )
        .unwrap()
    }

    fn persistent_test_directory() -> tempfile::TempDir {
        let root = Path::new(env!("CARGO_MANIFEST_DIR")).join("target-test-data");
        tempfile::tempdir_in(&root)
            .or_else(|_| {
                fs::create_dir_all(&root)?;
                tempfile::tempdir_in(&root)
            })
            .unwrap()
    }

    fn flat_identity(bytes: &[u8]) -> GenerationRepairFileIdentity {
        GenerationRepairFileIdentity {
            bytes: bytes.len() as u64,
            file_digest: Digest::blake3(bytes),
            merkle: None,
        }
    }

    fn validated_extent(
        identity: &GenerationRepairFileIdentity,
        reader: impl Read + Send + 'static,
    ) -> ValidatedGenerationRepairExtent {
        ValidatedGenerationRepairExtent::for_test(identity.file_digest.clone(), Box::new(reader))
    }

    #[test]
    fn frozen_basis_copy_and_remote_replace_are_synced_and_read_back() {
        let temporary = persistent_test_directory();
        let basis = temporary.path().join("basis");
        let reuse = temporary.path().join("reuse");
        let replace = temporary.path().join("replace");
        fs::create_dir(&basis).unwrap();
        fs::create_dir(&reuse).unwrap();
        fs::create_dir(&replace).unwrap();
        let bytes: Vec<u8> = (0..160_017).map(|value| (value % 251) as u8).collect();
        fs::create_dir(basis.join("database")).unwrap();
        fs::write(basis.join("database/data.bin"), &bytes).unwrap();
        let expected = flat_identity(&bytes);
        let governor = governor();

        let reused = runtime(&governor)
            .install_reused_flat(&reuse, &basis, "database/data.bin", &expected)
            .unwrap();
        assert_eq!(reused.integrity.digest, expected.file_digest);
        assert_eq!(fs::read(reuse.join("database/data.bin")).unwrap(), bytes);

        let reader = ShortInterruptedReader {
            bytes: Cursor::new(bytes.clone()),
            maximum: 997,
            interrupt_next: true,
        };
        let replaced = runtime(&governor)
            .install_replaced_flat(
                &replace,
                "database/data.bin",
                &expected,
                validated_extent(&expected, reader),
            )
            .unwrap();
        assert_eq!(replaced.integrity.digest, expected.file_digest);
        assert_ne!(reused.proof_digest, replaced.proof_digest);
        assert_eq!(fs::read(replace.join("database/data.bin")).unwrap(), bytes);
    }

    #[test]
    fn short_long_and_wrong_digest_remote_bodies_never_return_a_proof() {
        let bytes = b"bound replacement body".to_vec();
        let expected = flat_identity(&bytes);
        let governor = governor();
        for (name, body, code) in [
            (
                "database/short",
                bytes[..bytes.len() - 1].to_vec(),
                "REPLICA_REPAIR_SOURCE_PROTOCOL",
            ),
            (
                "database/long",
                [bytes.as_slice(), b"tail"].concat(),
                "REPLICA_REPAIR_SOURCE_PROTOCOL",
            ),
            (
                "database/digest",
                b"wrong replacement body".to_vec(),
                "REPLICA_REPAIR_FILE_CORRUPT",
            ),
        ] {
            let temporary = persistent_test_directory();
            let error = runtime(&governor)
                .install_replaced_flat(
                    temporary.path(),
                    name,
                    &expected,
                    validated_extent(&expected, Cursor::new(body)),
                )
                .unwrap_err();
            assert_eq!(error.code, code, "case={name}");
            assert!(temporary.path().join(name).is_file(), "case={name}");
        }
    }

    #[test]
    fn invalid_runtime_and_expired_deadline_reject_before_namespace_changes() {
        let temporary = persistent_test_directory();
        let governor = governor();
        let expected = flat_identity(b"payload");
        assert_eq!(
            RepairFileRuntime::new(
                &governor,
                IoContext::maintenance(),
                Deadline::after(Duration::from_secs(1)),
                0,
            )
            .unwrap_err()
            .code,
            "REPLICA_REPAIR_FILE_LIMIT"
        );
        let expired = RepairFileRuntime {
            governor: &governor,
            context: IoContext::maintenance(),
            deadline: Deadline::after(Duration::ZERO),
            transfer_buffer_bytes: 4096,
        };
        assert_eq!(
            expired
                .install_replaced_flat(
                    temporary.path(),
                    "database/data.bin",
                    &expected,
                    validated_extent(&expected, Cursor::new(b"payload".to_vec())),
                )
                .unwrap_err()
                .code,
            "DEADLINE_EXCEEDED"
        );
        assert!(fs::read_dir(temporary.path()).unwrap().next().is_none());
    }
}
