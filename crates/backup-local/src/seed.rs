use crate::{
    BackupIo, BackupLimits, BackupManifest, BackupPlan, BackupSource, corrupt, paths,
    publish_with_io, verify_with_manifest_and_governor,
};
#[cfg(any(test, feature = "fault-injection"))]
use crate::{FaultController, publish_with_faults_and_io};
use cognivium_common::{Digest, Result};
use cognivium_resource_governor::IoContext;
use std::{fs, path::Path};

/// Copies one fully verified physical snapshot to a new, durably published
/// generation. The caller must never serve `output` before this returns.
pub fn seed_verified_snapshot(
    source: &Path,
    output: &Path,
    limits: &BackupLimits,
) -> Result<BackupManifest> {
    let governor = crate::default_governor()?;
    let io = BackupIo::shared(governor, IoContext::bulk());
    seed_verified_snapshot_with_io(source, output, limits, &io)
}

pub fn seed_verified_snapshot_with_io(
    source: &Path,
    output: &Path,
    limits: &BackupLimits,
    io: &BackupIo,
) -> Result<BackupManifest> {
    seed_verified_snapshot_inner(source, output, limits, io, None)
}

#[cfg(any(test, feature = "fault-injection"))]
pub fn seed_verified_snapshot_with_faults(
    source: &Path,
    output: &Path,
    limits: &BackupLimits,
    controller: FaultController,
) -> Result<BackupManifest> {
    let governor = crate::default_governor()?;
    let io = BackupIo::shared(governor, IoContext::bulk());
    seed_verified_snapshot_inner(source, output, limits, &io, Some(controller))
}

fn seed_verified_snapshot_inner(
    source: &Path,
    output: &Path,
    limits: &BackupLimits,
    io: &BackupIo,
    #[cfg(any(test, feature = "fault-injection"))] controller: Option<FaultController>,
    #[cfg(not(any(test, feature = "fault-injection")))] _controller: Option<()>,
) -> Result<BackupManifest> {
    validate_disjoint_roots(source, output)?;
    let (source_manifest, _) =
        verify_with_manifest_and_governor(source, limits, io.source(), io.context())?;
    let mut plan = BackupPlan::new(limits.clone())?;
    for (relative, file) in &source_manifest.files {
        plan.add(
            relative.clone(),
            BackupSource {
                source: source.join(relative),
                bytes: file.bytes,
                expected_digest: Some(Digest {
                    algorithm: "blake3".into(),
                    value: file.blake3.clone(),
                }),
            },
        )?;
    }
    #[cfg(any(test, feature = "fault-injection"))]
    let published = match controller {
        Some(controller) => publish_with_faults_and_io(
            plan,
            output,
            source_manifest.commit_seq,
            source_manifest.created_at,
            io,
            |_| Ok(()),
            controller,
        )?,
        None => publish_with_io(
            plan,
            output,
            source_manifest.commit_seq,
            source_manifest.created_at,
            io,
            |_| Ok(()),
        )?,
    };
    #[cfg(not(any(test, feature = "fault-injection")))]
    let published = publish_with_io(
        plan,
        output,
        source_manifest.commit_seq,
        source_manifest.created_at,
        io,
        |_| Ok(()),
    )?;
    let (verified, _) =
        verify_with_manifest_and_governor(output, limits, io.destination(), io.context())?;
    if verified != published || verified != source_manifest {
        return Err(corrupt("replica seed manifest changed after publication"));
    }
    Ok(published)
}

fn validate_disjoint_roots(source: &Path, output: &Path) -> Result<()> {
    paths::directory_chain(source)?;
    paths::directory(source)?;
    let output_parent = paths::parent(output)?;
    paths::directory_chain(output_parent)?;
    let source = fs::canonicalize(source).map_err(crate::io_error)?;
    let output_parent = fs::canonicalize(output_parent).map_err(crate::io_error)?;
    let name = output
        .file_name()
        .ok_or_else(|| corrupt("replica seed output has no file name"))?;
    let output = output_parent.join(name);
    if output.starts_with(&source) || source.starts_with(&output) {
        return Err(corrupt("replica seed source and output overlap"));
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::{MANIFEST, publish, verify};

    fn source(root: &Path) -> (std::path::PathBuf, BackupManifest) {
        let input = root.join("input");
        fs::create_dir(&input).unwrap();
        fs::write(input.join("format"), b"format").unwrap();
        fs::write(input.join("wal"), b"wal-payload").unwrap();
        let mut plan = BackupPlan::new(BackupLimits::default()).unwrap();
        for (name, bytes) in [
            ("FORMAT", b"format".as_slice()),
            ("wal/CURRENT", b"wal-payload"),
        ] {
            let input_name = if name == "FORMAT" { "format" } else { "wal" };
            plan.add(
                name.into(),
                BackupSource {
                    source: input.join(input_name),
                    bytes: bytes.len() as u64,
                    expected_digest: Some(Digest::blake3(bytes)),
                },
            )
            .unwrap();
        }
        let backup = root.join("source");
        let manifest = publish(plan, &backup, 41, 1234, |_| Ok(())).unwrap();
        (backup, manifest)
    }

    #[test]
    fn verified_seed_is_byte_identical_exclusive_and_reverifiable() {
        let root = tempfile::tempdir().unwrap();
        let (source, source_manifest) = source(root.path());
        let output = root.path().join("replica");
        let seeded = seed_verified_snapshot(&source, &output, &BackupLimits::default()).unwrap();
        assert_eq!(seeded, source_manifest);
        assert_eq!(
            fs::read(source.join(MANIFEST)).unwrap(),
            fs::read(output.join(MANIFEST)).unwrap()
        );
        for name in source_manifest.files.keys() {
            assert_eq!(
                fs::read(source.join(name)).unwrap(),
                fs::read(output.join(name)).unwrap()
            );
        }
        let report = verify(&output, &BackupLimits::default()).unwrap();
        assert_eq!((report.commit_seq, report.files), (41, 2));
        assert_eq!(
            seed_verified_snapshot(&source, &output, &BackupLimits::default())
                .unwrap_err()
                .code,
            "BACKUP_EXISTS"
        );
    }

    #[test]
    fn seed_rejects_overlap_and_corrupt_source_without_a_completed_target() {
        let root = tempfile::tempdir().unwrap();
        let (source, _) = source(root.path());
        let nested = source.join("nested-output");
        assert_eq!(
            seed_verified_snapshot(&source, &nested, &BackupLimits::default())
                .unwrap_err()
                .code,
            "BACKUP_CORRUPT"
        );
        assert!(!nested.exists());

        fs::write(source.join("FORMAT"), b"damage").unwrap();
        let output = root.path().join("corrupt-output");
        assert!(seed_verified_snapshot(&source, &output, &BackupLimits::default()).is_err());
        assert!(!output.exists());
    }

    #[test]
    fn manifest_reader_preserves_the_verified_manifest_contract() {
        let root = tempfile::tempdir().unwrap();
        let (source, expected) = source(root.path());
        let governor = crate::default_governor().unwrap();
        let (actual, report) = verify_with_manifest_and_governor(
            &source,
            &BackupLimits::default(),
            &governor,
            IoContext::maintenance(),
        )
        .unwrap();
        assert_eq!(actual, expected);
        assert_eq!(
            report.bytes,
            expected.files.values().map(|file| file.bytes).sum::<u64>()
        );
    }
}
