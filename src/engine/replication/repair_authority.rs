use cognivium_common::Deadline;
use cognivium_index_api::IndexIntegrityDepth;
use cognivium_replication_local::ReplicaGenerationManifest;

use super::*;

const AUTHORITY_DOMAIN: &[u8] = b"cognivium.repair.database-authority.v1\0";
const DATABASE_FORMAT: &str = "cogniviumdb/format-1/wal-1";
const FORMAT_PATH: &str = "database/FORMAT";
const CURRENT_PATH: &str = "database/CURRENT";
const WAL_MANIFEST_PATH: &str = "database/wal/MANIFEST.json";
const CURRENT_CONTENT: &[u8] = b"wal/MANIFEST.json\n";

/// Database identity after the read-only Engine and provider inventory checks.
/// The caller still needs the outer workspace's content/Merkle proof and a
/// complete resource/zero-write receipt before repair publication.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct RepairAuthorityProof {
    pub database_format: String,
    pub database_member_count: u64,
    pub database_member_bytes: u64,
    pub wal_manifest_digest: Digest,
    pub authority_digest: Digest,
}

fn update_bytes(hasher: &mut blake3::Hasher, bytes: &[u8]) -> Result<()> {
    let length = u64::try_from(bytes.len())
        .map_err(|_| Error::InvalidInput("repair authority field length exceeds u64".into()))?;
    hasher.update(&length.to_be_bytes());
    hasher.update(bytes);
    Ok(())
}

fn update_digest(hasher: &mut blake3::Hasher, digest: &Digest) -> Result<()> {
    update_bytes(hasher, digest.algorithm.as_bytes())?;
    update_bytes(hasher, digest.value.as_bytes())
}

fn update_usize(hasher: &mut blake3::Hasher, value: usize) -> Result<()> {
    let value = u64::try_from(value)
        .map_err(|_| Error::InvalidInput("repair authority count exceeds u64".into()))?;
    hasher.update(&value.to_be_bytes());
    Ok(())
}

fn check_fixed_file(
    manifest: &ReplicaGenerationManifest,
    path: &str,
    expected: &[u8],
) -> Result<()> {
    let member = manifest
        .files
        .iter()
        .find(|member| member.relative_path == path)
        .ok_or_else(|| corrupt_message(format!("repair authority {path} is missing")))?;
    if member.bytes != expected.len() as u64 || member.digest != Digest::blake3(expected) {
        return Err(corrupt_message(format!(
            "repair authority {path} differs from the opened database format",
        )));
    }
    Ok(())
}

pub(super) fn prove_repair_authority(
    manifest: &ReplicaGenerationManifest,
    verification: &VerificationReport,
    query_oracle: &RepairQueryOracleProof,
    deadline: Deadline,
) -> Result<RepairAuthorityProof> {
    deadline.check().map_err(replication_error)?;
    manifest.validate().map_err(replication_error)?;
    if !verification.valid
        || verification.commit_seq != manifest.receiver.installed_head
        || query_oracle.version != 1
        || query_oracle.head != verification.commit_seq
    {
        return Err(corrupt_message(
            "repair authority Engine and query heads or proof versions differ",
        ));
    }
    check_fixed_file(manifest, FORMAT_PATH, FORMAT_CONTENT.as_bytes())?;
    check_fixed_file(manifest, CURRENT_PATH, CURRENT_CONTENT)?;
    let wal_manifest = manifest
        .files
        .iter()
        .find(|member| member.relative_path == WAL_MANIFEST_PATH)
        .ok_or_else(|| corrupt_message("repair authority WAL Manifest is missing"))?;
    let wal_manifest_digest = wal_manifest.digest.clone();

    let mut hasher = blake3::Hasher::new();
    hasher.update(AUTHORITY_DOMAIN);
    hasher.update(&verification.commit_seq.to_be_bytes());
    update_bytes(&mut hasher, DATABASE_FORMAT.as_bytes())?;
    let database_files = manifest
        .files
        .iter()
        .filter(|member| member.relative_path.starts_with("database/"));
    let database_member_count = u64::try_from(database_files.clone().count())
        .map_err(|_| Error::InvalidInput("repair authority member count exceeds u64".into()))?;
    hasher.update(&database_member_count.to_be_bytes());
    let mut database_member_bytes = 0_u64;
    for (index, member) in database_files.enumerate() {
        if index % 256 == 0 {
            deadline.check().map_err(replication_error)?;
        }
        database_member_bytes = database_member_bytes
            .checked_add(member.bytes)
            .ok_or_else(|| corrupt_message("repair authority member bytes overflow"))?;
        update_bytes(&mut hasher, member.relative_path.as_bytes())?;
        hasher.update(&member.bytes.to_be_bytes());
        update_digest(&mut hasher, &member.digest)?;
    }
    hasher.update(&database_member_bytes.to_be_bytes());
    update_digest(&mut hasher, &wal_manifest_digest)?;
    update_usize(&mut hasher, verification.transaction_count)?;
    update_usize(&mut hasher, verification.claims)?;
    update_usize(&mut hasher, verification.evidence)?;
    update_usize(&mut hasher, verification.index_scrubs.len())?;
    if verification.index_scrubs.is_empty() {
        return Err(corrupt_message("repair authority has no verified indexes"));
    }
    let mut previous = None;
    let mut totals = [0_u64; 4];
    for scrub in &verification.index_scrubs {
        deadline.check().map_err(replication_error)?;
        let key = (scrub.index_id.as_str(), scrub.generation.0);
        if previous.is_some_and(|previous| previous >= key) {
            return Err(corrupt_message(
                "repair authority index scrub identities are duplicate or unsorted",
            ));
        }
        previous = Some(key);
        update_bytes(&mut hasher, scrub.index_id.as_str().as_bytes())?;
        hasher.update(&scrub.generation.0.to_be_bytes());
        update_bytes(&mut hasher, scrub.provider.as_str().as_bytes())?;
        hasher.update(&[match scrub.integrity.depth {
            IndexIntegrityDepth::Structural => 1,
            IndexIntegrityDepth::FullArtifact => 2,
        }]);
        let values = [
            u64::from(scrub.integrity.checked_files),
            scrub.integrity.checked_entries,
            scrub.integrity.checked_pages,
            scrub.integrity.checked_bytes,
        ];
        for (total, value) in totals.iter_mut().zip(values) {
            *total = total
                .checked_add(value)
                .ok_or_else(|| corrupt_message("repair authority index totals overflow"))?;
            hasher.update(&value.to_be_bytes());
        }
    }
    if totals
        != [
            verification.index_checked_files,
            verification.index_checked_entries,
            verification.index_checked_pages,
            verification.index_checked_bytes,
        ]
    {
        return Err(corrupt_message(
            "repair authority index scrub totals differ from verification",
        ));
    }
    hasher.update(&query_oracle.version.to_be_bytes());
    if verification.security_labels_checked != 0 {
        hasher.update(b"cognivium.repair.security-labels.v1\0");
        hasher.update(&verification.security_labels_checked.to_be_bytes());
    }
    update_digest(&mut hasher, &query_oracle.digest)?;
    deadline.check().map_err(replication_error)?;
    Ok(RepairAuthorityProof {
        database_format: DATABASE_FORMAT.into(),
        database_member_count,
        database_member_bytes,
        wal_manifest_digest,
        authority_digest: Digest::from_blake3_bytes(*hasher.finalize().as_bytes()),
    })
}

#[cfg(test)]
mod tests {
    use std::time::Duration;

    use cognivium_common::stream_io::FileIntegrity;
    use cognivium_index_api::{IndexScrubReport, IndexWatermark};
    use cognivium_replication_api::{LineageId, ReplicationSeed, SourceId};
    use cognivium_replication_local::{GenerationFile, RECEIVER_CONTROL_PATH};

    use super::*;

    fn fixture() -> (
        ReplicaGenerationManifest,
        VerificationReport,
        RepairQueryOracleProof,
    ) {
        let receiver =
            cognivium_replication_api::ReplicationReceiverState::from_seed(ReplicationSeed {
                lineage_id: LineageId::parse("authority-lineage").unwrap(),
                source_id: SourceId::parse("authority-source").unwrap(),
                term: 1,
                base_commit_seq: 7,
                backup_manifest_digest: Digest::blake3(b"backup"),
            })
            .unwrap();
        let files = [
            (RECEIVER_CONTROL_PATH, b"receiver".as_slice()),
            (FORMAT_PATH, FORMAT_CONTENT.as_bytes()),
            (CURRENT_PATH, CURRENT_CONTENT),
            (WAL_MANIFEST_PATH, b"wal-manifest"),
            ("database/storage/member", b"storage-page"),
        ]
        .into_iter()
        .map(|(path, bytes)| {
            GenerationFile::new(
                path,
                FileIntegrity {
                    bytes: bytes.len() as u64,
                    digest: Digest::blake3(bytes),
                },
            )
            .unwrap()
        })
        .collect();
        let manifest = ReplicaGenerationManifest::new(None, receiver, files).unwrap();
        let verification = VerificationReport {
            valid: true,
            transaction_count: 7,
            commit_seq: 7,
            claims: 2,
            evidence: 3,
            security_labels_checked: 0,
            index_scrubs: vec![IndexScrubVerification {
                index_id: IndexId::parse("resource-current").unwrap(),
                generation: Generation(1),
                provider: ProviderId::parse("scalar").unwrap(),
                integrity: IndexScrubReport {
                    depth: IndexIntegrityDepth::FullArtifact,
                    checked_files: 2,
                    checked_entries: 4,
                    checked_pages: 1,
                    checked_bytes: 128,
                },
            }],
            index_checked_files: 2,
            index_checked_entries: 4,
            index_checked_pages: 1,
            index_checked_bytes: 128,
        };
        let oracle = RepairQueryOracleProof {
            version: 1,
            head: 7,
            resource: None,
            claim: None,
            resource_index_descriptor: Digest::blake3(b"descriptor"),
            resource_index_watermark: IndexWatermark {
                base_seq: CommitSeq(7),
                delta_seq: CommitSeq(7),
                schema_generation: Generation(1),
                policy_generation: Generation(1),
            },
            resource_index_candidate_count: 0,
            digest: Digest::blake3(b"oracle"),
        };
        (manifest, verification, oracle)
    }

    fn prove(
        manifest: &ReplicaGenerationManifest,
        report: &VerificationReport,
        oracle: &RepairQueryOracleProof,
    ) -> Result<RepairAuthorityProof> {
        prove_repair_authority(
            manifest,
            report,
            oracle,
            Deadline::after(Duration::from_secs(5)),
        )
    }

    #[test]
    fn authority_digest_binds_members_index_and_query_without_payload_scans() {
        let (manifest, mut report, mut oracle) = fixture();
        let baseline = prove(&manifest, &report, &oracle).unwrap();
        assert_eq!(baseline.database_format, DATABASE_FORMAT);
        assert_eq!(baseline.database_member_count, 4);
        assert_eq!(baseline.database_member_bytes, 69);
        assert_eq!(baseline, prove(&manifest, &report, &oracle).unwrap());

        let mut files = manifest.files.clone();
        files
            .iter_mut()
            .find(|file| file.relative_path == WAL_MANIFEST_PATH)
            .unwrap()
            .digest = Digest::blake3(b"another-wal-manifest");
        let changed_manifest =
            ReplicaGenerationManifest::new(None, manifest.receiver.clone(), files).unwrap();
        assert_ne!(
            baseline.authority_digest,
            prove(&changed_manifest, &report, &oracle)
                .unwrap()
                .authority_digest
        );

        report.index_scrubs[0].integrity.checked_bytes += 1;
        report.index_checked_bytes += 1;
        assert_ne!(
            baseline.authority_digest,
            prove(&manifest, &report, &oracle).unwrap().authority_digest
        );
        report.index_checked_bytes -= 1;
        assert!(prove(&manifest, &report, &oracle).is_err());
        report.index_scrubs[0].integrity.checked_bytes -= 1;

        oracle.digest = Digest::blake3(b"other-oracle");
        assert_ne!(
            baseline.authority_digest,
            prove(&manifest, &report, &oracle).unwrap().authority_digest
        );
    }

    #[test]
    fn authority_rejects_missing_or_wrong_fixed_members_and_head() {
        let (manifest, mut report, oracle) = fixture();
        report.commit_seq += 1;
        assert!(prove(&manifest, &report, &oracle).is_err());
        report.commit_seq -= 1;
        for path in [FORMAT_PATH, CURRENT_PATH, WAL_MANIFEST_PATH] {
            let mut files = manifest.files.clone();
            files.retain(|file| file.relative_path != path);
            let changed =
                ReplicaGenerationManifest::new(None, manifest.receiver.clone(), files).unwrap();
            assert!(prove(&changed, &report, &oracle).is_err(), "{path}");
        }
        for path in [FORMAT_PATH, CURRENT_PATH] {
            let mut files = manifest.files.clone();
            files
                .iter_mut()
                .find(|file| file.relative_path == path)
                .unwrap()
                .digest = Digest::blake3(b"wrong-fixed-file");
            let changed =
                ReplicaGenerationManifest::new(None, manifest.receiver.clone(), files).unwrap();
            assert!(prove(&changed, &report, &oracle).is_err(), "{path}");
        }
    }
}
