//! A valid retained inode alone cannot authorize a replaced publication name.
use super::*;
use crate::engine::recovery_pack::encrypted_anchor::checkpoint::{
    EncryptedCheckpointProofResources, prove_candidate, publish_verified_candidate,
};
use crate::engine::test_tempdir as tempfile;

struct FailureRoot(Option<tempfile::TempDir>);
impl FailureRoot {
    fn new() -> Self {
        Self(Some(tempfile::tempdir().unwrap()))
    }
    fn path(&self) -> &std::path::Path {
        self.0.as_ref().unwrap().path()
    }
}
impl Drop for FailureRoot {
    fn drop(&mut self) {
        if thread::panicking() {
            eprintln!(
                "retained_pack_publication_namespace_failure_root={}",
                self.0.take().unwrap().keep().display()
            );
        }
    }
}

#[test]
fn candidate_proof_refuses_replaced_unlinked_or_symlinked_namespace_with_valid_original_input() {
    for mutation in 0..3 {
        let root = FailureRoot::new();
        let diagnostic_input = FailureRoot::new();
        let config = DatabaseConfig::new(root.path());
        let provider = Arc::new(BlockingProvider::default());
        let runtime = open_runtime(&config, provider.clone());
        runtime
            .ingest("tenant-pack-source", "seed", input("pack-source:seed"))
            .unwrap();
        let phase = runtime
            .capture_encrypted_checkpoint_phase_a(EncryptedWalRetentionPlanMode::Advance)
            .unwrap()
            .unwrap();
        let io = governor();
        let codecs = PageCodecRuntime::isolated_with_builtins();
        let memory = SharedMemoryBudget::new(2 * 1024 * 1024);
        let keys = [KEY_ID];
        let read = EncryptedPackReadContext {
            provider: provider.as_ref(),
            expected: EncryptedPackReadExpectation {
                database_id: DATABASE_ID,
                security_domain: SECURITY_DOMAIN,
                generation: phase.history().retention_epoch(),
                allowed_key_ids: &keys,
            },
            memory: &memory,
        };
        let resources = RecoveryPackResources::new(&io, IoContext::maintenance(), &codecs);
        let candidate = publish_verified_candidate(
            phase.history(),
            root.path(),
            &config.recovery.pack,
            resources,
            resources,
            read,
            EncryptedPackWriteContext {
                provider: provider.as_ref(),
                active_key_id: KEY_ID,
                database_id: DATABASE_ID,
                security_domain: SECURITY_DOMAIN,
                generation: phase.history().retention_epoch(),
                memory: &memory,
            },
        )
        .unwrap();
        // Keep future failed inputs independently of the inode intentionally
        // unlinked below. This is diagnostic I/O outside the database root.
        let source = candidate.physical_source();
        let mut original = vec![0; source.physical_bytes() as usize];
        cognivium_common::positioned_io::read_exact_at(source.physical_input(), 0, &mut original)
            .unwrap();
        std::fs::write(
            diagnostic_input.path().join("original-candidate.enc"),
            original,
        )
        .unwrap();
        std::fs::remove_file(&candidate.path).unwrap();
        match mutation {
            0 => std::fs::write(&candidate.path, b"unrelated replacement inode").unwrap(),
            1 => {}
            _ => {
                let unrelated = root.path().join("unrelated-source");
                std::fs::write(&unrelated, b"unrelated symlink target").unwrap();
                std::os::unix::fs::symlink(&unrelated, &candidate.path).unwrap();
            }
        }
        // This remains a valid backup input; publication has a stronger name
        // ownership obligation and must not infer it from physical validity.
        candidate
            .physical_source()
            .verify_with_resources(
                &candidate.descriptor,
                &config.recovery.pack,
                resources,
                read,
            )
            .unwrap();
        let proof_limit = RecoveryProofMemory::required_limit(&config.recovery).unwrap();
        let proof_memory = RecoveryProofMemory::from_budget(
            SharedMemoryBudget::new(proof_limit),
            &config.recovery,
        )
        .unwrap();
        let result = prove_candidate(
            phase.history(),
            candidate,
            root.path(),
            phase.storage(),
            EncryptedCheckpointProofResources {
                recovery: &config.recovery,
                page_codecs: codecs.clone(),
                proof_memory,
                pack: resources,
                read,
            },
        );
        let error = match result {
            Ok(_) => panic!(
                "mutation={mutation}: original source proof must not authorize a different publication name"
            ),
            Err(error) => error,
        };
        assert!(
            matches!(error, Error::RecoveryRequired { ref code, ref message } if code == "RECOVERY_PACK_CORRUPT" && message.contains("publication namespace")),
            "unexpected rejection: {error}"
        );
        assert_eq!(runtime.heads().unwrap(), (1, 1, 1));
    }
}
