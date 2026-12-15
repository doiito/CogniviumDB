//! Valid content facts alone do not prove the admitted Control namespace peak.
use super::*;
use crate::encrypted_manifest::immutable_writer::{
    EncryptedStagedImmutable, PreparedDataOutput, PreparedDataOutputs,
};
use crate::manifest::{self, FileRole};
use cognivium_storage_delta::SortedRunEncoder;

pub(super) fn has_head_temp(path: &Path) -> bool {
    fs::read_dir(path.join("base")).unwrap().any(|entry| {
        entry
            .unwrap()
            .file_name()
            .to_string_lossy()
            .starts_with(".MANIFEST.head.tmp-")
    })
}

fn append_run(
    owner: &mut EncryptedManifestFiles<'_>,
    next: &mut EncryptedManifest,
    admitted: bool,
) -> PreparedDataOutput {
    let ordinal = next.physical.len();
    let commit = CommitSeq(ordinal as u64 + 1);
    let staged = if admitted {
        owner.stage_file(next.generation, ordinal, FileRole::DeltaRun)
    } else {
        // Deliberately use the real lower-level writer without output_inventory.
        EncryptedStagedImmutable::begin(
            owner.stage_context(),
            next.generation,
            ordinal,
            FileRole::DeltaRun,
        )
    }
    .unwrap();
    let name = staged.name().to_owned();
    let mut encoder = SortedRunEncoder::with_sink_and_codecs_and_memory(
        staged,
        commit,
        commit,
        0,
        owner.config.columnar.clone(),
        owner.readers.codecs.clone(),
        owner.readers.cache.encode_memory_pool(),
    )
    .unwrap();
    let mut row = super::durable_outputs::row(&format!("peak-row-{ordinal}"));
    row.commit_seq = commit;
    encoder.push(row).unwrap();
    let (staged, stats) = encoder.finish_into().unwrap();
    let (_, physical, data) = staged.finish_for_control().unwrap();
    assert!(data.matches(
        &owner.physical_metrics,
        owner.memory,
        &owner.directory.join(&name),
        physical.expected_identity(
            owner.root.database_id,
            owner.root.security_domain,
            FileRole::DeltaRun
        ),
        physical.physical_digest,
        &fs::metadata(owner.directory.join(&name)).unwrap(),
    ));
    next.logical.runs.push(
        manifest::bind_encoded_run(
            physical.file_id.clone(),
            name,
            &stats,
            manifest::EncodedRunMetadata {
                min_commit: commit,
                max_commit: commit,
                coverage_start: commit,
                coverage_end: commit,
                level: 0,
            },
            owner.readers.codecs,
        )
        .unwrap(),
    );
    next.physical.push(physical);
    next.logical.durable_delta_watermark = commit;
    data
}

fn publish_sequential(
    owner: &mut EncryptedManifestFiles<'_>,
    first: &EncryptedManifest,
    next: &EncryptedManifest,
    outputs: PreparedDataOutputs<'_>,
    f: Fixture<'_>,
) {
    let control = owner
        .prepare_control_publication_with_outputs(Some(first), next, None, outputs)
        .unwrap();
    let selected = fs::read(f.path.join("base/MANIFEST.head")).unwrap();
    let mut observed = false;
    owner
        .publish_prepared_control(control, &|point| {
            if point == FaultPoint::SlotFileSynced {
                assert!(
                    !has_head_temp(f.path),
                    "content proof without complete peak authorization co-staged HEAD"
                );
                assert_eq!(
                    fs::read(f.path.join("base/MANIFEST.head")).unwrap(),
                    selected
                );
            }
            Ok(())
        })
        .unwrap();
    assert_owner_bytes(owner, next, f.path);
    // Reopen an authenticated selected generation and read every actual output.
    let (reopened, manifest) = f.reopen();
    assert_eq!(manifest, *next);
    for (index, run) in reopened
        .current_view
        .as_ref()
        .unwrap()
        .runs
        .iter()
        .enumerate()
    {
        assert_eq!(
            run.visible(
                &ResourceId::parse(format!("peak-row-{index}")).unwrap(),
                CommitSeq(index as u64 + 1)
            )
            .unwrap()
            .unwrap()
            .payload,
            vec![7; 16]
        );
        observed = true;
    }
    assert!(observed);
    assert_owner_bytes(&reopened, &manifest, f.path);
}

#[test]
fn valid_data_receipt_without_pair_peak_admission_uses_sequential_control() {
    let _permit = crate::test_load_admission::physical_maintenance_permit();
    with_owner(|mut owner, first, f| {
        let mut next = next_generation(&first);
        let data = append_run(&mut owner, &mut next, false);
        publish_sequential(
            &mut owner,
            &first,
            &next,
            PreparedDataOutputs::single(0, &data),
            f,
        );
    });
}

#[test]
fn partial_receipts_never_authorize_pair_for_multiple_new_files() {
    let _permit = crate::test_load_admission::physical_maintenance_permit();
    with_owner(|mut owner, first, f| {
        let mut next = next_generation(&first);
        let first_data = append_run(&mut owner, &mut next, true);
        let _second_data = append_run(&mut owner, &mut next, true);
        publish_sequential(
            &mut owner,
            &first,
            &next,
            PreparedDataOutputs::single(0, &first_data),
            f,
        );
    });
}
