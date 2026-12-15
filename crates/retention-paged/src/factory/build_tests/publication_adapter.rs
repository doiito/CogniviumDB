use super::*;

#[derive(Debug)]
struct Witness {
    memory: SharedMemoryBudget,
    observed: Arc<AtomicUsize>,
}
impl Drop for Witness {
    fn drop(&mut self) {
        self.observed
            .store(self.memory.usage().used, Ordering::Relaxed);
    }
}

fn with_fixture(run: impl FnOnce(&Fixture)) {
    let fixture = Fixture::with_sort_mode_in(false, 64 * 1024 * 1024, false, &std::env::temp_dir());
    let result = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| run(&fixture)));
    if let Err(payload) = result {
        let path = fixture._root.keep();
        eprintln!("retained publication adapter fixture: {}", path.display());
        std::panic::resume_unwind(payload);
    }
}

fn publish<'a>(
    fixture: &'a Fixture,
    observed: Arc<AtomicUsize>,
) -> impl FnOnce(
    &ArtifactManifestSeed,
    Box<dyn ArtifactWorkspaceProducer>,
) -> Result<RetentionWorkspacePublication<Witness>>
+ 'a {
    move |seed, producer| {
        let artifacts = fixture.store.publish_workspace(seed.clone(), producer)?;
        Ok(RetentionWorkspacePublication::new(
            Witness {
                memory: fixture.memory.clone(),
                observed,
            },
            artifacts,
        ))
    }
}

fn fee() -> usize {
    2 * MAX_RETENTION_CONFIG_BYTES
        + 16 * 1024
        + std::mem::size_of::<MemoryReservation>()
        + 2 * std::mem::size_of::<usize>()
}

#[test]
fn owned_publication_and_verified_result_keep_one_parent_charge_until_the_last_owner() {
    for publication_first in [false, true] {
        with_fixture(|fixture| {
            let baseline = fixture.memory.usage().used;
            let observed = Arc::new(AtomicUsize::new(0));
            let mut owner = None;
            let verified = fixture
                .prepare()
                .unwrap()
                .publish_and_open_with_publication(
                    &mut owner,
                    publish(fixture, observed.clone()),
                    |_, key, digest, _| fixture.store.open_range(key, digest),
                )
                .unwrap();
            assert!(verified.opened().verification.full_artifact);
            let before = fixture.memory.usage().used;
            let published = fixture.store.published.load(Ordering::Relaxed);
            let opened = fixture.store.opened.load(Ordering::Relaxed);
            // Reusing a populated slot cannot replace or drop its actual owner.
            let error = fixture
                .prepare()
                .unwrap()
                .publish_and_open_with_publication(
                    &mut owner,
                    |_, _| panic!("occupied owner slot must refuse before publishing"),
                    |_, _, _, _| panic!("occupied owner slot must refuse before loading"),
                )
                .unwrap_err();
            assert_eq!(error.code, "RETENTION_OPEN_CONTRACT");
            assert_eq!(observed.load(Ordering::Relaxed), 0);
            assert_eq!(fixture.store.published.load(Ordering::Relaxed), published);
            assert_eq!(fixture.store.opened.load(Ordering::Relaxed), opened);
            assert_eq!(fixture.memory.usage().used, before);
            if publication_first {
                drop(owner.take());
                assert_eq!(observed.load(Ordering::Relaxed), before);
                assert_eq!(fixture.memory.usage().used, before);
                drop(verified);
            } else {
                drop(verified);
                assert_eq!(fixture.memory.usage().used, baseline + fee());
                let (physical, planning) = owner.take().unwrap().into_parts();
                drop(physical);
                assert_eq!(observed.load(Ordering::Relaxed), baseline + fee());
                assert_eq!(fixture.memory.usage().used, baseline + fee());
                drop(planning);
            }
            assert_eq!(fixture.memory.usage().used, baseline);
        });
    }
}

#[test]
fn owned_publication_error_unwind_and_expiry_preserve_responsibility_and_original_fees() {
    for unwind in [false, true] {
        with_fixture(|fixture| {
            let baseline = fixture.memory.usage().used;
            let observed = Arc::new(AtomicUsize::new(0));
            let prepared = fixture.prepare().unwrap();
            let mut owner = None;
            let result = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
                prepared.publish_and_open_with_publication(
                    &mut owner,
                    publish(fixture, observed.clone()),
                    |_, _, _, _| {
                        assert!(!unwind, "test final loader unwind");
                        Err(StableError::new(
                            "TEST_FINAL_LOADER",
                            "injected final loader error",
                        ))
                    },
                )
            }));
            if unwind {
                assert!(result.is_err());
            } else {
                assert_eq!(result.unwrap().unwrap_err().code, "TEST_FINAL_LOADER");
            }
            assert!(owner.is_some());
            assert_eq!(observed.load(Ordering::Relaxed), 0);
            assert_eq!(fixture.memory.usage().used, baseline + fee());
            drop(owner.take());
            assert_eq!(observed.load(Ordering::Relaxed), baseline + fee());
            assert_eq!(fixture.memory.usage().used, baseline);
        });
    }
    with_fixture(|fixture| {
        let baseline = fixture.memory.usage().used;
        let deadline = Deadline::after(Duration::from_millis(20));
        let work = SharedResourceBudget::new(
            ResourceBudget::new(100_000, 64 * 1024 * 1024, deadline),
            &fixture.memory,
        )
        .unwrap();
        let mut request = fixture.request();
        request.deadline = deadline;
        let prepared = fixture
            .registry
            .prepare_build(request, work.clone())
            .unwrap();
        while deadline.check().is_ok() {
            std::thread::sleep(Duration::from_millis(1));
        }
        let mut owner: Option<RetentionPublicationOwner<Witness>> = None;
        let error = prepared
            .publish_and_open_with_publication(
                &mut owner,
                |_, _| panic!("expired preparation must not publish"),
                |_, _, _, _| panic!("expired preparation must not load"),
            )
            .unwrap_err();
        assert_eq!(error.code, "DEADLINE_EXCEEDED");
        assert!(owner.is_none());
        drop(work);
        assert_eq!(fixture.memory.usage().used, baseline);
    });
}
