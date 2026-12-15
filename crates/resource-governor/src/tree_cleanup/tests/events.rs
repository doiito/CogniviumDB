use super::*;

#[test]
fn descendants_and_root_members_are_synced_before_marker_then_parent_barrier() {
    let (_root, tree) = fixture(2);
    let memory = SharedMemoryBudget::new(4 * 1024 * 1024);
    let governor = DeviceIoGovernor::new(Default::default()).unwrap();
    let mut cleaner = cleanup(&tree, &memory);
    let mut events = Vec::new();
    let report = cleaner
        .advance(
            &governor,
            IoContext::maintenance(),
            &mut work(1000),
            |event| {
                match event {
                    TreeCleanupEvent::MemberRemoved | TreeCleanupEvent::ChildDirectoryRemoved => {
                        assert!(tree.join("MANIFEST.json").is_file())
                    }
                    TreeCleanupEvent::RootMembersSynced => {
                        let names: Vec<_> = fs::read_dir(&tree)
                            .unwrap()
                            .map(|e| e.unwrap().file_name())
                            .collect();
                        assert_eq!(names, [OsString::from("MANIFEST.json")]);
                    }
                    TreeCleanupEvent::MarkerRemoved | TreeCleanupEvent::RootDirectorySynced => {
                        assert_eq!(fs::read_dir(&tree).unwrap().count(), 0)
                    }
                    TreeCleanupEvent::RootRemoved | TreeCleanupEvent::ParentSynced => {
                        assert!(!tree.exists())
                    }
                    _ => {}
                }
                events.push(event);
                Ok(())
            },
        )
        .unwrap();
    assert!(report.complete);
    let at = |event| events.iter().position(|value| *value == event).unwrap();
    assert!(at(TreeCleanupEvent::RootMembersSynced) < at(TreeCleanupEvent::MarkerRemoved));
    assert!(at(TreeCleanupEvent::MarkerRemoved) < at(TreeCleanupEvent::RootDirectorySynced));
    assert!(at(TreeCleanupEvent::RootDirectorySynced) < at(TreeCleanupEvent::RootRemoved));
    assert!(at(TreeCleanupEvent::RootRemoved) < at(TreeCleanupEvent::ParentSynced));
}

#[test]
fn error_and_unwind_at_every_mutation_stage_resume_without_duplicate_bytes() {
    for target in [
        TreeCleanupEvent::BeforeMemberRemove,
        TreeCleanupEvent::MemberRemoved,
        TreeCleanupEvent::BeforeChildDirectoryRemove,
        TreeCleanupEvent::ChildDirectoryRemoved,
        TreeCleanupEvent::RootMembersSynced,
        TreeCleanupEvent::BeforeMarkerRemove,
        TreeCleanupEvent::MarkerRemoved,
        TreeCleanupEvent::RootDirectorySynced,
        TreeCleanupEvent::BeforeRootRemove,
        TreeCleanupEvent::RootRemoved,
        TreeCleanupEvent::ParentSynced,
    ] {
        for panic in [false, true] {
            let (root, tree) = fixture(2);
            let memory = SharedMemoryBudget::new(4 * 1024 * 1024);
            let governor = DeviceIoGovernor::new(Default::default()).unwrap();
            let mut cleaner = cleanup(&tree, &memory);
            let mut hit = false;
            let result = catch_unwind(AssertUnwindSafe(|| {
                cleaner.advance(
                    &governor,
                    IoContext::maintenance(),
                    &mut work(1000),
                    |event| {
                        if event == target && !hit {
                            hit = true;
                            if panic {
                                panic!("tree stage {target:?}");
                            }
                            return Err(StableError::new(
                                "TREE_STAGE_TEST",
                                "injected stage error",
                            ));
                        }
                        Ok(())
                    },
                )
            }));
            assert!(hit, "unreached {target:?}");
            if panic {
                assert!(result.is_err());
            } else {
                assert_eq!(result.unwrap().unwrap_err().code, "TREE_STAGE_TEST");
            }
            let report = finish(&mut cleaner, &governor);
            assert_eq!(
                (
                    report.validated_entries,
                    report.removed_members,
                    report.removed_bytes
                ),
                (5, 5, 15)
            );
            assert!(report.removed_directory);
            assert_eq!(fs::read(root.path().join("sentinel")).unwrap(), b"keep");
            drop(cleaner);
            assert_eq!(memory.usage().used, 0);
        }
    }
}
