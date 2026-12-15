use super::*;
fn await_file(path: &Path) {
    let deadline = Instant::now() + Duration::from_secs(120);
    while !path.exists() {
        assert!(Instant::now() < deadline, "child barrier expired");
        std::thread::sleep(Duration::from_millis(2));
    }
}
#[test]
#[ignore = "runs two independently competing source writers"]
fn actual_two_process_forward_cas_has_one_winner_and_does_not_follow_the_other_writer() {
    const CHILD: &str = "COGNIVIUM_ANCHOR_RACE_ROOT";
    const ROLE: &str = "COGNIVIUM_ANCHOR_RACE_ROLE";
    if let Some(root) = std::env::var_os(CHILD) {
        let root = PathBuf::from(root);
        let byte: u8 = std::env::var(ROLE).unwrap().parse().unwrap();
        let memory = SharedMemoryBudget::new(128 * 1024 * 1024);
        let source = DirectorySecurityAnchors::open(
            config(&root),
            memory.clone(),
            DeviceIoGovernor::new(Default::default()).unwrap(),
            &mut work(),
        )
        .unwrap();
        source.refresh_tenant("tenant-a", &mut work()).unwrap();
        let (next, p) = proof(&memory, state(), byte);
        fs::write(root.join(format!("ready-{byte}")), b"ready").unwrap();
        await_file(&root.join("go"));
        let result = source.compare_and_publish("tenant-a", next, &p, &mut work());
        fs::write(
            root.join(format!("result-{byte}")),
            if result.is_ok() {
                "accepted"
            } else {
                "rejected"
            },
        )
        .unwrap();
        return;
    }
    let (root, source, memory) = setup();
    source
        .bootstrap_tenant("tenant-a", state(), &mut work())
        .unwrap();
    drop(source);
    let mut children = vec![];
    for byte in [4_u8, 7] {
        let child=std::process::Command::new(std::env::current_exe().unwrap()).arg("directory::cache::tests::competition::actual_two_process_forward_cas_has_one_winner_and_does_not_follow_the_other_writer").args(["--ignored","--exact","--nocapture"]).env(CHILD,root.path()).env(ROLE,byte.to_string()).spawn().unwrap();
        children.push(child);
        await_file(&root.path().join(format!("ready-{byte}")));
    }
    fs::write(root.path().join("go"), b"go").unwrap();
    for mut child in children {
        assert!(child.wait().unwrap().success());
    }
    let winners: Vec<_> = [4_u8, 7]
        .into_iter()
        .filter(|byte| {
            fs::read_to_string(root.path().join(format!("result-{byte}"))).unwrap() == "accepted"
        })
        .collect();
    assert_eq!(winners.len(), 1);
    let source = DirectorySecurityAnchors::open(
        config(root.path()),
        memory.clone(),
        DeviceIoGovernor::new(Default::default()).unwrap(),
        &mut work(),
    )
    .unwrap();
    source.refresh_tenant("tenant-a", &mut work()).unwrap();
    let (winner, _) = proof(&memory, state(), winners[0]);
    assert_eq!(
        floor(&source).security.unwrap().digest,
        winner.security.digest
    );
    assert_eq!(floor(&source).catalog_generation, 2);
}
