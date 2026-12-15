use super::*;

fn owner() -> (
    SharedMemoryBudget,
    Arc<RetentionSwitchVisibility>,
    EncryptedCommitCoordinator,
) {
    let memory = SharedMemoryBudget::new(64 * 1024);
    let visibility = RetentionSwitchVisibility::new_shared(&memory).unwrap();
    let coordinator =
        EncryptedCommitCoordinator::default().with_retention_switch_visibility(visibility.clone());
    (memory, visibility, coordinator)
}

#[test]
fn shared_visibility_is_prepaid_before_allocation_and_refunds_only_after_last_real_owner() {
    let bytes = RetentionSwitchVisibility::metadata_bytes();
    let short = SharedMemoryBudget::new(bytes - 1);
    assert!(RetentionSwitchVisibility::new_shared(&short).is_err());
    assert_eq!(short.usage().used, 0);
    let exact = SharedMemoryBudget::new(bytes);
    let visibility = RetentionSwitchVisibility::new_shared(&exact).unwrap();
    let coordinator =
        EncryptedCommitCoordinator::default().with_retention_switch_visibility(visibility.clone());
    assert_eq!(exact.usage().used, bytes);
    drop(visibility);
    assert_eq!(exact.usage().used, bytes);
    drop(coordinator);
    assert_eq!(exact.usage().used, 0);
}

#[test]
fn reserved_cancel_releases_only_original_epoch_without_another_allocation() {
    fn send<T: Send>() {}
    send::<RetentionSwitchVisibilityPermit>();
    let (memory, visibility, coordinator) = owner();
    let baseline = memory.usage().used;
    let first = coordinator.begin_retention_switch_visibility().unwrap();
    assert!(
        matches!(coordinator.require_healthy(), Err(Error::Backpressure {code, ..}) if code=="ENCRYPTED_RETENTION_SWITCH_BUSY")
    );
    assert!(coordinator.begin_retention_switch_visibility().is_err());
    let epoch = first.epoch;
    drop(first);
    coordinator.require_healthy().unwrap();
    let next = coordinator.begin_retention_switch_visibility().unwrap();
    assert_eq!(next.epoch, epoch + 1);
    // A stale nonce cannot cancel or fence the new real owner.
    drop(RetentionSwitchVisibilityPermit {
        owner: visibility.clone(),
        epoch,
        acknowledged: false,
    });
    coordinator
        .require_owned_switch_visibility(&next, RESERVED)
        .unwrap();
    assert_eq!(memory.usage().used, baseline);
    drop(next);
    coordinator.require_healthy().unwrap();
}

#[test]
fn writing_and_known_durable_drop_fence_even_without_any_active_binding() {
    for durable in [false, true] {
        let (_, _, coordinator) = owner();
        assert!(coordinator.retention.is_none());
        let mut permit = coordinator.begin_retention_switch_visibility().unwrap();
        permit.mark_writing().unwrap();
        if durable {
            permit.mark_durable().unwrap();
        }
        assert!(
            matches!(coordinator.require_healthy(), Err(Error::Backpressure {code, ..}) if code=="ENCRYPTED_RETENTION_SWITCH_PENDING")
        );
        drop(permit);
        assert!(coordinator.is_fenced());
        assert!(
            matches!(coordinator.require_healthy(), Err(Error::RecoveryRequired {code, ..}) if code=="ENCRYPTED_RETENTION_SWITCH_FENCED")
        );
        assert!(coordinator.begin_retention_switch_visibility().is_err());
    }
}

#[test]
fn acknowledged_primitive_preserves_epoch_and_allows_next_owner() {
    let (_, visibility, coordinator) = owner();
    let mut permit = coordinator.begin_retention_switch_visibility().unwrap();
    let epoch = permit.epoch;
    permit.mark_writing().unwrap();
    permit.mark_durable().unwrap();
    permit.acknowledge(&coordinator).unwrap();
    assert_eq!(visibility.state.load(Ordering::Acquire), word(epoch, IDLE));
    coordinator.require_healthy().unwrap();
    let next = coordinator.begin_retention_switch_visibility().unwrap();
    assert_eq!(next.epoch, epoch + 1);
    drop(next);
}

#[test]
fn equal_capacity_foreign_owner_and_epoch_cannot_change_either_original_responsibility() {
    let (a, _, first) = owner();
    let (b, _, second) = owner();
    assert_eq!(a.usage().limit, b.usage().limit);
    let left = first.begin_retention_switch_visibility().unwrap();
    let right = second.begin_retention_switch_visibility().unwrap();
    assert_eq!(left.epoch, right.epoch);
    assert!(
        first
            .require_owned_switch_visibility(&right, RESERVED)
            .is_err()
    );
    assert!(
        second
            .require_owned_switch_visibility(&left, RESERVED)
            .is_err()
    );
    first
        .require_owned_switch_visibility(&left, RESERVED)
        .unwrap();
    second
        .require_owned_switch_visibility(&right, RESERVED)
        .unwrap();
    drop(left);
    first.require_healthy().unwrap();
    second
        .require_owned_switch_visibility(&right, RESERVED)
        .unwrap();
    drop(right);
    second.require_healthy().unwrap();
}

#[test]
fn unwind_follows_reserved_vs_writing_drop_rules() {
    for writing in [false, true] {
        let (_, _, coordinator) = owner();
        assert!(
            std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
                let mut permit = coordinator.begin_retention_switch_visibility().unwrap();
                if writing {
                    permit.mark_writing().unwrap();
                }
                panic!("visibility responsibility unwind");
            }))
            .is_err()
        );
        assert_eq!(coordinator.is_fenced(), writing);
        assert_eq!(coordinator.require_healthy().is_ok(), !writing);
    }
}

#[test]
fn epoch_exhaustion_is_a_pre_wal_refusal_and_never_reuses_a_nonce() {
    let (_, visibility, coordinator) = owner();
    visibility
        .state
        .store(word(MAX_EPOCH, IDLE), Ordering::Release);
    assert!(coordinator.begin_retention_switch_visibility().is_err());
    assert_eq!(
        visibility.state.load(Ordering::Acquire),
        word(MAX_EPOCH, IDLE)
    );
    coordinator.require_healthy().unwrap();
    assert!(!coordinator.is_fenced());
}
