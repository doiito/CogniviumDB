use super::*;
mod legacy {
    use super::*;
    pub(super) fn canonicalize_request(
        request: &ClaimBatchTransitionRequest,
    ) -> Result<Vec<ClaimBatchTransitionItem>> {
        if request.items.is_empty() || request.items.len() > MAX_BATCH_TRANSITIONS {
            return Err(Error::InvalidInput(format!(
                "claim batch must contain 1..{MAX_BATCH_TRANSITIONS} transitions"
            )));
        }
        if !matches!(
            request.new_status,
            ClaimStatus::Rejected | ClaimStatus::Expired
        ) {
            return Err(Error::InvalidInput(
                "claim batch target must be rejected or expired".into(),
            ));
        }
        if request.actor.trim().is_empty()
            || request.actor.len() > MAX_ACTOR_BYTES
            || request.reason.trim().is_empty()
            || request.reason.len() > MAX_REASON_BYTES
        {
            return Err(Error::InvalidInput(
                "actor and reason are required and exceed their allowed bounds".into(),
            ));
        }
        let mut transitions = request.items.clone();
        transitions.sort_by(|left, right| left.claim_id.cmp(&right.claim_id));
        validate_shape(&transitions, request.new_status, &request.reason, false)?;
        Ok(transitions)
    }
    fn validate_shape(
        transitions: &[ClaimBatchTransitionItem],
        new_status: ClaimStatus,
        reason: &str,
        durable: bool,
    ) -> Result<()> {
        let invalid = transitions.is_empty()
            || transitions.len() > MAX_BATCH_TRANSITIONS
            || !matches!(new_status, ClaimStatus::Rejected | ClaimStatus::Expired)
            || reason.trim().is_empty()
            || reason.len() > MAX_REASON_BYTES
            || transitions.iter().any(|item| {
                item.claim_id.trim().is_empty()
                    || item.claim_id.len() > MAX_CLAIM_ID_BYTES
                    || item.expected_system_from == 0
            })
            || transitions
                .windows(2)
                .any(|pair| pair[0].claim_id >= pair[1].claim_id);
        if !invalid {
            return Ok(());
        }
        let message = "claim batch shape, order, target or bounds are invalid";
        if durable {
            Err(corrupt_message(message))
        } else {
            Err(Error::InvalidInput(message.into()))
        }
    }
}
fn result<T>(value: Result<T>) -> std::result::Result<(), String> {
    value.map(|_| ()).map_err(|e| format!("{e:?}"))
}
#[test]
fn borrowed_claim_batch_preserves_original_order_bounds_and_errors() {
    for count in [0, 1, 2, 64, 65] {
        for status in [
            ClaimStatus::Rejected,
            ClaimStatus::Expired,
            ClaimStatus::Verified,
        ] {
            for defect in 0..7 {
                let mut request = ClaimBatchTransitionRequest {
                    items: (0..count)
                        .rev()
                        .map(|i| ClaimBatchTransitionItem {
                            claim_id: format!("claim-{i:04}"),
                            expected_system_from: 1,
                        })
                        .collect(),
                    new_status: status,
                    actor: "actor".into(),
                    reason: "İnitial REASON".into(),
                };
                match defect {
                    1 => request.actor.clear(),
                    2 => request.reason.clear(),
                    3 => {
                        if let Some(item) = request.items.first_mut() {
                            item.expected_system_from = 0
                        }
                    }
                    4 => {
                        if let Some(item) = request.items.first_mut() {
                            item.claim_id = "x".repeat(4097)
                        }
                    }
                    5 => {
                        if request.items.len() > 1 {
                            request.items[1] = request.items[0].clone()
                        }
                    }
                    6 => request.actor = "a".repeat(1025),
                    _ => {}
                }
                assert_eq!(
                    result(validate_borrowed_request(&request)),
                    result(legacy::canonicalize_request(&request)),
                    "count={count} status={status:?} defect={defect}"
                );
                assert_eq!(
                    result(canonicalize_request(&request)),
                    result(legacy::canonicalize_request(&request))
                );
            }
        }
    }
    let request = ClaimBatchTransitionRequest {
        items: vec![
            ClaimBatchTransitionItem {
                claim_id: "b".into(),
                expected_system_from: 2,
            },
            ClaimBatchTransitionItem {
                claim_id: "a".into(),
                expected_system_from: 1,
            },
        ],
        new_status: ClaimStatus::Expired,
        actor: "actor".into(),
        reason: "reason".into(),
    };
    assert_eq!(
        canonicalize_request(&request).unwrap(),
        legacy::canonicalize_request(&request).unwrap()
    );
}
