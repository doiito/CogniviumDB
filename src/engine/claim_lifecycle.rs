use super::*;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(super) enum TransitionViolation {
    IllegalEdge,
    MissingReplacement,
    UnexpectedReplacement,
}

impl TransitionViolation {
    pub(super) fn message(self, from: ClaimStatus, to: ClaimStatus) -> String {
        match self {
            Self::IllegalEdge => format!(
                "claim transition from {} to {} is not allowed",
                status_name(from),
                status_name(to)
            ),
            Self::MissingReplacement => {
                "superseded_by is required for a superseded transition".into()
            }
            Self::UnexpectedReplacement => {
                "superseded_by is only allowed for a superseded transition".into()
            }
        }
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(super) enum ReplacementViolation {
    SameClaim,
    DifferentTenant,
    ClosedVersion,
    TerminalStatus,
    DifferentFactSlot,
}

impl ReplacementViolation {
    pub(super) const fn message(self) -> &'static str {
        match self {
            Self::SameClaim => "replacement claim must differ from the superseded claim",
            Self::DifferentTenant => "replacement claim must belong to the same tenant",
            Self::ClosedVersion => "replacement claim must be its current system-time version",
            Self::TerminalStatus => "replacement claim must be verified or contested",
            Self::DifferentFactSlot => "replacement claim must have the same subject and predicate",
        }
    }
}

pub(super) fn validate_transition(
    from: ClaimStatus,
    to: ClaimStatus,
    superseded_by: Option<&str>,
) -> std::result::Result<(), TransitionViolation> {
    match (to, superseded_by) {
        (ClaimStatus::Superseded, None) => return Err(TransitionViolation::MissingReplacement),
        (ClaimStatus::Superseded, Some(_)) => {}
        (_, Some(_)) => return Err(TransitionViolation::UnexpectedReplacement),
        (_, None) => {}
    }
    let allowed = matches!(
        (from, to),
        (
            ClaimStatus::Proposed,
            ClaimStatus::Verified | ClaimStatus::Rejected
        ) | (
            ClaimStatus::Verified,
            ClaimStatus::Contested
                | ClaimStatus::Rejected
                | ClaimStatus::Superseded
                | ClaimStatus::Expired
        ) | (
            ClaimStatus::Contested,
            ClaimStatus::Verified
                | ClaimStatus::Rejected
                | ClaimStatus::Superseded
                | ClaimStatus::Expired
        )
    );
    allowed
        .then_some(())
        .ok_or(TransitionViolation::IllegalEdge)
}

pub(super) fn validate_replacement(
    current: &Claim,
    replacement: &Claim,
) -> std::result::Result<(), ReplacementViolation> {
    if current.id == replacement.id {
        return Err(ReplacementViolation::SameClaim);
    }
    if current.tenant_id != replacement.tenant_id {
        return Err(ReplacementViolation::DifferentTenant);
    }
    if replacement.system_to.is_some() {
        return Err(ReplacementViolation::ClosedVersion);
    }
    if !matches!(
        replacement.status,
        ClaimStatus::Verified | ClaimStatus::Contested
    ) {
        return Err(ReplacementViolation::TerminalStatus);
    }
    if current.subject != replacement.subject || current.predicate != replacement.predicate {
        return Err(ReplacementViolation::DifferentFactSlot);
    }
    Ok(())
}

const fn status_name(status: ClaimStatus) -> &'static str {
    match status {
        ClaimStatus::Proposed => "proposed",
        ClaimStatus::Verified => "verified",
        ClaimStatus::Contested => "contested",
        ClaimStatus::Rejected => "rejected",
        ClaimStatus::Superseded => "superseded",
        ClaimStatus::Expired => "expired",
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    const STATUSES: [ClaimStatus; 6] = [
        ClaimStatus::Proposed,
        ClaimStatus::Verified,
        ClaimStatus::Contested,
        ClaimStatus::Rejected,
        ClaimStatus::Superseded,
        ClaimStatus::Expired,
    ];

    #[test]
    fn transition_matrix_contains_only_the_ten_designed_edges() {
        let mut accepted = Vec::new();
        for from in STATUSES {
            for to in STATUSES {
                let replacement = (to == ClaimStatus::Superseded).then_some("replacement");
                if validate_transition(from, to, replacement).is_ok() {
                    accepted.push((from, to));
                }
            }
        }
        assert_eq!(accepted.len(), 10);
        assert!(accepted.contains(&(ClaimStatus::Contested, ClaimStatus::Verified)));
        assert!(accepted.contains(&(ClaimStatus::Verified, ClaimStatus::Contested)));
        assert!(!accepted.iter().any(|(from, to)| from == to));
        assert!(!accepted.iter().any(|(from, _)| matches!(
            from,
            ClaimStatus::Rejected | ClaimStatus::Superseded | ClaimStatus::Expired
        )));
    }

    #[test]
    fn replacement_shape_is_exclusive_to_superseded() {
        assert_eq!(
            validate_transition(ClaimStatus::Verified, ClaimStatus::Superseded, None),
            Err(TransitionViolation::MissingReplacement)
        );
        assert_eq!(
            validate_transition(
                ClaimStatus::Verified,
                ClaimStatus::Expired,
                Some("replacement")
            ),
            Err(TransitionViolation::UnexpectedReplacement)
        );
    }
}
