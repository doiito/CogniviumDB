//! Borrow an operation's original accounts; never clone remaining allowance.
use super::*;

pub(in crate::engine) struct EvidencePointRead<'a> {
    pub memory: &'a SharedMemoryBudget,
    pub maximum_payload_bytes: usize,
    pub deadline: Option<Deadline>,
    pub work: &'a mut ResourceBudget,
}

impl EvidencePointRead<'_> {
    pub(in crate::engine) fn require(
        &mut self,
        authority: &dyn AuthorityReadSnapshot,
        tenant: &str,
        id: &str,
        visitor: &mut AuthorityEvidenceVisitor<'_>,
    ) -> Result<()> {
        self.work
            .check_deadline()
            .map_err(read::authority_read_error)?;
        if let Some(d) = self.deadline {
            d.check().map_err(read::authority_read_error)?;
        }
        if !authority.visit_evidence_point_bounded(tenant, id, self, visitor)? {
            return Err(Error::NotFound);
        }
        self.work
            .check_deadline()
            .map_err(read::authority_read_error)?;
        if let Some(d) = self.deadline {
            d.check().map_err(read::authority_read_error)?;
        }
        Ok(())
    }
}

/// Used only where the original operation had no cumulative point account.
/// Payload and total I/O derive from the original parent's available capacity.
pub(in crate::engine) fn point_plan(
    memory: &SharedMemoryBudget,
    points: usize,
    deadline: Option<Deadline>,
) -> Result<(usize, ResourceBudget)> {
    let maximum = memory.available_bytes();
    let io = u64::try_from(maximum)
        .ok()
        .and_then(|n| n.checked_mul(points as u64))
        .ok_or_else(|| Error::InvalidInput("Evidence point plan overflows".into()))?;
    Ok((
        maximum,
        ResourceBudget::new(points, io, deadline.unwrap_or_else(Deadline::unbounded)),
    ))
}
