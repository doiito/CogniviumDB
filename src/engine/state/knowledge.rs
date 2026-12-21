use super::history_memory::{HistoryDirectoryAdmission, HistoryDirectoryMemory};
use super::*;
use cognivium_common::SharedMemoryBudget;
use cognivium_policy::ObjectKind;

#[derive(Debug, Default)]
pub(crate) struct KnowledgeState {
    pub(in crate::engine) observations: ObservationDirectory,
    pub claims: HashMap<String, Claim>,
    pub claim_versions: Vec<Claim>,
    /// Length of the commit-ordered prefix installed together with current heads.
    ordered_versions: usize,
    /// WAL-derived ordinals only. Business payload and authorization live elsewhere.
    claim_history: BTreeMap<([u8; 32], u64), usize>,
    pub contradictions: HashMap<String, ContradictionRelation>,
    pub contradiction_versions: Vec<ContradictionRelation>,
    contradiction_history: BTreeMap<([u8; 32], u64), usize>,
    pub open_contradictions_by_claim: HashMap<String, BTreeSet<String>>,
    pub(in crate::engine) evidence: EvidenceDirectory,
    pub idempotency: HashMap<(String, String), IngestResponse>,
    pub management_idempotency: HashMap<(String, String), ManagementResponse>,
    history_memory: Option<HistoryDirectoryMemory>,
}

impl KnowledgeState {
    pub(in crate::engine) fn with_history_memory(
        parent: &SharedMemoryBudget,
        hard_bytes: usize,
    ) -> Result<Self> {
        Ok(Self {
            observations: ObservationDirectory::new(parent)?,
            evidence: EvidenceDirectory::new(parent)?,
            history_memory: Some(HistoryDirectoryMemory::new(parent, hard_bytes)?),
            ..Self::default()
        })
    }

    pub(in crate::engine) fn reserve_history_admission(
        &self,
        entries: usize,
    ) -> Result<Option<HistoryDirectoryAdmission>> {
        self.history_memory
            .as_ref()
            .map(|memory| memory.admit(entries))
            .unwrap_or(Ok(None))
    }

    pub(in crate::engine) fn install_history_admission(
        &mut self,
        admission: HistoryDirectoryAdmission,
    ) -> Result<()> {
        self.history_memory
            .as_mut()
            .ok_or_else(|| corrupt_message("history directory memory is unavailable"))?
            .install(admission)
    }

    pub(in crate::engine) fn activate_live_history(&mut self) -> Result<()> {
        self.observations.activate_live()?;
        self.evidence.activate_live()?;
        self.history_memory
            .as_mut()
            .ok_or_else(|| corrupt_message("history directory memory is unavailable"))?
            .activate_live()
    }

    /// Online publication and WAL replay pair a version and its current head.
    /// Do not trust ordering for a partial, manually populated or shuffled view.
    pub(in crate::engine) fn install_claim(&mut self, claim: Claim) -> Result<()> {
        let ordered = self.ordered_versions == self.claim_versions.len()
            && self
                .claim_versions
                .last()
                .is_none_or(|last| last.system_from <= claim.system_from);
        self.append_claim_version(claim.clone())?;
        self.claims.insert(claim.id.clone(), claim);
        if ordered {
            self.ordered_versions = self.claim_versions.len();
        }
        Ok(())
    }

    /// Returns a superset. The caller still applies its exact sequence predicate.
    pub(in crate::engine) fn claim_history_from(&self, first: u64) -> &[Claim] {
        let versions = self.claim_versions.as_slice();
        if !self.ordered_claims() {
            return versions;
        }
        &versions[versions.partition_point(|row| row.system_from < first)..]
    }

    fn ordered_claims(&self) -> bool {
        self.ordered_versions == self.claim_versions.len()
            && self.claim_history.len() == self.claim_versions.len()
            && self.claims.len() <= self.claim_versions.len()
    }

    /// A small tail only needs to probe the affected heads. For a large tail
    /// the previous full scan is cheaper. Always apply the caller's time filter.
    pub(in crate::engine) fn claim_head_candidates_from(
        &self,
        first: u64,
    ) -> impl Iterator<Item = &Claim> {
        let tail = self.claim_history_from(first);
        let probe = self.ordered_claims() && tail.len() <= self.claims.len() / 4;
        let touched = probe
            .then_some(tail)
            .into_iter()
            .flatten()
            .filter_map(|row| {
                self.claims.get(&row.id).filter(|current| {
                    current.tenant_id == row.tenant_id && current.system_from == row.system_from
                })
            });
        touched.chain((!probe).then(|| self.claims.values()).into_iter().flatten())
    }

    pub(in crate::engine) fn append_claim_version(&mut self, claim: Claim) -> Result<()> {
        let digest =
            authority::object_identity_key(&claim.tenant_id, ObjectKind::Claim, &claim.id)?;
        let key = (digest, claim.system_from);
        if self.claim_history.contains_key(&key) {
            return Err(corrupt_message("duplicate Claim history version"));
        }
        if let Some(((_, previous_from), ordinal)) = self
            .claim_history
            .range((digest, 0)..=(digest, u64::MAX))
            .next_back()
        {
            let previous = self
                .claim_versions
                .get(*ordinal)
                .ok_or_else(|| corrupt_message("Claim history directory ordinal is invalid"))?;
            if previous.tenant_id != claim.tenant_id
                || previous.id != claim.id
                || previous.system_from != *previous_from
                || *previous_from >= claim.system_from
                || previous.system_to.is_none_or(|end| end > claim.system_from)
            {
                return Err(corrupt_message("Claim history versions overlap"));
            }
        }
        self.claim_versions
            .try_reserve(1)
            .map_err(|_| corrupt_message("Claim history allocation failed"))?;
        if let Some(memory) = self.history_memory.as_mut() {
            memory.consume()?;
        }
        let ordinal = self.claim_versions.len();
        self.claim_versions.push(claim);
        self.claim_history.insert(key, ordinal);
        Ok(())
    }

    pub(in crate::engine) fn append_contradiction_version(
        &mut self,
        relation: ContradictionRelation,
    ) -> Result<()> {
        let digest = authority::object_identity_key(
            &relation.tenant_id,
            ObjectKind::Relationship,
            &relation.id,
        )?;
        let key = (digest, relation.system_from);
        if self.contradiction_history.contains_key(&key) {
            return Err(corrupt_message("duplicate contradiction history version"));
        }
        if let Some(((_, previous_from), ordinal)) = self
            .contradiction_history
            .range((digest, 0)..=(digest, u64::MAX))
            .next_back()
        {
            let previous = self.contradiction_versions.get(*ordinal).ok_or_else(|| {
                corrupt_message("contradiction history directory ordinal is invalid")
            })?;
            if previous.tenant_id != relation.tenant_id
                || previous.id != relation.id
                || previous.system_from != *previous_from
                || *previous_from >= relation.system_from
                || previous
                    .system_to
                    .is_none_or(|end| end > relation.system_from)
            {
                return Err(corrupt_message("contradiction history versions overlap"));
            }
        }
        self.contradiction_versions
            .try_reserve(1)
            .map_err(|_| corrupt_message("contradiction history allocation failed"))?;
        if let Some(memory) = self.history_memory.as_mut() {
            memory.consume()?;
        }
        let ordinal = self.contradiction_versions.len();
        self.contradiction_versions.push(relation);
        self.contradiction_history.insert(key, ordinal);
        Ok(())
    }

    /// Returns the sole current WAL-derived Claim predecessor without walking
    /// unrelated history. Callers may close this ordinal only after preflight.
    pub(in crate::engine) fn open_claim_ordinal(
        &self,
        tenant: &str,
        id: &str,
        expected_from: u64,
    ) -> Result<usize> {
        if self.claim_history.len() != self.claim_versions.len() {
            return Err(corrupt_message("Claim history directory is incomplete"));
        }
        let digest = authority::object_identity_key(tenant, ObjectKind::Claim, id)?;
        let ordinal = *self
            .claim_history
            .get(&(digest, expected_from))
            .ok_or_else(|| corrupt_message("Claim history predecessor is missing"))?;
        let latest = self
            .claim_history
            .range((digest, 0)..=(digest, u64::MAX))
            .next_back()
            .map(|(_, ordinal)| *ordinal);
        let version = self
            .claim_versions
            .get(ordinal)
            .ok_or_else(|| corrupt_message("Claim history directory ordinal is invalid"))?;
        if latest != Some(ordinal)
            || version.tenant_id != tenant
            || version.id != id
            || version.system_from != expected_from
            || version.system_to.is_some()
        {
            return Err(corrupt_message("Claim history predecessor is inconsistent"));
        }
        Ok(ordinal)
    }

    /// `None` means the caller expects a first relation version. A reopened
    /// relation must match the exact latest open WAL-derived ordinal.
    pub(in crate::engine) fn open_contradiction_ordinal(
        &self,
        tenant: &str,
        id: &str,
        expected_from: Option<u64>,
    ) -> Result<Option<usize>> {
        if self.contradiction_history.len() != self.contradiction_versions.len() {
            return Err(corrupt_message(
                "contradiction history directory is incomplete",
            ));
        }
        let digest = authority::object_identity_key(tenant, ObjectKind::Relationship, id)?;
        let latest = self
            .contradiction_history
            .range((digest, 0)..=(digest, u64::MAX))
            .next_back();
        match (latest, expected_from) {
            (None, None) => Ok(None),
            (Some(((_, from), ordinal)), Some(expected)) if *from == expected => {
                let version = self.contradiction_versions.get(*ordinal).ok_or_else(|| {
                    corrupt_message("contradiction history directory ordinal is invalid")
                })?;
                if version.tenant_id != tenant
                    || version.id != id
                    || version.system_from != expected
                    || version.system_to.is_some()
                {
                    return Err(corrupt_message(
                        "contradiction history predecessor is inconsistent",
                    ));
                }
                Ok(Some(*ordinal))
            }
            _ => Err(corrupt_message(
                "contradiction relation has inconsistent open history",
            )),
        }
    }

    pub(in crate::engine) fn claim_version_at(
        &self,
        tenant: &str,
        id: &str,
        snapshot: u64,
    ) -> Result<Option<&Claim>> {
        let digest = authority::object_identity_key(tenant, ObjectKind::Claim, id)?;
        let Some(((_, from), ordinal)) = self
            .claim_history
            .range((digest, 0)..=(digest, snapshot))
            .next_back()
        else {
            return Ok(None);
        };
        let claim = self
            .claim_versions
            .get(*ordinal)
            .ok_or_else(|| corrupt_message("Claim history directory ordinal is invalid"))?;
        if claim.tenant_id != tenant || claim.id != id || claim.system_from != *from {
            return Err(corrupt_message(
                "Claim history directory identity is inconsistent",
            ));
        }
        Ok((claim.system_to.is_none_or(|end| snapshot < end)).then_some(claim))
    }

    pub(in crate::engine) fn contradiction_version_at(
        &self,
        tenant: &str,
        id: &str,
        snapshot: u64,
    ) -> Result<Option<&ContradictionRelation>> {
        let digest = authority::object_identity_key(tenant, ObjectKind::Relationship, id)?;
        let Some(((_, from), ordinal)) = self
            .contradiction_history
            .range((digest, 0)..=(digest, snapshot))
            .next_back()
        else {
            return Ok(None);
        };
        let relation = self
            .contradiction_versions
            .get(*ordinal)
            .ok_or_else(|| corrupt_message("contradiction history directory ordinal is invalid"))?;
        if relation.tenant_id != tenant || relation.id != id || relation.system_from != *from {
            return Err(corrupt_message(
                "contradiction history directory identity is inconsistent",
            ));
        }
        Ok((relation.system_to.is_none_or(|end| snapshot < end)).then_some(relation))
    }

    pub(in crate::engine) fn contradiction_version_from(
        &self,
        tenant: &str,
        id: &str,
        from: u64,
    ) -> Result<Option<&ContradictionRelation>> {
        let digest = authority::object_identity_key(tenant, ObjectKind::Relationship, id)?;
        let Some(ordinal) = self.contradiction_history.get(&(digest, from)) else {
            return Ok(None);
        };
        let relation = self
            .contradiction_versions
            .get(*ordinal)
            .ok_or_else(|| corrupt_message("contradiction history directory ordinal is invalid"))?;
        if relation.tenant_id != tenant || relation.id != id || relation.system_from != from {
            return Err(corrupt_message(
                "contradiction history directory identity is inconsistent",
            ));
        }
        Ok(Some(relation))
    }
}
