//! Bind ranked sources to the same authority snapshot, byte balance and pool.
use super::*;
use crate::model::Claim;
use cognivium_storage_api::TypeScanOptions;
use ranking_memory::RankingMemory;

pub(super) struct Sources<'a> {
    pub(super) claims: AdmittedSources<(Claim, usize)>,
    pub(super) ranking: RankingMemory,
    pub(super) reader: &'a RetrievalAuthority<'a>,
    pub(super) tenant: &'a str,
    pub(super) valid_time: i64,
    pub(super) options: &'a TypeScanOptions,
    pub(super) limit: usize,
}

impl retrieval::ClaimSource for Sources<'_> {
    fn memory(&self) -> &SharedMemoryBudget {
        self.reader.memory
    }

    fn visible(&self) -> Vec<&Claim> {
        self.claims.values().map(|(claim, _)| claim).collect()
    }

    fn load(&mut self, keys: Option<&[String]>) -> Result<bool> {
        let memory = self.reader.memory;
        if keys.is_none() && self.claims.values().next().is_some() {
            // A graph fallback replaces partial rows. Drop their payloads
            // before their fees, without restoring work already consumed.
            self.claims = AdmittedSources::new(memory)?;
            self.ranking = RankingMemory::new(memory, self.limit)?;
        }
        let mut admit = |claim, owner| {
            let mut owned = (claim, owner);
            let extra = self.ranking.retain(&owned.0, &mut owned.1)?;
            self.claims.push((owned.0, extra), owned.1)?;
            Ok(true)
        };
        let authority = self.reader.authority;
        if let Some(ids) = keys {
            self.reader.probe("before_claim_keys");
            let supported = authority.visit_current_claim_keys(
                self.tenant,
                ids,
                self.valid_time,
                self.options,
                memory,
                &mut admit,
            )?;
            self.reader.probe("claim_keys_complete");
            return Ok(supported);
        }
        self.reader.probe("before_claims");
        authority.visit_retrieval_claims(
            self.tenant,
            self.valid_time,
            self.options,
            memory,
            &mut admit,
        )?;
        self.reader.probe("claims_complete");
        Ok(true)
    }
}
