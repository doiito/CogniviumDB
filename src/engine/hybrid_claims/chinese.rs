//! Bounded, per-request phrase expansion and optional authority literal gate.
use super::*;
use cognivium_common::StableError;
use cognivium_index_api::{Analyzer, ELIGIBILITY_BATCH_SIZE};

const MAX_TERMS: usize = 2048;
const MAX_BYTES: usize = 16384;

fn fold(s: &str) -> String {
    s.chars()
        .map(|c| {
            let c = match c {
                '！'..='～' => char::from_u32(c as u32 - 0xfee0).unwrap_or(c),
                '　' => ' ',
                _ => c,
            };
            c.to_ascii_lowercase()
        })
        .collect()
}

fn identifier(c: char) -> bool {
    c.is_ascii_alphanumeric() || matches!(c, '_' | '-')
}

fn contains(text: &str, needle: &str) -> bool {
    let left = needle.starts_with(identifier);
    let right = needle.ends_with(identifier);
    text.match_indices(needle).any(|(i, _)| {
        (!left || !text[..i].ends_with(identifier))
            && (!right || !text[i + needle.len()..].starts_with(identifier))
    })
}

fn valid_phrase(s: &str) -> bool {
    s.len() <= 256 && !s.trim().is_empty() && !s.chars().any(char::is_control)
}

pub(super) fn terms(
    input: &HybridText,
    maximum: usize,
    budget: &mut ResourceBudget,
) -> Result<Vec<String>> {
    let cap = maximum.min(MAX_BYTES);
    let terms = match input {
        HybridText::Terms(terms) => {
            if terms.len() > MAX_TERMS
                || terms
                    .iter()
                    .try_fold(0usize, |n, t| n.checked_add(t.len()))
                    .is_none_or(|n| n > cap)
            {
                return Err(invalid());
            }
            budget
                .consume_candidates(terms.len())
                .map_err(candidate_error)?;
            terms.clone()
        }
        HybridText::Chinese { text, aliases } => {
            if text.len() > cap.min(4096) || text.trim().is_empty() || aliases.len() > 32 {
                return Err(invalid());
            }
            let normalized = fold(text);
            let mut parts = BTreeSet::from([text.to_owned(), normalized.clone()]);
            let mut bytes: usize = parts.iter().map(String::len).sum();
            for group in aliases {
                if !(2..=8).contains(&group.len()) || group.iter().any(|s| !valid_phrase(s)) {
                    return Err(invalid());
                }
                budget
                    .consume_candidates(group.len())
                    .map_err(candidate_error)?;
                if group
                    .iter()
                    .any(|alias| contains(&normalized, &fold(alias)))
                {
                    for part in group {
                        for value in [part.clone(), fold(part)] {
                            let len = value.len();
                            if parts.insert(value) {
                                bytes += len;
                            }
                            if bytes > cap {
                                return Err(invalid());
                            }
                        }
                    }
                }
            }
            if bytes > cap {
                return Err(invalid());
            }
            let analyzer = UnicodeAnalyzer::new(
                ProviderId::parse("builtin.analyzer.unicode").map_err(candidate_error)?,
                cognivium_analyzer_unicode::DEFAULT_LIMITS,
            )
            .map_err(candidate_error)?;
            let mut result = BTreeSet::new();
            for part in parts {
                let tokens = analyzer.analyze(&part).map_err(candidate_error)?;
                budget
                    .consume_candidates(tokens.len())
                    .map_err(candidate_error)?;
                result.extend(tokens.into_iter().map(|t| t.term));
                if result.len() > MAX_TERMS {
                    return Err(invalid());
                }
            }
            result.into_iter().collect()
        }
    };
    if terms.is_empty()
        || terms.iter().any(|t| t.len() > 4096 || t.trim().is_empty())
        || terms.iter().map(String::len).sum::<usize>() > cap
    {
        return Err(invalid());
    }
    Ok(terms)
}

// A single tenant, snapshot, valid time and set of phrases for one Sources::run.
// Keep neither authorization decisions nor decoded text on the frozen handle.
struct AuthorityCache {
    decisions: BTreeMap<ResourceId, bool>,
    remaining: usize,
    _memory: QueryResultLease,
}

impl AuthorityCache {
    fn new(db: &Database, budget: &ResourceBudget) -> Result<Self> {
        // Cover the root and split nodes even for a small map. Charge for
        // each owned key, the entry, unused node slots and allocator overhead.
        let remaining = budget.remaining_candidates().min(1024) * 256;
        Ok(Self {
            decisions: BTreeMap::new(),
            remaining,
            _memory: db.query_result_memory.retain_bytes(4096 + remaining)?,
        })
    }
    fn remember(&mut self, id: &ResourceId, allowed: bool) {
        let cost = id.allocation_bytes().saturating_add(256);
        if let Some(left) = self.remaining.checked_sub(cost) {
            self.remaining = left;
            self.decisions.insert(id.clone(), allowed);
        }
    }
}

struct BatchScratch {
    max_payload: usize,
    _memory: QueryResultLease,
}

impl BatchScratch {
    fn try_new(db: &Database) -> Result<Option<Self>> {
        // Keep room for per-row decode, analysis and other queries. The storage
        // preflight charges both unique and returned payloads before reading.
        const FIXED: usize = ELIGIBILITY_BATCH_SIZE * (4096 + 1024);
        let pool = db.query_result_memory.snapshot().memory;
        let allowance = pool.limit.saturating_sub(pool.used) / 8;
        let max_payload = (allowance.saturating_sub(FIXED) / 2).min(1024 * 1024);
        if max_payload == 0 {
            return Ok(None);
        }
        match db.query_result_memory.retain_bytes(FIXED + 2 * max_payload) {
            Ok(memory) => Ok(Some(Self {
                max_payload,
                _memory: memory,
            })),
            Err(Error::Backpressure { code, .. }) if code == "QUERY_RESULT_MEMORY" => Ok(None),
            Err(e) => Err(e),
        }
    }
}

pub(super) struct Eligibility<'a, 'b> {
    db: &'a Database,
    tenant: &'a TenantId,
    authority: Option<&'a authority::LocalAuthoritySnapshot>,
    business: Option<&'b mut dyn CandidateEligibility>,
    gate: Gate<'a>,
    row_work: usize,
    phrases: Vec<String>,
    cache: Option<AuthorityCache>,
    scratch: Option<BatchScratch>,
    pub(super) stats: HybridAuthorityStats,
}
impl<'a, 'b> Eligibility<'a, 'b> {
    pub(super) fn new(
        db: &'a Database,
        tenant: &'a TenantId,
        authority: Option<&'a authority::LocalAuthoritySnapshot>,
        filters: Filters<'a, 'b>,
        phrases: &[String],
        shared: bool,
        budget: &mut ResourceBudget,
    ) -> Result<Self> {
        let Filters { gate, business } = filters;
        let row_work = gate.authority_work() + phrases.len();
        if phrases.len() > 8
            || phrases.iter().any(|s| !valid_phrase(s))
            || (row_work != 0 && authority.is_none())
        {
            return Err(invalid());
        }
        budget
            .consume_candidates(row_work)
            .map_err(candidate_error)?;
        let cache = (shared && row_work != 0)
            .then(|| AuthorityCache::new(db, budget))
            .transpose()?;
        let scratch = if row_work != 0 && business.is_none() {
            BatchScratch::try_new(db)?
        } else {
            None
        };
        Ok(Self {
            db,
            tenant,
            authority,
            business,
            gate,
            row_work,
            scratch,
            stats: HybridAuthorityStats::default(),
            phrases: phrases.iter().map(|s| fold(s)).collect(),
            cache,
        })
    }

    pub(super) fn as_filter(&mut self) -> Option<&mut dyn CandidateEligibility> {
        if self.phrases.is_empty() && self.business.is_none() && matches!(self.gate, Gate::None) {
            None
        } else {
            Some(self)
        }
    }
}

impl CandidateEligibility for Eligibility<'_, '_> {
    fn supports_batch(&self) -> bool {
        self.scratch.is_some()
    }

    fn allows_batch(
        &mut self,
        tenant: &TenantId,
        ids: &[&ResourceId],
        budget: &mut ResourceBudget,
    ) -> cognivium_common::Result<u32> {
        if !self.supports_batch() || ids.is_empty() || ids.len() > ELIGIBILITY_BATCH_SIZE {
            return Err(StableError::new(
                "INVALID_CANDIDATE_BATCH",
                "invalid authority batch",
            ));
        }
        self.check_tenant(tenant)?;
        self.authority_mask(ids, budget)
    }

    fn allows(
        &mut self,
        tenant: &TenantId,
        id: &ResourceId,
        budget: &mut ResourceBudget,
    ) -> cognivium_common::Result<bool> {
        self.check_tenant(tenant)?;
        if let Some(business) = &mut self.business
            && !business.allows(tenant, id, budget)?
        {
            return Ok(false);
        }
        if self.row_work == 0 {
            if let Gate::Prepared(bitmap) = self.gate {
                budget.consume_candidates(1)?;
                return Ok(self.member(bitmap, id));
            }
            return Ok(true);
        }
        self.authority_mask(&[id], budget).map(|mask| mask == 1)
    }
}

impl Eligibility<'_, '_> {
    fn member(&mut self, bitmap: &PreparedHybridFilter<'_>, id: &ResourceId) -> bool {
        self.stats.bitmap_checks += 1;
        let present = bitmap.allows(id);
        self.stats.bitmap_rejections += usize::from(!present);
        present
    }

    fn check_tenant(&self, tenant: &TenantId) -> cognivium_common::Result<()> {
        if self.tenant != tenant {
            return Err(StableError::new(
                "TENANT_MISMATCH",
                "candidate tenant mismatch",
            ));
        }
        Ok(())
    }

    fn authority_mask(
        &mut self,
        ids: &[&ResourceId],
        budget: &mut ResourceBudget,
    ) -> cognivium_common::Result<u32> {
        budget.consume_candidates(ids.len())?;
        let mut mask = 0;
        let mut pending = [ids[0]; ELIGIBILITY_BATCH_SIZE];
        let mut bits = [0u32; ELIGIBILITY_BATCH_SIZE];
        let mut n = 0;
        for (i, &id) in ids.iter().enumerate() {
            if let Gate::Prepared(bitmap) = self.gate {
                if !self.member(bitmap, id) {
                    continue;
                }
                budget.consume_candidates(1)?;
            }
            let bit = 1u32 << i;
            if let Some(&allowed) = self
                .cache
                .as_ref()
                .and_then(|cache| cache.decisions.get(id))
            {
                self.stats.cache_hits += 1;
                if allowed {
                    mask |= bit;
                }
            } else if let Some(j) = pending[..n].iter().position(|&previous| previous == id) {
                bits[j] |= bit;
            } else {
                pending[n] = id;
                bits[n] = bit;
                n += 1;
            }
        }
        if n != 0 {
            budget.ensure_candidates(n * self.row_work)?;
            mask |= self.read_candidates(&pending[..n], &bits[..n], budget)?;
        }
        budget.check_deadline()?;
        Ok(mask)
    }

    fn read_candidates(
        &mut self,
        ids: &[&ResourceId],
        bits: &[u32],
        budget: &mut ResourceBudget,
    ) -> cognivium_common::Result<u32> {
        let failure = || {
            StableError::new(
                "AUTHORITY_LOOKUP_FAILED",
                "cannot validate candidate authority",
            )
        };
        let authority = self.authority.ok_or_else(failure)?;
        let tenant = self.tenant.as_str();
        let deadline = budget.deadline();
        budget.ensure_io(1)?;
        let rows = if ids.len() == 1 {
            authority
                .claim_point_rows(tenant, &[ids[0].as_str().to_owned()], deadline)
                .map_err(authority_error)?
        } else {
            let maximum = self
                .scratch
                .as_ref()
                .ok_or_else(failure)?
                .max_payload
                .min(budget.remaining_io_bytes() as usize);
            let Some(rows) = authority
                .try_candidate_rows(tenant, ids, maximum, deadline)
                .map_err(authority_error)?
            else {
                self.stats.batch_splits += 1;
                let mid = ids.len() / 2;
                let first = self.read_candidates(&ids[..mid], &bits[..mid], budget)?;
                return Ok(first | self.read_candidates(&ids[mid..], &bits[mid..], budget)?);
            };
            rows
        };
        if rows.len() != ids.len() {
            return Err(failure());
        }
        self.stats.point_batches += 1;
        self.stats.point_rows += rows.len();
        let mut mask = 0;
        for ((&id, &bit), row) in ids.iter().zip(bits).zip(rows) {
            let row = row.ok_or_else(failure)?;
            budget.consume_io(row.payload.len() as u64)?;
            self.stats.payload_bytes += row.payload.len() as u64;
            let _lease = self
                .db
                .query_result_memory
                .retain_encoded_payload(row.payload.len())
                .map_err(authority_error)?;
            let claim = authority
                .decode_claim_point(&row, tenant, id.as_str(), deadline)
                .map_err(authority_error)?;
            budget.consume_candidates(self.row_work)?;
            let allowed = self.gate.matches(&claim)
                && (self.phrases.is_empty() || {
                    let text = fold(&claim.text);
                    self.phrases.iter().all(|p| contains(&text, p))
                });
            budget.check_deadline()?;
            if let Some(cache) = &mut self.cache {
                cache.remember(id, allowed);
            }
            if allowed {
                mask |= bit;
            }
        }
        Ok(mask)
    }
}

fn authority_error(e: Error) -> StableError {
    match e {
        Error::DeadlineExceeded => {
            StableError::new("DEADLINE_EXCEEDED", "authority deadline exceeded")
        }
        Error::Backpressure { code, .. } => StableError::new(code, "authority admission failed"),
        _ => StableError::new("AUTHORITY_LOOKUP_FAILED", "candidate authority read failed"),
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn identifiers_are_whole_and_full_width_equivalent() {
        for (text, needle, ok) in [
            ("罚款５０００元", "500", false),
            ("罚款５００元", "500", true),
            ("合同 DEMO-2101-0012", "demo-2101-0012", true),
            ("合同 DEMO-2101-0012", "demo-2101-001", false),
            ("案号（2101）燚0000民初101号", "(2101)燚0000民初101号", true),
            ("示例甲资料服务站", "示例乙资料服务站", false),
        ] {
            assert_eq!(contains(&fold(text), &fold(needle)), ok);
        }
    }
    #[test]
    fn traditional_and_terminology_expansion_is_bounded_and_non_recursive() {
        let input = HybridText::Chinese {
            text: "車輛維修費用 BGE-M3".into(),
            aliases: vec![
                vec!["車輛維修".into(), "车辆修理".into()],
                vec!["车辆修理".into(), "汽车保养".into()],
                vec!["BGE-M3".into(), "语义向量".into()],
            ],
        };
        let mut budget = ResourceBudget::new(1000, 0, Deadline::after(Duration::from_secs(1)));
        let values = terms(&input, 4096, &mut budget).unwrap();
        for term in ["車輛", "车辆", "修理", "bge-m3", "向量"] {
            assert!(values.iter().any(|s| s == term));
        }
        assert!(!values.iter().any(|s| s == "保养"));
        assert!(terms(&input, 10, &mut budget).is_err());
        assert!(
            terms(
                &input,
                4096,
                &mut ResourceBudget::new(1, 0, budget.deadline())
            )
            .is_err()
        );
    }
}
