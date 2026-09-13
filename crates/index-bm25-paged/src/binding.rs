use cognivium_common::{Result, StableError};

use crate::format::DirectoryEntry;

/// Constant-memory, order-independent summary used to prove that the
/// digest-ordered directory and physically ordered data file describe the
/// same logical entries.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct EntryBinding {
    count: u64,
    sum_one: [u64; 4],
    sum_two: [u64; 4],
    xor: [u64; 4],
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct PostingBinding {
    count: u64,
    sum_one: [u64; 4],
    sum_two: [u64; 4],
    xor: [u64; 4],
}

impl EntryBinding {
    pub(crate) const fn new() -> Self {
        Self {
            count: 0,
            sum_one: [0; 4],
            sum_two: [0; 4],
            xor: [0; 4],
        }
    }

    pub(crate) fn push(&mut self, entry: &DirectoryEntry) -> Result<()> {
        let canonical = canonical_entry(entry)?;
        let one = digest_words(b"cognivium.fulltext.binding.v1.one", &canonical);
        let two = digest_words(b"cognivium.fulltext.binding.v1.two", &canonical);
        add_words(&mut self.sum_one, one);
        add_words(&mut self.sum_two, two);
        for (target, value) in self.xor.iter_mut().zip(one) {
            *target ^= value;
        }
        self.count = self
            .count
            .checked_add(1)
            .ok_or_else(|| corrupt("entry binding count overflows"))?;
        Ok(())
    }

    pub(crate) const fn count(&self) -> u64 {
        self.count
    }
}

impl PostingBinding {
    pub(crate) const fn new() -> Self {
        Self {
            count: 0,
            sum_one: [0; 4],
            sum_two: [0; 4],
            xor: [0; 4],
        }
    }

    pub(crate) fn push(
        &mut self,
        tenant: &str,
        term: &str,
        document: &str,
        source_commit: u64,
        document_length: u32,
    ) -> Result<()> {
        let mut canonical = Vec::with_capacity(
            tenant
                .len()
                .saturating_add(term.len())
                .saturating_add(document.len())
                .saturating_add(32),
        );
        put_string(&mut canonical, tenant)?;
        put_string(&mut canonical, term)?;
        put_string(&mut canonical, document)?;
        canonical.extend_from_slice(&source_commit.to_le_bytes());
        canonical.extend_from_slice(&document_length.to_le_bytes());
        let one = digest_words(b"cognivium.fulltext.relation.v1.one", &canonical);
        let two = digest_words(b"cognivium.fulltext.relation.v1.two", &canonical);
        add_words(&mut self.sum_one, one);
        add_words(&mut self.sum_two, two);
        for (target, value) in self.xor.iter_mut().zip(one) {
            *target ^= value;
        }
        self.count = self
            .count
            .checked_add(1)
            .ok_or_else(|| corrupt("posting binding count overflows"))?;
        Ok(())
    }
}

fn canonical_entry(entry: &DirectoryEntry) -> Result<Vec<u8>> {
    let tenant_bytes = u32::try_from(entry.key.tenant.len())
        .map_err(|_| corrupt("binding tenant length exceeds u32"))?;
    let value_bytes = u32::try_from(entry.key.value.len())
        .map_err(|_| corrupt("binding value length exceeds u32"))?;
    let mut bytes = Vec::with_capacity(
        1_usize
            .saturating_add(4 * 2)
            .saturating_add(entry.key.tenant.len())
            .saturating_add(entry.key.value.len())
            .saturating_add(8 * 5)
            .saturating_add(4),
    );
    bytes.push(entry.key.kind as u8);
    bytes.extend_from_slice(&tenant_bytes.to_le_bytes());
    bytes.extend_from_slice(entry.key.tenant.as_bytes());
    bytes.extend_from_slice(&value_bytes.to_le_bytes());
    bytes.extend_from_slice(entry.key.value.as_bytes());
    bytes.extend_from_slice(&entry.data_start.to_le_bytes());
    bytes.extend_from_slice(&entry.data_end.to_le_bytes());
    bytes.extend_from_slice(&entry.page_count.to_le_bytes());
    bytes.extend_from_slice(&entry.record_count.to_le_bytes());
    bytes.extend_from_slice(&entry.auxiliary_one.to_le_bytes());
    bytes.extend_from_slice(&entry.auxiliary_two.to_le_bytes());
    Ok(bytes)
}

fn put_string(output: &mut Vec<u8>, value: &str) -> Result<()> {
    let bytes =
        u32::try_from(value.len()).map_err(|_| corrupt("binding string length exceeds u32"))?;
    output.extend_from_slice(&bytes.to_le_bytes());
    output.extend_from_slice(value.as_bytes());
    Ok(())
}

fn digest_words(domain: &[u8], canonical: &[u8]) -> [u64; 4] {
    let mut hasher = blake3::Hasher::new();
    hasher.update(domain);
    hasher.update(canonical);
    let digest = hasher.finalize();
    let bytes = digest.as_bytes();
    std::array::from_fn(|index| {
        u64::from_le_bytes(bytes[index * 8..index * 8 + 8].try_into().expect("word"))
    })
}

fn add_words(target: &mut [u64; 4], value: [u64; 4]) {
    let mut carry = false;
    for (target, value) in target.iter_mut().zip(value) {
        let (sum, first_carry) = target.overflowing_add(value);
        let (sum, second_carry) = sum.overflowing_add(u64::from(carry));
        *target = sum;
        carry = first_carry || second_carry;
    }
}

fn corrupt(message: impl Into<String>) -> StableError {
    StableError::new("PAGED_FULLTEXT_CORRUPT", message)
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::format::EntryKey;

    fn entry(tenant: &str, value: &str, start: u64) -> DirectoryEntry {
        DirectoryEntry {
            key: EntryKey::term(tenant, value),
            data_start: start,
            data_end: start + 10,
            page_count: 1,
            record_count: 2,
            auxiliary_one: 2,
            auxiliary_two: 3,
        }
    }

    #[test]
    fn binding_is_order_independent_and_field_sensitive() {
        let one = entry("a", "one", 96);
        let two = entry("b", "two", 106);
        let mut forward = EntryBinding::new();
        forward.push(&one).unwrap();
        forward.push(&two).unwrap();
        assert_eq!(
            forward,
            EntryBinding {
                count: 2,
                sum_one: [
                    17_425_162_584_141_491_636,
                    5_625_836_177_398_028_065,
                    10_829_632_556_158_745_070,
                    11_946_303_728_384_268_783,
                ],
                sum_two: [
                    126_247_788_542_740_301,
                    8_224_243_060_106_319_777,
                    987_829_529_824_085_916,
                    17_950_534_211_292_264_200,
                ],
                xor: [
                    10_160_222_926_900_396_458,
                    12_505_645_148_132_190_365,
                    442_877_298_997_261_805,
                    123_202_418_333_391_304,
                ],
            }
        );
        let mut reverse = EntryBinding::new();
        reverse.push(&two).unwrap();
        reverse.push(&one).unwrap();
        assert_eq!(forward, reverse);

        let mut changed = two.clone();
        changed.auxiliary_two += 1;
        let mut different = EntryBinding::new();
        different.push(&one).unwrap();
        different.push(&changed).unwrap();
        assert_ne!(forward, different);
    }

    #[test]
    fn duplicate_entries_do_not_cancel() {
        let value = entry("a", "one", 96);
        let mut once = EntryBinding::new();
        once.push(&value).unwrap();
        let mut twice = once.clone();
        twice.push(&value).unwrap();
        assert_ne!(once, twice);
        assert_eq!(twice.count(), 2);
    }
}
