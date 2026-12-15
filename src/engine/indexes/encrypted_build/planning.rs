//! Admit the actual config clone separately from its serialized Vec buffer.
use std::{io, mem::size_of};

use cognivium_common::{MemoryReservation, SharedMemoryBudget};
use serde_json::Value;

use super::*;
use crate::engine::indexes::generation_metadata::{add, allocation, mul, string};

pub(super) fn reserve(
    memory: &SharedMemoryBudget,
    request: &IndexBuildRequest,
) -> Result<MemoryReservation> {
    let mut bytes = add(allocation(size_of::<EncryptedExternalBuildSpec>())?, 4096)?;
    for text in [&request.index_id, &request.provider] {
        bytes = add(bytes, mul(string(text)?, 4)?)?;
    }
    bytes = add(bytes, cloned_json_heap(&request.config)?)?;
    let mut encoded = EncodedLength(0);
    serde_json::to_writer(&mut encoded, &request.config)?;
    // Graph analytics can insert two small object entries and one u64. The
    // fixed header admits their heap; this bound admits the resulting Vec.
    bytes = add(bytes, allocation(add(encoded.0, 256)?)?)?;
    memory.reserve(bytes).map_err(index_error)
}

fn cloned_json_heap(value: &Value) -> Result<usize> {
    match value {
        Value::Null | Value::Bool(_) | Value::Number(_) => Ok(0),
        Value::String(text) => string(text),
        Value::Array(values) => values.iter().try_fold(
            allocation(mul(values.len(), size_of::<Value>())?)?,
            |bytes, value| add(bytes, cloned_json_heap(value)?),
        ),
        Value::Object(values) => values.iter().try_fold(0, |bytes, (key, value)| {
            // A clone can allocate partially occupied BTree nodes.
            let node = add(512 + size_of::<String>() + size_of::<Value>(), string(key)?)?;
            add(bytes, add(node, cloned_json_heap(value)?)?)
        }),
    }
}

struct EncodedLength(usize);
impl io::Write for EncodedLength {
    fn write(&mut self, bytes: &[u8]) -> io::Result<usize> {
        self.0 = self
            .0
            .checked_add(bytes.len())
            .ok_or_else(|| io::Error::other("encrypted build config buffer length overflows"))?;
        Ok(bytes.len())
    }
    fn flush(&mut self) -> io::Result<()> {
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn actual_config_clone_and_buffer_share_original_exact_short_and_parent_budget() {
        let request = IndexBuildRequest {
            index_id: "claim-fulltext".into(),
            provider: "builtin.bm25.paged".into(),
            config: serde_json::json!({"padding": "\"密文\\".repeat(16384), "nested": [{"k": [true, 2, null]}]}),
        };
        let parent = SharedMemoryBudget::new(8 * 1024 * 1024);
        let fee = reserve(&parent, &request).unwrap();
        let charge = parent.usage().used;
        assert!(charge > serde_json::to_vec(&request.config).unwrap().len());
        let actual_clone = request.config.clone();
        assert_eq!(actual_clone, request.config);
        drop(actual_clone);
        drop(fee);
        assert_eq!(parent.usage().used, 0);
        let exact = parent.child(charge);
        let fee = reserve(&exact, &request).unwrap();
        assert_eq!(exact.usage().used, charge);
        drop(fee);
        let short = parent.child(charge - 1);
        assert!(
            matches!(reserve(&short, &request), Err(Error::Backpressure { ref code, .. }) if code == "MEMORY_BUDGET_EXCEEDED")
        );
        assert_eq!(short.usage().used, 0);
        let pressure = parent.reserve(parent.usage().limit - charge + 1).unwrap();
        assert!(reserve(&exact, &request).is_err());
        assert_eq!(exact.usage().used, 0);
        drop(pressure);
        assert!(
            std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
                let _fee = reserve(&exact, &request).unwrap();
                panic!("unwind with original build planning fee");
            }))
            .is_err()
        );
        assert_eq!(parent.usage().used, 0);
    }
}
