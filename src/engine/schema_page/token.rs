use base64::{Engine as _, engine::general_purpose::URL_SAFE_NO_PAD};
use cognivium_common::{MemoryReservation, SharedMemoryBudget};
use uuid::Uuid;

use super::{PageKey, SchemaKind};
use crate::model::MAX_SCHEMA_PAGE_CONTINUATION_BYTES;
use crate::{Error, Result};

const TOKEN_VERSION: u8 = 1;
const MAC_BYTES: usize = 32;
const FIXED_PAYLOAD_BYTES: usize = 1 + 1 + 16 + 8 + 2 + 4 + 8 + 2 + 8 + 2;
const SCRATCH_POLICY_BYTES: usize = 256;

pub(in crate::engine) struct SchemaPageSigner {
    epoch: [u8; 16],
    key: [u8; 32],
}

impl Default for SchemaPageSigner {
    fn default() -> Self {
        let mut key = [0; 32];
        key[..16].copy_from_slice(Uuid::new_v4().as_bytes());
        key[16..].copy_from_slice(Uuid::new_v4().as_bytes());
        Self {
            epoch: Uuid::new_v4().into_bytes(),
            key,
        }
    }
}

impl std::fmt::Debug for SchemaPageSigner {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        formatter.write_str("SchemaPageSigner { secrets: redacted }")
    }
}

#[derive(Debug)]
pub(super) struct TokenPosition {
    pub(super) kind: SchemaKind,
    pub(super) revision: u64,
    pub(super) limit: usize,
    pub(super) maximum_output_bytes: usize,
    pub(super) upper: PageKey,
    pub(super) after: PageKey,
}

impl SchemaPageSigner {
    pub(super) fn encoded_len(upper: &PageKey, after: &PageKey) -> Result<usize> {
        let binary = binary_len(upper, after)?;
        binary
            .checked_mul(4)
            .and_then(|bytes| bytes.checked_add(2))
            .map(|bytes| bytes / 3)
            .filter(|bytes| *bytes <= MAX_SCHEMA_PAGE_CONTINUATION_BYTES)
            .ok_or_else(token_error)
    }

    pub(super) fn encode(
        &self,
        position: &TokenPosition,
        tenant: &str,
        scope: &[u8; 32],
        memory: &SharedMemoryBudget,
    ) -> Result<String> {
        validate_position(position)?;
        let binary_len = binary_len(&position.upper, &position.after)?;
        let encoded_len = Self::encoded_len(&position.upper, &position.after)?;
        let _scratch = scratch(memory, binary_len, encoded_len)?;
        let mut binary = Vec::new();
        binary
            .try_reserve_exact(binary_len)
            .map_err(|_| token_memory_error("schema continuation payload allocation failed"))?;
        binary.push(TOKEN_VERSION);
        binary.push(position.kind as u8);
        binary.extend_from_slice(&self.epoch);
        binary.extend_from_slice(&position.revision.to_be_bytes());
        binary.extend_from_slice(
            &u16::try_from(position.limit)
                .map_err(|_| token_error())?
                .to_be_bytes(),
        );
        binary.extend_from_slice(
            &u32::try_from(position.maximum_output_bytes)
                .map_err(|_| token_error())?
                .to_be_bytes(),
        );
        push_key(&mut binary, &position.upper)?;
        push_key(&mut binary, &position.after)?;
        let authentication = self.authenticate(&binary, tenant, scope);
        binary.extend_from_slice(authentication.as_bytes());
        if binary.len() != binary_len {
            return Err(token_contract_error(
                "schema continuation payload length changed",
            ));
        }
        validate_capacity(
            binary.capacity(),
            binary_len,
            "schema continuation payload capacity exceeded its admitted upper bound",
        )?;
        let mut token = String::new();
        token
            .try_reserve_exact(encoded_len)
            .map_err(|_| token_memory_error("schema continuation encoding allocation failed"))?;
        URL_SAFE_NO_PAD.encode_string(&binary, &mut token);
        if token.len() != encoded_len {
            return Err(token_contract_error(
                "schema continuation encoding length changed",
            ));
        }
        validate_capacity(
            token.capacity(),
            encoded_len,
            "schema continuation encoding capacity exceeded its admitted upper bound",
        )?;
        Ok(token)
    }

    pub(super) fn decode(
        &self,
        token: &str,
        tenant: &str,
        scope: &[u8; 32],
        memory: &SharedMemoryBudget,
    ) -> Result<TokenPosition> {
        if token.is_empty() || token.len() > MAX_SCHEMA_PAGE_CONTINUATION_BYTES || !token.is_ascii()
        {
            return Err(token_error());
        }
        let _scratch = scratch(memory, token.len(), token.len())?;
        let mut binary = Vec::new();
        binary
            .try_reserve_exact(token.len())
            .map_err(|_| token_memory_error("schema continuation decode allocation failed"))?;
        binary.resize(token.len(), 0);
        let decoded = URL_SAFE_NO_PAD
            .decode_slice(token.as_bytes(), &mut binary)
            .map_err(|_| token_error())?;
        binary.truncate(decoded);
        validate_capacity(
            binary.capacity(),
            token.len(),
            "schema continuation decode capacity exceeded its admitted upper bound",
        )?;
        if binary.len() < FIXED_PAYLOAD_BYTES + MAC_BYTES {
            return Err(token_error());
        }
        let mut canonical = Vec::new();
        canonical
            .try_reserve_exact(token.len())
            .map_err(|_| token_memory_error("schema continuation canonical allocation failed"))?;
        canonical.resize(token.len(), 0);
        let canonical_len = URL_SAFE_NO_PAD
            .encode_slice(&binary, &mut canonical)
            .map_err(|_| token_error())?;
        validate_capacity(
            canonical.capacity(),
            token.len(),
            "schema continuation canonical capacity exceeded its admitted upper bound",
        )?;
        if canonical_len != token.len() || canonical[..canonical_len] != *token.as_bytes() {
            return Err(token_error());
        }
        drop(canonical);
        let payload_len = binary.len() - MAC_BYTES;
        let (payload, authentication) = binary.split_at(payload_len);
        let authentication: [u8; MAC_BYTES] =
            authentication.try_into().map_err(|_| token_error())?;
        if blake3::Hash::from_bytes(authentication) != self.authenticate(payload, tenant, scope) {
            return Err(token_error());
        }
        let mut reader = Reader::new(payload);
        if reader.byte()? != TOKEN_VERSION {
            return Err(token_error());
        }
        let kind = SchemaKind::from_byte(reader.byte()?).ok_or_else(token_error)?;
        let epoch = reader.array::<16>()?;
        if epoch != self.epoch {
            return Err(token_error());
        }
        let revision = reader.u64()?;
        let limit = usize::from(reader.u16()?);
        let maximum_output_bytes = usize::try_from(reader.u32()?).map_err(|_| token_error())?;
        let upper = reader.key()?;
        let after = reader.key()?;
        if !reader.complete() {
            return Err(token_error());
        }
        let position = TokenPosition {
            kind,
            revision,
            limit,
            maximum_output_bytes,
            upper,
            after,
        };
        validate_position(&position)?;
        Ok(position)
    }

    fn authenticate(&self, payload: &[u8], tenant: &str, scope: &[u8; 32]) -> blake3::Hash {
        let mut hasher = blake3::Hasher::new_keyed(&self.key);
        hasher.update(b"cognivium-schema-page-continuation-v1\0");
        hasher.update(payload);
        hasher.update(&(tenant.len() as u64).to_be_bytes());
        hasher.update(tenant.as_bytes());
        hasher.update(scope);
        hasher.finalize()
    }
}

fn validate_position(position: &TokenPosition) -> Result<()> {
    if position.revision == 0
        || !(1..=crate::model::MAX_SCHEMA_PAGE_ROWS).contains(&position.limit)
        || !(2 * 1024..=crate::model::MAX_SCHEMA_PAGE_OUTPUT_BYTES)
            .contains(&position.maximum_output_bytes)
        || position.after >= position.upper
        || position.upper.id.is_empty()
        || position.after.id.is_empty()
        || position.upper.id.len() > 1024
        || position.after.id.len() > 1024
        || (position.kind == SchemaKind::Context
            && (position.upper.generation != 0 || position.after.generation != 0))
        || (position.kind != SchemaKind::Context
            && (position.upper.generation == 0 || position.after.generation == 0))
    {
        return Err(token_error());
    }
    Ok(())
}

fn binary_len(upper: &PageKey, after: &PageKey) -> Result<usize> {
    FIXED_PAYLOAD_BYTES
        .checked_add(upper.id.len())
        .and_then(|bytes| bytes.checked_add(after.id.len()))
        .and_then(|bytes| bytes.checked_add(MAC_BYTES))
        .ok_or_else(token_error)
}

fn push_key(bytes: &mut Vec<u8>, key: &PageKey) -> Result<()> {
    bytes.extend_from_slice(&key.generation.to_be_bytes());
    bytes.extend_from_slice(
        &u16::try_from(key.id.len())
            .map_err(|_| token_error())?
            .to_be_bytes(),
    );
    bytes.extend_from_slice(key.id.as_bytes());
    Ok(())
}

fn scratch(
    memory: &SharedMemoryBudget,
    binary_bytes: usize,
    encoded_bytes: usize,
) -> Result<MemoryReservation> {
    let bytes = binary_bytes
        .checked_mul(2)
        .and_then(|bytes| bytes.checked_add(encoded_bytes.checked_mul(2)?))
        .and_then(|bytes| bytes.checked_add(SCRATCH_POLICY_BYTES))
        .ok_or_else(|| token_memory_error("schema continuation scratch size overflows"))?;
    memory
        .reserve(bytes)
        .map_err(|error| token_memory_error(&error.message))
}

fn validate_capacity(capacity: usize, admitted: usize, reason: &str) -> Result<()> {
    let upper = admitted
        .checked_mul(2)
        .ok_or_else(|| token_memory_error("schema continuation capacity size overflows"))?;
    if capacity > upper {
        return Err(token_contract_error(reason));
    }
    Ok(())
}

struct Reader<'a> {
    bytes: &'a [u8],
    position: usize,
}

impl<'a> Reader<'a> {
    fn new(bytes: &'a [u8]) -> Self {
        Self { bytes, position: 0 }
    }

    fn take(&mut self, count: usize) -> Result<&'a [u8]> {
        let end = self.position.checked_add(count).ok_or_else(token_error)?;
        let value = self.bytes.get(self.position..end).ok_or_else(token_error)?;
        self.position = end;
        Ok(value)
    }

    fn byte(&mut self) -> Result<u8> {
        Ok(self.take(1)?[0])
    }

    fn array<const N: usize>(&mut self) -> Result<[u8; N]> {
        self.take(N)?.try_into().map_err(|_| token_error())
    }

    fn u16(&mut self) -> Result<u16> {
        Ok(u16::from_be_bytes(self.array()?))
    }

    fn u32(&mut self) -> Result<u32> {
        Ok(u32::from_be_bytes(self.array()?))
    }

    fn u64(&mut self) -> Result<u64> {
        Ok(u64::from_be_bytes(self.array()?))
    }

    fn key(&mut self) -> Result<PageKey> {
        let generation = self.u64()?;
        let length = usize::from(self.u16()?);
        if length == 0 || length > 1024 {
            return Err(token_error());
        }
        let value = std::str::from_utf8(self.take(length)?).map_err(|_| token_error())?;
        let mut id = String::new();
        id.try_reserve_exact(length)
            .map_err(|_| token_memory_error("schema continuation key allocation failed"))?;
        id.push_str(value);
        validate_capacity(
            id.capacity(),
            length,
            "schema continuation key capacity exceeded its admitted upper bound",
        )?;
        Ok(PageKey { id, generation })
    }

    fn complete(&self) -> bool {
        self.position == self.bytes.len()
    }
}

pub(super) fn token_error() -> Error {
    Error::CodedConflict {
        code: "SCHEMA_PAGE_CURSOR".into(),
        message: "schema continuation is invalid, expired or belongs to another read".into(),
    }
}

fn token_memory_error(message: &str) -> Error {
    Error::Backpressure {
        code: "SCHEMA_PAGE_MEMORY".into(),
        message: message.into(),
    }
}

fn token_contract_error(reason: &str) -> Error {
    Error::Corruption {
        offset: 0,
        reason: reason.into(),
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn position() -> TokenPosition {
        TokenPosition {
            kind: SchemaKind::ShapeSet,
            revision: 41,
            limit: 16,
            maximum_output_bytes: 4 * 1024 * 1024,
            upper: PageKey::generation("shape-z", 9),
            after: PageKey::generation("shape-a", 2),
        }
    }

    fn assert_cursor(error: Error) {
        assert!(matches!(
            error,
            Error::CodedConflict { ref code, .. } if code == "SCHEMA_PAGE_CURSOR"
        ));
    }

    #[test]
    fn token_is_canonical_scoped_epoch_bound_and_tamper_evident() {
        let signer = SchemaPageSigner::default();
        let memory = SharedMemoryBudget::new(64 * 1024);
        let scope = [7; 32];
        let token = signer
            .encode(&position(), "tenant-a", &scope, &memory)
            .unwrap();
        assert!(token.len() <= MAX_SCHEMA_PAGE_CONTINUATION_BYTES);
        assert!(!token.contains('='));
        assert_eq!(memory.usage().used, 0);

        let decoded = signer.decode(&token, "tenant-a", &scope, &memory).unwrap();
        assert_eq!(decoded.kind, SchemaKind::ShapeSet);
        assert_eq!(decoded.revision, 41);
        assert_eq!(decoded.limit, 16);
        assert_eq!(decoded.upper.id, "shape-z");
        assert_eq!(decoded.after.generation, 2);
        assert_eq!(memory.usage().used, 0);

        let mut tampered = token.clone().into_bytes();
        let last = tampered.last_mut().unwrap();
        *last = if *last == b'A' { b'B' } else { b'A' };
        assert_cursor(
            signer
                .decode(
                    std::str::from_utf8(&tampered).unwrap(),
                    "tenant-a",
                    &scope,
                    &memory,
                )
                .unwrap_err(),
        );
        assert_cursor(
            signer
                .decode(&token, "tenant-b", &scope, &memory)
                .unwrap_err(),
        );
        assert_cursor(
            signer
                .decode(&token, "tenant-a", &[8; 32], &memory)
                .unwrap_err(),
        );
        assert_cursor(
            SchemaPageSigner::default()
                .decode(&token, "tenant-a", &scope, &memory)
                .unwrap_err(),
        );
        assert_cursor(
            signer
                .decode(&format!("{token}="), "tenant-a", &scope, &memory)
                .unwrap_err(),
        );
        assert_eq!(memory.usage().used, 0);
    }

    #[test]
    fn token_rejects_invalid_shape_before_publishing_bytes() {
        let signer = SchemaPageSigner::default();
        let memory = SharedMemoryBudget::new(64 * 1024);
        let mut invalid = position();
        invalid.after = invalid.upper.clone();
        assert_cursor(
            signer
                .encode(&invalid, "tenant-a", &[7; 32], &memory)
                .unwrap_err(),
        );
        assert_eq!(memory.usage().used, 0);
    }
}
