use base64::{Engine as _, engine::general_purpose::URL_SAFE_NO_PAD};
use uuid::Uuid;

use super::PageKind;
use crate::model::{
    MAX_SEMANTIC_PAGE_CONTINUATION_BYTES, MAX_SEMANTIC_PAGE_EXAMINED,
    MAX_SEMANTIC_PAGE_OUTPUT_BYTES, MAX_SEMANTIC_PAGE_ROWS,
};
use crate::{Error, Result};

const TOKEN_VERSION: u8 = 1;
const MAC_BYTES: usize = 32;
const PAYLOAD_BYTES: usize = 1 + 1 + 16 + 8 + 8 + 8 + 8 + 2 + 4 + 4;
const BINARY_BYTES: usize = PAYLOAD_BYTES + MAC_BYTES;
pub(super) const ENCODED_BYTES: usize = (BINARY_BYTES * 4).div_ceil(3);

pub(in crate::engine) struct SemanticPageSigner {
    epoch: [u8; 16],
    key: [u8; 32],
}

impl Default for SemanticPageSigner {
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

impl std::fmt::Debug for SemanticPageSigner {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        formatter.write_str("SemanticPageSigner { secrets: redacted }")
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(super) struct TokenPosition {
    pub(super) kind: PageKind,
    pub(super) snapshot: u64,
    pub(super) generation: u64,
    pub(super) upper: usize,
    pub(super) next: usize,
    pub(super) limit: usize,
    pub(super) maximum_examined: usize,
    pub(super) maximum_output_bytes: usize,
}

impl SemanticPageSigner {
    pub(super) fn encode(
        &self,
        position: TokenPosition,
        tenant: &str,
        resource: &str,
        scope: &[u8; 32],
    ) -> Result<String> {
        validate_position(position)?;
        let mut binary = [0_u8; BINARY_BYTES];
        let mut writer = Writer::new(&mut binary[..PAYLOAD_BYTES]);
        writer.byte(TOKEN_VERSION)?;
        writer.byte(position.kind as u8)?;
        writer.bytes(&self.epoch)?;
        writer.u64(position.snapshot)?;
        writer.u64(position.generation)?;
        writer.u64(u64::try_from(position.upper).map_err(|_| token_error())?)?;
        writer.u64(u64::try_from(position.next).map_err(|_| token_error())?)?;
        writer.u16(u16::try_from(position.limit).map_err(|_| token_error())?)?;
        writer.u32(u32::try_from(position.maximum_examined).map_err(|_| token_error())?)?;
        writer.u32(u32::try_from(position.maximum_output_bytes).map_err(|_| token_error())?)?;
        if !writer.complete() {
            return Err(token_contract_error(
                "semantic continuation payload length changed",
            ));
        }
        let authentication = self.authenticate(&binary[..PAYLOAD_BYTES], tenant, resource, scope);
        binary[PAYLOAD_BYTES..].copy_from_slice(authentication.as_bytes());
        let mut token = String::new();
        token
            .try_reserve_exact(ENCODED_BYTES)
            .map_err(|_| token_memory_error("semantic continuation allocation failed"))?;
        URL_SAFE_NO_PAD.encode_string(binary, &mut token);
        if token.len() != ENCODED_BYTES || token.capacity() > ENCODED_BYTES * 2 {
            return Err(token_contract_error(
                "semantic continuation encoding exceeded its admitted bound",
            ));
        }
        Ok(token)
    }

    pub(super) fn decode(
        &self,
        token: &str,
        tenant: &str,
        resource: &str,
        scope: &[u8; 32],
    ) -> Result<TokenPosition> {
        if token.len() != ENCODED_BYTES
            || token.len() > MAX_SEMANTIC_PAGE_CONTINUATION_BYTES
            || !token.is_ascii()
        {
            return Err(token_error());
        }
        let mut binary = [0_u8; BINARY_BYTES];
        let decoded = URL_SAFE_NO_PAD
            .decode_slice(token.as_bytes(), &mut binary)
            .map_err(|_| token_error())?;
        if decoded != BINARY_BYTES {
            return Err(token_error());
        }
        let mut canonical = [0_u8; ENCODED_BYTES];
        let canonical_len = URL_SAFE_NO_PAD
            .encode_slice(binary, &mut canonical)
            .map_err(|_| token_error())?;
        if canonical_len != token.len() || canonical != *token.as_bytes() {
            return Err(token_error());
        }
        let (payload, authentication) = binary.split_at(PAYLOAD_BYTES);
        let authentication: [u8; MAC_BYTES] =
            authentication.try_into().map_err(|_| token_error())?;
        if blake3::Hash::from_bytes(authentication)
            != self.authenticate(payload, tenant, resource, scope)
        {
            return Err(token_error());
        }
        let mut reader = Reader::new(payload);
        if reader.byte()? != TOKEN_VERSION {
            return Err(token_error());
        }
        let kind = PageKind::from_byte(reader.byte()?).ok_or_else(token_error)?;
        if reader.array::<16>()? != self.epoch {
            return Err(token_error());
        }
        let position = TokenPosition {
            kind,
            snapshot: reader.u64()?,
            generation: reader.u64()?,
            upper: usize::try_from(reader.u64()?).map_err(|_| token_error())?,
            next: usize::try_from(reader.u64()?).map_err(|_| token_error())?,
            limit: usize::from(reader.u16()?),
            maximum_examined: usize::try_from(reader.u32()?).map_err(|_| token_error())?,
            maximum_output_bytes: usize::try_from(reader.u32()?).map_err(|_| token_error())?,
        };
        if !reader.complete() {
            return Err(token_error());
        }
        validate_position(position)?;
        Ok(position)
    }

    fn authenticate(
        &self,
        payload: &[u8],
        tenant: &str,
        resource: &str,
        scope: &[u8; 32],
    ) -> blake3::Hash {
        let mut hasher = blake3::Hasher::new_keyed(&self.key);
        hasher.update(b"cognivium-semantic-page-continuation-v1\0");
        hasher.update(payload);
        hash_field(&mut hasher, tenant.as_bytes());
        hash_field(&mut hasher, resource.as_bytes());
        hasher.update(scope);
        hasher.finalize()
    }
}

fn validate_position(position: TokenPosition) -> Result<()> {
    if position.next >= position.upper
        || !(1..=MAX_SEMANTIC_PAGE_ROWS).contains(&position.limit)
        || !(1..=MAX_SEMANTIC_PAGE_EXAMINED).contains(&position.maximum_examined)
        || !(2 * 1024..=MAX_SEMANTIC_PAGE_OUTPUT_BYTES).contains(&position.maximum_output_bytes)
        || (position.kind == PageKind::Derived && position.generation != 0)
        || (position.kind == PageKind::Projection && position.generation == 0)
    {
        return Err(token_error());
    }
    Ok(())
}

fn hash_field(hasher: &mut blake3::Hasher, value: &[u8]) {
    hasher.update(&(value.len() as u64).to_be_bytes());
    hasher.update(value);
}

struct Writer<'a> {
    bytes: &'a mut [u8],
    position: usize,
}

impl<'a> Writer<'a> {
    fn new(bytes: &'a mut [u8]) -> Self {
        Self { bytes, position: 0 }
    }

    fn bytes(&mut self, value: &[u8]) -> Result<()> {
        let end = self
            .position
            .checked_add(value.len())
            .ok_or_else(token_error)?;
        self.bytes
            .get_mut(self.position..end)
            .ok_or_else(token_error)?
            .copy_from_slice(value);
        self.position = end;
        Ok(())
    }

    fn byte(&mut self, value: u8) -> Result<()> {
        self.bytes(&[value])
    }

    fn u16(&mut self, value: u16) -> Result<()> {
        self.bytes(&value.to_be_bytes())
    }

    fn u32(&mut self, value: u32) -> Result<()> {
        self.bytes(&value.to_be_bytes())
    }

    fn u64(&mut self, value: u64) -> Result<()> {
        self.bytes(&value.to_be_bytes())
    }

    fn complete(&self) -> bool {
        self.position == self.bytes.len()
    }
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

    fn complete(&self) -> bool {
        self.position == self.bytes.len()
    }
}

pub(super) fn token_error() -> Error {
    Error::CodedConflict {
        code: "SEMANTIC_PAGE_CURSOR".into(),
        message: "semantic continuation is invalid, expired or belongs to another read".into(),
    }
}

fn token_memory_error(message: &str) -> Error {
    Error::Backpressure {
        code: "SEMANTIC_PAGE_MEMORY".into(),
        message: message.into(),
    }
}

fn token_contract_error(reason: &str) -> Error {
    Error::Corruption {
        offset: 0,
        reason: reason.into(),
    }
}
