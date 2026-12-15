//! Bounded AEAD frames for a single immutable encrypted object.
//!
//! This package is a format and cryptographic building block. A storage owner
//! must obtain a fresh data key from an authenticated KMS, commit the returned
//! encrypted key and header atomically, and never reopen a sealer after a crash.
//! WAL owners must rotate the object/key after any truncated tail.
//! The owner must also commit and verify an expected frame count and object
//! digest: authenticating individual present frames cannot detect a missing
//! final frame. This package alone does not make any database file encrypted.

use std::fmt;

use aws_lc_rs::aead::{
    AES_256_GCM, Aad, BoundKey, LessSafeKey, Nonce, NonceSequence, SealingKey, UnboundKey,
};
use aws_lc_rs::error::Unspecified;
use zeroize::{Zeroize, Zeroizing};

mod key_provider;
pub use key_provider::{
    GeneratedDataKey, KeyError, KeyProvider, KeyProviderError, new_immutable_staging_pair_for,
    new_opener_for, new_sealer_for,
};

const MAGIC: &[u8; 8] = b"CGVENC01";
const FORMAT_VERSION: u16 = 1;
const ALGORITHM_AES_256_GCM: u8 = 1;
const KMS_CONTEXT_MAGIC: &[u8; 8] = b"CGVKMS01";
/// Canonical bytes for the external KMS encryption context. An adapter may
/// encode these as hex or base64, but must not omit a field.
pub const KMS_CONTEXT_BYTES: usize = 8 + 16 + 16 + 16 + 8 + 1;
const FIXED_HEADER_BYTES: usize = 80;
const FRAME_HEADER_BYTES: usize = 8;
const TAG_BYTES: usize = 16;
/// Byte overhead of a sealed frame, excluding its plaintext length.
pub const SEALED_FRAME_OVERHEAD_BYTES: usize = FRAME_HEADER_BYTES + TAG_BYTES;

/// Maximum plaintext in one independently authenticated frame.
pub const MAX_FRAME_PLAINTEXT_BYTES: usize = 1024 * 1024;
/// AWS KMS accepts/returns ciphertext blobs up to 6144 bytes. The object
/// header reserves a u16 length, and rejects larger provider responses.
pub const MAX_WRAPPED_KEY_BYTES: usize = 6144;
/// Maximum accepted non-secret KMS key identifier.
pub const MAX_KEY_ID_BYTES: usize = 256;
/// Maximum encoded header before an allocation is attempted.
pub const MAX_HEADER_BYTES: usize = FIXED_HEADER_BYTES + MAX_KEY_ID_BYTES + MAX_WRAPPED_KEY_BYTES;

/// Error categories do not expose keys, KMS responses, or plaintext.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum CryptoError {
    InvalidHeader,
    ObjectMismatch,
    InvalidFrame,
    LimitExceeded,
    AuthenticationFailed,
    RandomUnavailable,
    CipherUnavailable,
    AllocationFailed,
}

impl fmt::Display for CryptoError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "encrypted object: {self:?}")
    }
}

impl std::error::Error for CryptoError {}

/// The physical owner of an encrypted object, not a caller-supplied query tenant.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
#[repr(u8)]
pub enum ObjectKind {
    Wal = 1,
    Storage = 2,
    Delta = 3,
    Index = 4,
    Backup = 5,
    RecoveryPack = 6,
    Scratch = 7,
    Control = 8,
    Replication = 9,
}

impl TryFrom<u8> for ObjectKind {
    type Error = CryptoError;

    fn try_from(value: u8) -> Result<Self, Self::Error> {
        match value {
            1 => Ok(Self::Wal),
            2 => Ok(Self::Storage),
            3 => Ok(Self::Delta),
            4 => Ok(Self::Index),
            5 => Ok(Self::Backup),
            6 => Ok(Self::RecoveryPack),
            7 => Ok(Self::Scratch),
            8 => Ok(Self::Control),
            9 => Ok(Self::Replication),
            _ => Err(CryptoError::InvalidHeader),
        }
    }
}

/// Binding checked before the external KMS is asked to unwrap a data key.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct ObjectIdentity {
    pub database_id: [u8; 16],
    /// Shared physical objects use their security domain, not a fabricated tenant.
    pub security_domain: [u8; 16],
    pub object_id: [u8; 16],
    pub generation: u64,
    pub kind: ObjectKind,
}

impl ObjectIdentity {
    fn valid(self) -> bool {
        self.database_id != [0; 16] && self.object_id != [0; 16] && self.generation != 0
    }

    /// Stable context for both GenerateDataKey and Decrypt. The independent
    /// expected identity must be supplied before asking KMS to decrypt.
    pub fn kms_context(self) -> [u8; KMS_CONTEXT_BYTES] {
        let mut context = [0; KMS_CONTEXT_BYTES];
        context[..8].copy_from_slice(KMS_CONTEXT_MAGIC);
        context[8..24].copy_from_slice(&self.database_id);
        context[24..40].copy_from_slice(&self.security_domain);
        context[40..56].copy_from_slice(&self.object_id);
        context[56..64].copy_from_slice(&self.generation.to_le_bytes());
        context[64] = self.kind as u8;
        context
    }
}

/// Parsed, canonical header. The encrypted key is opaque to this package.
pub struct Header {
    identity: ObjectIdentity,
    nonce_prefix: [u8; 8],
    key_id: String,
    wrapped_key: Vec<u8>,
    encoded: Vec<u8>,
}

impl fmt::Debug for Header {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("Header")
            .field("format_version", &FORMAT_VERSION)
            .field("object_kind", &self.identity.kind)
            .finish_non_exhaustive()
    }
}

impl Header {
    /// Decode and bind an untrusted header before unwrapping its key. The KMS
    /// adapter must also bind `identity` in its encryption context.
    pub fn decode_for(bytes: &[u8], expected: ObjectIdentity) -> Result<Self, CryptoError> {
        if !expected.valid() || !(FIXED_HEADER_BYTES..=MAX_HEADER_BYTES).contains(&bytes.len()) {
            return Err(CryptoError::InvalidHeader);
        }
        if &bytes[..8] != MAGIC || u16::from_le_bytes([bytes[8], bytes[9]]) != FORMAT_VERSION {
            return Err(CryptoError::InvalidHeader);
        }
        if bytes[10] != ALGORITHM_AES_256_GCM {
            return Err(CryptoError::InvalidHeader);
        }
        let kind = ObjectKind::try_from(bytes[11])?;
        let mut database_id = [0; 16];
        database_id.copy_from_slice(&bytes[12..28]);
        let mut security_domain = [0; 16];
        security_domain.copy_from_slice(&bytes[28..44]);
        let mut object_id = [0; 16];
        object_id.copy_from_slice(&bytes[44..60]);
        let generation = u64::from_le_bytes(bytes[60..68].try_into().expect("fixed slice"));
        let actual = ObjectIdentity {
            database_id,
            security_domain,
            object_id,
            generation,
            kind,
        };
        if actual != expected {
            return Err(CryptoError::ObjectMismatch);
        }
        let mut nonce_prefix = [0; 8];
        nonce_prefix.copy_from_slice(&bytes[68..76]);
        let key_id_len = usize::from(u16::from_le_bytes([bytes[76], bytes[77]]));
        let wrapped_len = usize::from(u16::from_le_bytes([bytes[78], bytes[79]]));
        if key_id_len == 0
            || key_id_len > MAX_KEY_ID_BYTES
            || wrapped_len == 0
            || wrapped_len > MAX_WRAPPED_KEY_BYTES
            || FIXED_HEADER_BYTES + key_id_len + wrapped_len != bytes.len()
        {
            return Err(CryptoError::InvalidHeader);
        }
        let key_id_bytes = &bytes[80..80 + key_id_len];
        if !valid_key_id(key_id_bytes) {
            return Err(CryptoError::InvalidHeader);
        }
        let key_id =
            String::from_utf8(key_id_bytes.to_vec()).map_err(|_| CryptoError::InvalidHeader)?;
        Ok(Self {
            identity: actual,
            nonce_prefix,
            key_id,
            wrapped_key: bytes[80 + key_id_len..].to_vec(),
            encoded: bytes.to_vec(),
        })
    }

    /// The complete header bytes must be committed with the object's frames.
    pub fn encoded(&self) -> &[u8] {
        &self.encoded
    }

    pub fn identity(&self) -> ObjectIdentity {
        self.identity
    }

    pub fn kms_context(&self) -> [u8; KMS_CONTEXT_BYTES] {
        self.identity.kms_context()
    }

    pub fn key_id(&self) -> &str {
        &self.key_id
    }

    pub fn wrapped_key(&self) -> &[u8] {
        &self.wrapped_key
    }

    fn fresh(
        identity: ObjectIdentity,
        key_id: &str,
        wrapped_key: &[u8],
    ) -> Result<Self, CryptoError> {
        if !identity.valid()
            || !valid_key_id(key_id.as_bytes())
            || wrapped_key.is_empty()
            || wrapped_key.len() > MAX_WRAPPED_KEY_BYTES
        {
            return Err(CryptoError::InvalidHeader);
        }
        let mut nonce_prefix = [0; 8];
        aws_lc_rs::rand::fill(&mut nonce_prefix).map_err(|_| CryptoError::RandomUnavailable)?;
        let mut encoded = Vec::with_capacity(FIXED_HEADER_BYTES + key_id.len() + wrapped_key.len());
        encoded.extend_from_slice(MAGIC);
        encoded.extend_from_slice(&FORMAT_VERSION.to_le_bytes());
        encoded.push(ALGORITHM_AES_256_GCM);
        encoded.push(identity.kind as u8);
        encoded.extend_from_slice(&identity.database_id);
        encoded.extend_from_slice(&identity.security_domain);
        encoded.extend_from_slice(&identity.object_id);
        encoded.extend_from_slice(&identity.generation.to_le_bytes());
        encoded.extend_from_slice(&nonce_prefix);
        encoded.extend_from_slice(&(key_id.len() as u16).to_le_bytes());
        encoded.extend_from_slice(&(wrapped_key.len() as u16).to_le_bytes());
        encoded.extend_from_slice(key_id.as_bytes());
        encoded.extend_from_slice(wrapped_key);
        Ok(Self {
            identity,
            nonce_prefix,
            key_id: key_id.to_owned(),
            wrapped_key: wrapped_key.to_vec(),
            encoded,
        })
    }
}

fn valid_key_id(bytes: &[u8]) -> bool {
    !bytes.is_empty()
        && bytes.len() <= MAX_KEY_ID_BYTES
        && bytes.iter().all(|byte| byte.is_ascii_graphic())
}

#[derive(Debug)]
struct FrameNonces {
    prefix: [u8; 8],
    next: u64,
}

impl NonceSequence for FrameNonces {
    fn advance(&mut self) -> Result<Nonce, Unspecified> {
        let index = u32::try_from(self.next).map_err(|_| Unspecified)?;
        self.next += 1;
        Ok(frame_nonce(self.prefix, index))
    }
}

fn frame_nonce(prefix: [u8; 8], index: u32) -> Nonce {
    let mut bytes = [0; 12];
    bytes[..8].copy_from_slice(&prefix);
    bytes[8..].copy_from_slice(&index.to_be_bytes());
    Nonce::assume_unique_for_key(bytes)
}

fn frame_aad(header: &Header, index: u32, ciphertext_len: u32) -> Vec<u8> {
    let mut aad = Vec::with_capacity(header.encoded.len() + FRAME_HEADER_BYTES);
    aad.extend_from_slice(&header.encoded);
    aad.extend_from_slice(&index.to_le_bytes());
    aad.extend_from_slice(&ciphertext_len.to_le_bytes());
    aad
}

/// One-use sequential writer. A caller cannot reconstruct this from a parsed
/// header, which would risk reusing a nonce after a crash or tail truncation.
pub struct Sealer {
    header: Header,
    key: SealingKey<FrameNonces>,
    next_frame: u64,
    failed: bool,
}

impl fmt::Debug for Sealer {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("Sealer").finish_non_exhaustive()
    }
}

impl Sealer {
    /// `data_key` must be a fresh 32-byte plaintext DEK returned with the
    /// matching wrapped key by the authenticated KMS adapter.
    pub fn new(
        identity: ObjectIdentity,
        key_id: &str,
        wrapped_key: &[u8],
        data_key: Zeroizing<[u8; 32]>,
    ) -> Result<Self, CryptoError> {
        let header = Header::fresh(identity, key_id, wrapped_key)?;
        let key = UnboundKey::new(&AES_256_GCM, &data_key[..])
            .map_err(|_| CryptoError::CipherUnavailable)?;
        let nonces = FrameNonces {
            prefix: header.nonce_prefix,
            next: 0,
        };
        Ok(Self {
            header,
            key: SealingKey::new(key, nonces),
            next_frame: 0,
            failed: false,
        })
    }

    pub fn header(&self) -> &Header {
        &self.header
    }

    /// The next nonce ordinal. WAL must reserve space for every data frame
    /// and its trailer before using this sealer.
    pub fn next_frame_index(&self) -> u64 {
        self.next_frame
    }

    /// Seal one frame. A returned frame has `[index:u32 LE][length:u32 LE]`
    /// followed by ciphertext and its 16-byte tag. Nonces are consumed even
    /// if the caller later fails to persist the frame.
    pub fn seal_next(&mut self, plaintext: &[u8]) -> Result<Vec<u8>, CryptoError> {
        if self.failed {
            return Err(CryptoError::CipherUnavailable);
        }
        if plaintext.len() > MAX_FRAME_PLAINTEXT_BYTES || self.next_frame > u64::from(u32::MAX) {
            return Err(CryptoError::LimitExceeded);
        }
        let mut frame = Vec::new();
        frame
            .try_reserve_exact(
                plaintext
                    .len()
                    .checked_add(SEALED_FRAME_OVERHEAD_BYTES)
                    .ok_or(CryptoError::LimitExceeded)?,
            )
            .map_err(|_| CryptoError::AllocationFailed)?;
        frame.extend_from_slice(plaintext);
        self.seal_next_in_place(&mut frame)?;
        Ok(frame)
    }

    /// Replace the plaintext in `frame` with its complete sealed frame.
    ///
    /// The caller can reserve `plaintext length + SEALED_FRAME_OVERHEAD_BYTES`
    /// once and reuse the allocation. Any error zeroizes and clears the input;
    /// plaintext is never returned after a failed sealing attempt.
    pub fn seal_next_in_place(&mut self, frame: &mut Vec<u8>) -> Result<(), CryptoError> {
        let result = self.seal_next_in_place_inner(frame);
        if result.is_err() {
            frame.zeroize();
            frame.clear();
        }
        result
    }

    fn seal_next_in_place_inner(&mut self, frame: &mut Vec<u8>) -> Result<(), CryptoError> {
        if self.failed {
            return Err(CryptoError::CipherUnavailable);
        }
        if frame.len() > MAX_FRAME_PLAINTEXT_BYTES || self.next_frame > u64::from(u32::MAX) {
            return Err(CryptoError::LimitExceeded);
        }
        frame
            .try_reserve_exact(SEALED_FRAME_OVERHEAD_BYTES)
            .map_err(|_| CryptoError::AllocationFailed)?;
        let index = self.next_frame as u32;
        let ciphertext_len =
            u32::try_from(frame.len() + TAG_BYTES).map_err(|_| CryptoError::LimitExceeded)?;
        self.next_frame += 1;
        let aad = frame_aad(&self.header, index, ciphertext_len);
        if self
            .key
            .seal_in_place_append_tag(Aad::from(aad), frame)
            .is_err()
        {
            self.failed = true;
            return Err(CryptoError::CipherUnavailable);
        }
        let sealed_len = frame.len();
        frame.resize(sealed_len + FRAME_HEADER_BYTES, 0);
        frame.copy_within(..sealed_len, FRAME_HEADER_BYTES);
        frame[..4].copy_from_slice(&index.to_le_bytes());
        frame[4..8].copy_from_slice(&ciphertext_len.to_le_bytes());
        Ok(())
    }
}

/// Reader for exact immutable frames. It cannot seal or advance a WAL tail.
pub struct Opener {
    header: Header,
    key: LessSafeKey,
}

impl fmt::Debug for Opener {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("Opener").finish_non_exhaustive()
    }
}

impl Opener {
    /// The KMS adapter must unwrap `header.wrapped_key()` with an encryption
    /// context equal to `header.identity()` and return a 32-byte DEK.
    pub fn new(header: Header, data_key: Zeroizing<[u8; 32]>) -> Result<Self, CryptoError> {
        let key = UnboundKey::new(&AES_256_GCM, &data_key[..])
            .map_err(|_| CryptoError::CipherUnavailable)?;
        Ok(Self {
            header,
            key: LessSafeKey::new(key),
        })
    }

    /// Exact authenticated envelope header expected by the physical owner.
    pub fn header(&self) -> &Header {
        &self.header
    }

    /// Authenticate an exact frame position before returning any plaintext.
    pub fn open_frame(&self, expected_index: u32, frame: &[u8]) -> Result<Vec<u8>, CryptoError> {
        validate_frame(expected_index, frame)?;
        let mut decrypted = Vec::new();
        decrypted
            .try_reserve_exact(frame.len())
            .map_err(|_| CryptoError::AllocationFailed)?;
        decrypted.extend_from_slice(frame);
        self.open_frame_in_place(expected_index, &mut decrypted)?;
        Ok(decrypted)
    }

    /// Authenticate `frame` and replace it with plaintext without allocating.
    ///
    /// Any malformed header, wrong ordinal or authentication failure zeroizes
    /// and clears the complete caller buffer, so no partial plaintext or
    /// unauthenticated ciphertext is left for accidental consumption.
    pub fn open_frame_in_place(
        &self,
        expected_index: u32,
        frame: &mut Vec<u8>,
    ) -> Result<(), CryptoError> {
        let result = self.open_frame_in_place_inner(expected_index, frame);
        if result.is_err() {
            frame.zeroize();
            frame.clear();
        }
        result
    }

    fn open_frame_in_place_inner(
        &self,
        expected_index: u32,
        frame: &mut Vec<u8>,
    ) -> Result<(), CryptoError> {
        let (index, ciphertext_len) = validate_frame(expected_index, frame)?;
        let aad = frame_aad(&self.header, index, ciphertext_len);
        let plaintext_len = self
            .key
            .open_in_place(
                frame_nonce(self.header.nonce_prefix, index),
                Aad::from(aad),
                &mut frame[FRAME_HEADER_BYTES..],
            )
            .map_err(|_| CryptoError::AuthenticationFailed)?
            .len();
        frame.copy_within(FRAME_HEADER_BYTES..FRAME_HEADER_BYTES + plaintext_len, 0);
        frame[plaintext_len..].zeroize();
        frame.truncate(plaintext_len);
        Ok(())
    }
}

fn validate_frame(expected_index: u32, frame: &[u8]) -> Result<(u32, u32), CryptoError> {
    if frame.len() < FRAME_HEADER_BYTES + TAG_BYTES
        || frame.len() > FRAME_HEADER_BYTES + MAX_FRAME_PLAINTEXT_BYTES + TAG_BYTES
    {
        return Err(CryptoError::InvalidFrame);
    }
    let index = u32::from_le_bytes(frame[..4].try_into().expect("fixed slice"));
    let ciphertext_len = u32::from_le_bytes(frame[4..8].try_into().expect("fixed slice"));
    if index != expected_index
        || usize::try_from(ciphertext_len).ok() != Some(frame.len() - FRAME_HEADER_BYTES)
    {
        return Err(CryptoError::InvalidFrame);
    }
    Ok((index, ciphertext_len))
}

#[cfg(test)]
mod tests {
    use super::*;

    fn identity() -> ObjectIdentity {
        ObjectIdentity {
            database_id: [1; 16],
            security_domain: [2; 16],
            object_id: [3; 16],
            generation: 7,
            kind: ObjectKind::Wal,
        }
    }

    fn key() -> Zeroizing<[u8; 32]> {
        Zeroizing::new([19; 32])
    }

    fn sealer_from_header(encoded: &[u8], identity: ObjectIdentity) -> Sealer {
        let header = Header::decode_for(encoded, identity).unwrap();
        let prefix = header.nonce_prefix;
        let key = UnboundKey::new(&AES_256_GCM, &[19; 32]).unwrap();
        Sealer {
            header,
            key: SealingKey::new(key, FrameNonces { prefix, next: 0 }),
            next_frame: 0,
            failed: false,
        }
    }

    #[test]
    fn frames_survive_header_reparse_and_random_order_reads() {
        let mut sealer =
            Sealer::new(identity(), "arn:aws:kms:local:key/k1", b"wrapped", key()).unwrap();
        let header = sealer.header().encoded().to_vec();
        let first = sealer.seal_next(b"first").unwrap();
        let second = sealer.seal_next(b"").unwrap();
        let parsed = Header::decode_for(&header, identity()).unwrap();
        assert_eq!(parsed.key_id(), "arn:aws:kms:local:key/k1");
        assert_eq!(parsed.wrapped_key(), b"wrapped");
        let opener = Opener::new(parsed, key()).unwrap();
        assert_eq!(opener.open_frame(1, &second).unwrap(), b"");
        assert_eq!(opener.open_frame(0, &first).unwrap(), b"first");
        assert_eq!(opener.open_frame(1, &first), Err(CryptoError::InvalidFrame));
    }

    #[test]
    fn in_place_and_allocating_frames_are_byte_exact_and_reuse_capacity() {
        let template = Sealer::new(identity(), "kms-key", b"wrapped", key()).unwrap();
        let header = template.header().encoded().to_vec();
        let plaintext = vec![37_u8; 128 * 1024 + 17];
        let mut allocating = sealer_from_header(&header, identity());
        let expected = allocating.seal_next(&plaintext).unwrap();

        let mut in_place = sealer_from_header(&header, identity());
        let mut frame = Vec::with_capacity(plaintext.len() + SEALED_FRAME_OVERHEAD_BYTES);
        frame.extend_from_slice(&plaintext);
        let allocation = frame.as_ptr();
        in_place.seal_next_in_place(&mut frame).unwrap();
        assert_eq!(frame.as_ptr(), allocation);
        assert_eq!(frame, expected);

        let allocating_opener =
            Opener::new(Header::decode_for(&header, identity()).unwrap(), key()).unwrap();
        assert_eq!(allocating_opener.open_frame(0, &frame).unwrap(), plaintext);
        let in_place_opener =
            Opener::new(Header::decode_for(&header, identity()).unwrap(), key()).unwrap();
        let allocation = frame.as_ptr();
        in_place_opener.open_frame_in_place(0, &mut frame).unwrap();
        assert_eq!(frame.as_ptr(), allocation);
        assert_eq!(frame, plaintext);
    }

    #[test]
    fn in_place_failures_clear_buffers_without_poisoning_limit_rejections() {
        let mut sealer = Sealer::new(identity(), "kms-key", b"wrapped", key()).unwrap();
        let header = sealer.header().encoded().to_vec();
        let mut oversized = vec![41_u8; MAX_FRAME_PLAINTEXT_BYTES + 1];
        assert_eq!(
            sealer.seal_next_in_place(&mut oversized),
            Err(CryptoError::LimitExceeded)
        );
        assert!(oversized.is_empty());

        let mut frame = b"still-usable".to_vec();
        sealer.seal_next_in_place(&mut frame).unwrap();
        let opener = Opener::new(Header::decode_for(&header, identity()).unwrap(), key()).unwrap();
        let mut wrong_ordinal = frame.clone();
        assert_eq!(
            opener.open_frame_in_place(1, &mut wrong_ordinal),
            Err(CryptoError::InvalidFrame)
        );
        assert!(wrong_ordinal.is_empty());
        *frame.last_mut().unwrap() ^= 1;
        assert_eq!(
            opener.open_frame_in_place(0, &mut frame),
            Err(CryptoError::AuthenticationFailed)
        );
        assert!(frame.is_empty());
    }

    #[test]
    fn replication_kind_appends_discriminant_without_changing_existing_values() {
        assert_eq!(ObjectKind::Wal as u8, 1);
        assert_eq!(ObjectKind::Control as u8, 8);
        assert_eq!(ObjectKind::Replication as u8, 9);
        assert_eq!(ObjectKind::try_from(9), Ok(ObjectKind::Replication));
        assert_eq!(ObjectKind::try_from(10), Err(CryptoError::InvalidHeader));
        let replication = ObjectIdentity {
            kind: ObjectKind::Replication,
            ..identity()
        };
        let sealer = Sealer::new(replication, "kms-key", b"wrapped", key()).unwrap();
        assert_eq!(sealer.header().encoded()[11], 9);
        assert_eq!(
            Header::decode_for(sealer.header().encoded(), replication)
                .unwrap()
                .identity(),
            replication
        );
        assert_eq!(replication.kms_context()[64], 9);
    }

    #[test]
    fn wrong_identity_and_header_mutation_fail_closed() {
        let mut sealer = Sealer::new(identity(), "kms-key", b"wrapped", key()).unwrap();
        let frame = sealer.seal_next(b"private").unwrap();
        let header = sealer.header().encoded().to_vec();
        let mut wrong = identity();
        wrong.database_id = [9; 16];
        assert_eq!(
            Header::decode_for(&header, wrong).unwrap_err(),
            CryptoError::ObjectMismatch
        );
        wrong = identity();
        wrong.security_domain = [8; 16];
        assert_eq!(
            Header::decode_for(&header, wrong).unwrap_err(),
            CryptoError::ObjectMismatch
        );
        assert_ne!(identity().kms_context(), wrong.kms_context());
        wrong = identity();
        wrong.generation += 1;
        assert_eq!(
            Header::decode_for(&header, wrong).unwrap_err(),
            CryptoError::ObjectMismatch
        );
        assert_ne!(identity().kms_context(), wrong.kms_context());
        let mut tampered = header;
        *tampered.last_mut().unwrap() ^= 1;
        let opener =
            Opener::new(Header::decode_for(&tampered, identity()).unwrap(), key()).unwrap();
        assert_eq!(
            opener.open_frame(0, &frame),
            Err(CryptoError::AuthenticationFailed)
        );
    }

    #[test]
    fn truncated_and_tampered_frames_return_no_plaintext() {
        let mut sealer = Sealer::new(identity(), "kms-key", b"wrapped", key()).unwrap();
        let header = sealer.header().encoded().to_vec();
        let frame = sealer.seal_next(b"secret").unwrap();
        let opener = Opener::new(Header::decode_for(&header, identity()).unwrap(), key()).unwrap();
        assert_eq!(
            opener.open_frame(0, &frame[..frame.len() - 1]),
            Err(CryptoError::InvalidFrame)
        );
        let mut tampered = frame.clone();
        *tampered.last_mut().unwrap() ^= 1;
        assert_eq!(
            opener.open_frame(0, &tampered),
            Err(CryptoError::AuthenticationFailed)
        );
        tampered = frame.clone();
        tampered[4] ^= 1;
        assert_eq!(
            opener.open_frame(0, &tampered),
            Err(CryptoError::InvalidFrame)
        );
        let wrong_key = Opener::new(
            Header::decode_for(&header, identity()).unwrap(),
            Zeroizing::new([20; 32]),
        )
        .unwrap();
        assert_eq!(
            wrong_key.open_frame(0, &frame),
            Err(CryptoError::AuthenticationFailed)
        );
    }

    #[test]
    fn lengths_and_nonce_space_are_bounded() {
        let boundary = Sealer::new(
            identity(),
            "kms-key",
            &vec![7; MAX_WRAPPED_KEY_BYTES],
            key(),
        )
        .unwrap();
        assert!(Header::decode_for(boundary.header().encoded(), identity()).is_ok());
        assert_eq!(
            Sealer::new(
                identity(),
                "kms-key",
                &vec![7; MAX_WRAPPED_KEY_BYTES + 1],
                key(),
            )
            .unwrap_err(),
            CryptoError::InvalidHeader
        );
        assert_eq!(
            Sealer::new(identity(), "bad\nkey", b"wrapped", key()).unwrap_err(),
            CryptoError::InvalidHeader
        );
        let mut sealer = Sealer::new(identity(), "kms-key", b"wrapped", key()).unwrap();
        assert_eq!(
            sealer.seal_next(&vec![0; MAX_FRAME_PLAINTEXT_BYTES + 1]),
            Err(CryptoError::LimitExceeded)
        );
        let mut nonces = FrameNonces {
            prefix: [0; 8],
            next: u64::from(u32::MAX),
        };
        assert!(nonces.advance().is_ok());
        assert!(nonces.advance().is_err());
        assert!(nonces.advance().is_err());
        let mut header = sealer.header().encoded().to_vec();
        header[76..78].copy_from_slice(&(MAX_KEY_ID_BYTES as u16 + 1).to_le_bytes());
        assert_eq!(
            Header::decode_for(&header, identity()).unwrap_err(),
            CryptoError::InvalidHeader
        );
    }

    #[test]
    fn diagnostic_format_does_not_expose_key_material() {
        let sealer = Sealer::new(identity(), "sensitive-key-id", b"wrapped-secret", key()).unwrap();
        let debug = format!("{:?} {:?}", sealer, sealer.header());
        assert!(!debug.contains("sensitive-key-id"));
        assert!(!debug.contains("wrapped-secret"));
    }
}
