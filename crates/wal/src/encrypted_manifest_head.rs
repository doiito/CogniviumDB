//! Authenticated bootstrap pointer for the two WAL v4 manifest slots.
//!
//! Its logical object identity is derived from a deployment-trusted database
//! ID and security domain before any disk header or KMS unwrap is accepted.
//! Each replacement must still obtain a fresh KMS data key and be published
//! atomically by the physical owner. This codec does not provide anti-rollback
//! against replay of an entire historical database root.

use std::{
    fmt,
    io::{ErrorKind, Read, Write},
};

use cognivium_common::{Result, StableError};
use cognivium_envelope_crypto::{
    CryptoError, MAX_HEADER_BYTES, MAX_KEY_ID_BYTES, ObjectIdentity, ObjectKind, Opener,
    SEALED_FRAME_OVERHEAD_BYTES, Sealer,
};
use zeroize::{Zeroize, Zeroizing};

use crate::model::{corrupt, io_error, limit};

const ROLE: &[u8] = b"cogniviumdb-wal-manifest-head-v1";
const MAGIC: [u8; 8] = *b"CGVWHD04";
const VERSION: u16 = 4;
const FIXED_BYTES: usize = 128;
const MAX_PLAINTEXT_BYTES: usize = FIXED_BYTES + MAX_KEY_ID_BYTES;
const MIN_MANIFEST_FILE_BYTES: u64 = 80 + (32 + 24) + (1 + 24) + (64 + 24);
pub(crate) const MAX_FILE_BYTES: usize =
    MAX_HEADER_BYTES + MAX_PLAINTEXT_BYTES + SEALED_FRAME_OVERHEAD_BYTES;

/// Expected head identity from deployment configuration, never from disk.
pub(crate) fn head_identity(
    database_id: [u8; 16],
    security_domain: [u8; 16],
) -> Result<ObjectIdentity> {
    if database_id == [0; 16] {
        return Err(corrupt("encrypted WAL head database identity is zero"));
    }
    let mut hasher = blake3::Hasher::new();
    hasher.update(ROLE);
    hasher.update(&database_id);
    hasher.update(&security_domain);
    let mut object_id = [0_u8; 16];
    object_id.copy_from_slice(&hasher.finalize().as_bytes()[..16]);
    object_id[0] |= 0x80;
    Ok(ObjectIdentity {
        database_id,
        security_domain,
        object_id,
        generation: 1,
        kind: ObjectKind::Control,
    })
}

/// Authenticated expectation for exactly one immutable manifest slot object.
#[derive(Clone, Eq, PartialEq)]
pub(crate) struct ManifestHead {
    pub slot: u8,
    pub generation: u64,
    pub object_id: [u8; 16],
    pub key_id: String,
    pub file_bytes: u64,
    pub header_digest: [u8; 32],
    pub file_digest: [u8; 32],
    pub durable_head: u64,
}

impl fmt::Debug for ManifestHead {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("ManifestHead")
            .field("slot", &self.slot)
            .field("generation", &self.generation)
            .field("file_bytes", &self.file_bytes)
            .field("durable_head", &self.durable_head)
            .finish_non_exhaustive()
    }
}

impl ManifestHead {
    fn validate(&self, max_manifest_file_bytes: usize) -> Result<()> {
        if self.slot > 1
            || self.generation == 0
            || self.object_id == [0; 16]
            || self.key_id.is_empty()
            || self.key_id.len() > MAX_KEY_ID_BYTES
            || !self.key_id.bytes().all(|byte| byte.is_ascii_graphic())
            || self.file_bytes < MIN_MANIFEST_FILE_BYTES
            || self.file_bytes > max_manifest_file_bytes as u64
            || self.header_digest == [0; 32]
            || self.file_digest == [0; 32]
        {
            return Err(corrupt("encrypted WAL manifest head fields are invalid"));
        }
        Ok(())
    }

    fn encode(&self, max_manifest_file_bytes: usize) -> Result<Vec<u8>> {
        self.validate(max_manifest_file_bytes)?;
        let mut bytes = Vec::new();
        bytes
            .try_reserve_exact(FIXED_BYTES + self.key_id.len())
            .map_err(|_| {
                StableError::new(
                    "MEMORY_ALLOCATION_FAILED",
                    "encrypted WAL head allocation failed",
                )
            })?;
        bytes.resize(FIXED_BYTES + self.key_id.len(), 0);
        bytes[..8].copy_from_slice(&MAGIC);
        bytes[8..10].copy_from_slice(&VERSION.to_le_bytes());
        bytes[10] = self.slot;
        bytes[16..24].copy_from_slice(&self.generation.to_le_bytes());
        bytes[24..40].copy_from_slice(&self.object_id);
        bytes[40..48].copy_from_slice(&self.file_bytes.to_le_bytes());
        bytes[48..80].copy_from_slice(&self.header_digest);
        bytes[80..112].copy_from_slice(&self.file_digest);
        bytes[112..120].copy_from_slice(&self.durable_head.to_le_bytes());
        bytes[120..122].copy_from_slice(&(self.key_id.len() as u16).to_le_bytes());
        bytes[FIXED_BYTES..].copy_from_slice(self.key_id.as_bytes());
        Ok(bytes)
    }

    fn decode(bytes: &[u8], max_manifest_file_bytes: usize) -> Result<Self> {
        if bytes.len() < FIXED_BYTES
            || bytes.len() > MAX_PLAINTEXT_BYTES
            || bytes[..8] != MAGIC
            || bytes[8..10] != VERSION.to_le_bytes()
            || bytes[11..16] != [0; 5]
            || bytes[122..128] != [0; 6]
        {
            return Err(corrupt("encrypted WAL manifest head format is invalid"));
        }
        let key_len = usize::from(u16::from_le_bytes([bytes[120], bytes[121]]));
        if key_len == 0 || key_len > MAX_KEY_ID_BYTES || bytes.len() != FIXED_BYTES + key_len {
            return Err(corrupt("encrypted WAL manifest head key length differs"));
        }
        let mut object_id = [0; 16];
        object_id.copy_from_slice(&bytes[24..40]);
        let mut header_digest = [0; 32];
        header_digest.copy_from_slice(&bytes[48..80]);
        let mut file_digest = [0; 32];
        file_digest.copy_from_slice(&bytes[80..112]);
        let head = Self {
            slot: bytes[10],
            generation: u64::from_le_bytes(bytes[16..24].try_into().expect("fixed slice")),
            object_id,
            key_id: std::str::from_utf8(&bytes[FIXED_BYTES..])
                .map_err(|_| corrupt("encrypted WAL manifest head key ID is invalid"))?
                .to_owned(),
            file_bytes: u64::from_le_bytes(bytes[40..48].try_into().expect("fixed slice")),
            header_digest,
            file_digest,
            durable_head: u64::from_le_bytes(bytes[112..120].try_into().expect("fixed slice")),
        };
        head.validate(max_manifest_file_bytes)?;
        Ok(head)
    }
}

fn seal_error(error: CryptoError) -> StableError {
    match error {
        CryptoError::AllocationFailed => StableError::new(
            "MEMORY_ALLOCATION_FAILED",
            "encrypted WAL head frame allocation failed",
        ),
        _ => StableError::new("WAL_ENCRYPTION_ERROR", "encrypted WAL head sealing failed"),
    }
}

fn open_error(error: CryptoError) -> StableError {
    match error {
        CryptoError::AllocationFailed => StableError::new(
            "MEMORY_ALLOCATION_FAILED",
            "encrypted WAL head frame allocation failed",
        ),
        _ => corrupt("encrypted WAL head frame authentication failed"),
    }
}

fn read_exact(reader: &mut impl Read, bytes: &mut [u8]) -> Result<()> {
    reader.read_exact(bytes).map_err(|error| {
        if error.kind() == ErrorKind::UnexpectedEof {
            corrupt("encrypted WAL head is incomplete")
        } else {
            io_error(error)
        }
    })
}

/// Write one complete pointer through a governed writer. The sealer is
/// consumed, including on partial write failure.
pub(crate) fn seal_head_to(
    mut sealer: Sealer,
    trusted_database_id: [u8; 16],
    trusted_security_domain: [u8; 16],
    head: &ManifestHead,
    max_manifest_file_bytes: usize,
    writer: &mut impl Write,
) -> Result<usize> {
    let expected = head_identity(trusted_database_id, trusted_security_domain)?;
    if sealer.header().identity() != expected || sealer.next_frame_index() != 0 {
        return Err(corrupt(
            "encrypted WAL head sealer identity or ordinal differs",
        ));
    }
    let plaintext = Zeroizing::new(head.encode(max_manifest_file_bytes)?);
    let bytes = sealer
        .header()
        .encoded()
        .len()
        .checked_add(plaintext.len())
        .and_then(|length| length.checked_add(SEALED_FRAME_OVERHEAD_BYTES))
        .ok_or_else(|| limit("encrypted WAL head byte count overflow"))?;
    if bytes > MAX_FILE_BYTES {
        return Err(limit("encrypted WAL head exceeds byte budget"));
    }
    writer
        .write_all(sealer.header().encoded())
        .map_err(io_error)?;
    let frame = sealer.seal_next(&plaintext).map_err(seal_error)?;
    writer.write_all(&frame).map_err(io_error)?;
    Ok(bytes)
}

/// Read exactly the authenticated pointer selected by the trusted root.
/// Identity mismatch rejects before reading or allocating based on disk bytes.
pub(crate) fn open_head_from(
    opener: &Opener,
    trusted_database_id: [u8; 16],
    trusted_security_domain: [u8; 16],
    reader: &mut impl Read,
    observed_file_bytes: usize,
    max_manifest_file_bytes: usize,
) -> Result<ManifestHead> {
    let expected = head_identity(trusted_database_id, trusted_security_domain)?;
    if opener.header().identity() != expected {
        return Err(corrupt("encrypted WAL head object identity differs"));
    }
    let header_bytes = opener.header().encoded();
    if observed_file_bytes > MAX_FILE_BYTES
        || observed_file_bytes < header_bytes.len() + FIXED_BYTES + SEALED_FRAME_OVERHEAD_BYTES
    {
        return Err(corrupt("encrypted WAL head file length is invalid"));
    }
    let mut file = [0_u8; MAX_FILE_BYTES];
    read_exact(reader, &mut file[..observed_file_bytes])?;
    let mut extra = [0_u8; 1];
    if reader.read(&mut extra).map_err(io_error)? != 0
        || &file[..header_bytes.len()] != header_bytes
    {
        return Err(corrupt("encrypted WAL head file or envelope differs"));
    }
    let mut plaintext = opener
        .open_frame(0, &file[header_bytes.len()..observed_file_bytes])
        .map_err(open_error)?;
    let decoded = ManifestHead::decode(&plaintext, max_manifest_file_bytes);
    plaintext.zeroize();
    decoded
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::{
        WalConfig, WalRecoveryMemory, encrypted_manifest::EncryptedManifest,
        encrypted_manifest_stream,
    };
    use cognivium_envelope_crypto::{
        GeneratedDataKey, Header, KMS_CONTEXT_BYTES, KeyProvider, KeyProviderError, new_opener_for,
    };
    use std::io::Cursor;
    use std::sync::atomic::{AtomicUsize, Ordering};
    use zeroize::Zeroizing;

    const DATABASE: [u8; 16] = [1; 16];
    const DOMAIN: [u8; 16] = [2; 16];

    fn head() -> ManifestHead {
        ManifestHead {
            slot: 1,
            generation: 7,
            object_id: [3; 16],
            key_id: "arn:aws:kms:us-east-1:123456789012:key/abc".into(),
            file_bytes: 4096,
            header_digest: [4; 32],
            file_digest: [5; 32],
            durable_head: 19,
        }
    }

    fn sealer() -> Sealer {
        Sealer::new(
            head_identity(DATABASE, DOMAIN).unwrap(),
            "head-key",
            b"wrapped",
            Zeroizing::new([7; 32]),
        )
        .unwrap()
    }

    fn opener(sealer: &Sealer) -> Opener {
        let header = Header::decode_for(
            sealer.header().encoded(),
            head_identity(DATABASE, DOMAIN).unwrap(),
        )
        .unwrap();
        Opener::new(header, Zeroizing::new([7; 32])).unwrap()
    }

    #[test]
    fn trusted_root_derives_stable_head_identity_and_roundtrips() {
        let identity = head_identity(DATABASE, DOMAIN).unwrap();
        assert_eq!(identity.kind, ObjectKind::Control);
        assert_eq!(identity.generation, 1);
        assert_ne!(identity, head_identity([9; 16], DOMAIN).unwrap());
        assert_ne!(identity, head_identity(DATABASE, [9; 16]).unwrap());
        let sealer = sealer();
        let opener = opener(&sealer);
        let mut file = Vec::new();
        let bytes = seal_head_to(sealer, DATABASE, DOMAIN, &head(), 8192, &mut file).unwrap();
        assert_eq!(bytes, file.len());
        assert_eq!(
            open_head_from(&opener, DATABASE, DOMAIN, &mut file.as_slice(), bytes, 8192).unwrap(),
            head()
        );
    }

    #[test]
    fn wrong_root_rejects_before_disk_read_and_tamper_fails_closed() {
        let sealer = sealer();
        let opener = opener(&sealer);
        let mut file = Vec::new();
        seal_head_to(sealer, DATABASE, DOMAIN, &head(), 8192, &mut file).unwrap();
        let mut cursor = Cursor::new(file.clone());
        assert!(open_head_from(&opener, [9; 16], DOMAIN, &mut cursor, file.len(), 8192).is_err());
        assert_eq!(cursor.position(), 0);
        let original = file.clone();
        let last = file.len() - 1;
        file[last] ^= 1;
        assert!(
            open_head_from(
                &opener,
                DATABASE,
                DOMAIN,
                &mut file.as_slice(),
                file.len(),
                8192
            )
            .is_err()
        );
        file = original;
        file.push(0);
        assert!(
            open_head_from(
                &opener,
                DATABASE,
                DOMAIN,
                &mut file.as_slice(),
                file.len(),
                8192
            )
            .is_err()
        );
    }

    #[test]
    fn pointer_shape_and_budget_reject_before_write() {
        let mut invalid = head();
        invalid.slot = 2;
        let mut file = Vec::new();
        assert!(seal_head_to(sealer(), DATABASE, DOMAIN, &invalid, 8192, &mut file).is_err());
        assert!(file.is_empty());
        invalid = head();
        invalid.key_id = "x".repeat(MAX_KEY_ID_BYTES + 1);
        assert!(seal_head_to(sealer(), DATABASE, DOMAIN, &invalid, 8192, &mut file).is_err());
        invalid = head();
        invalid.file_bytes = 8193;
        assert!(seal_head_to(sealer(), DATABASE, DOMAIN, &invalid, 8192, &mut file).is_err());
        invalid = head();
        invalid.file_bytes = MIN_MANIFEST_FILE_BYTES - 1;
        assert!(seal_head_to(sealer(), DATABASE, DOMAIN, &invalid, 8192, &mut file).is_err());
        invalid = head();
        invalid.header_digest = [0; 32];
        assert!(seal_head_to(sealer(), DATABASE, DOMAIN, &invalid, 8192, &mut file).is_err());
        assert!(file.is_empty());
        assert!(!format!("{:?}", head()).contains("arn:aws:kms"));
    }

    #[test]
    fn wrong_root_or_key_rejects_before_kms_decrypt() {
        struct CountingProvider(AtomicUsize);
        impl KeyProvider for CountingProvider {
            fn generate_data_key(
                &self,
                _: &str,
                _: &[u8; KMS_CONTEXT_BYTES],
            ) -> std::result::Result<GeneratedDataKey, KeyProviderError> {
                Err(KeyProviderError::Unavailable)
            }

            fn decrypt_data_key(
                &self,
                _: &str,
                _: &[u8],
                context: &[u8; KMS_CONTEXT_BYTES],
            ) -> std::result::Result<Zeroizing<[u8; 32]>, KeyProviderError> {
                assert_eq!(
                    *context,
                    head_identity(DATABASE, DOMAIN).unwrap().kms_context()
                );
                self.0.fetch_add(1, Ordering::Relaxed);
                Ok(Zeroizing::new([7; 32]))
            }
        }
        let provider = CountingProvider(AtomicUsize::new(0));
        let sealer = sealer();
        let header = sealer.header().encoded();
        assert!(
            new_opener_for(
                &provider,
                "head-key",
                head_identity([9; 16], DOMAIN).unwrap(),
                header
            )
            .is_err()
        );
        assert!(
            new_opener_for(
                &provider,
                "wrong-key",
                head_identity(DATABASE, DOMAIN).unwrap(),
                header
            )
            .is_err()
        );
        assert_eq!(provider.0.load(Ordering::Relaxed), 0);
        new_opener_for(
            &provider,
            "head-key",
            head_identity(DATABASE, DOMAIN).unwrap(),
            header,
        )
        .unwrap();
        assert_eq!(provider.0.load(Ordering::Relaxed), 1);
    }

    #[test]
    fn trusted_root_to_pointer_to_manifest_identity_chain() {
        let config = WalConfig::default();
        let manifest_identity = ObjectIdentity {
            database_id: DATABASE,
            security_domain: DOMAIN,
            object_id: [9; 16],
            generation: 7,
            kind: ObjectKind::Control,
        };
        let manifest_sealer = Sealer::new(
            manifest_identity,
            "manifest-key",
            b"wrapped",
            Zeroizing::new([11; 32]),
        )
        .unwrap();
        let manifest_header = manifest_sealer.header().encoded().to_vec();
        let payload = serde_json::to_vec(&serde_json::json!({
            "format_version": 4,
            "generation": 7,
            "database_id": vec![1_u8; 16],
            "security_domain": vec![2_u8; 16],
            "sealed": [],
            "unresolved_commits": [],
            "settlement": null,
            "current": {
                "id": 1,
                "generation": 7,
                "object_id": vec![3_u8; 16],
                "key_id": "data-key",
                "first_commit_seq": 1,
                "header_digest": {"algorithm":"blake3", "value":"00".repeat(32)},
                "witness_header_digest": {"algorithm":"blake3", "value":"11".repeat(32)}
            },
            "durable_head": 0,
            "retention_anchor": null
        }))
        .unwrap();
        let mut manifest_file = Vec::new();
        encrypted_manifest_stream::seal_to(
            manifest_sealer,
            &payload,
            config.max_manifest_bytes,
            &mut manifest_file,
        )
        .unwrap();
        let head = ManifestHead {
            slot: 0,
            generation: manifest_identity.generation,
            object_id: manifest_identity.object_id,
            key_id: "manifest-key".into(),
            file_bytes: manifest_file.len() as u64,
            header_digest: *blake3::hash(&manifest_header).as_bytes(),
            file_digest: *blake3::hash(&manifest_file).as_bytes(),
            durable_head: 0,
        };
        let head_sealer = sealer();
        let head_opener = opener(&head_sealer);
        let mut head_file = Vec::new();
        seal_head_to(
            head_sealer,
            DATABASE,
            DOMAIN,
            &head,
            config.max_manifest_bytes,
            &mut head_file,
        )
        .unwrap();
        let trusted = open_head_from(
            &head_opener,
            DATABASE,
            DOMAIN,
            &mut head_file.as_slice(),
            head_file.len(),
            config.max_manifest_bytes,
        )
        .unwrap();
        assert_eq!(
            trusted.file_digest,
            *blake3::hash(&manifest_file).as_bytes()
        );
        assert_eq!(
            trusted.header_digest,
            *blake3::hash(&manifest_header).as_bytes()
        );
        let expected_manifest = ObjectIdentity {
            object_id: trusted.object_id,
            generation: trusted.generation,
            ..manifest_identity
        };
        let header = Header::decode_for(&manifest_header, expected_manifest).unwrap();
        assert_eq!(header.key_id(), trusted.key_id);
        let manifest_opener = Opener::new(header, Zeroizing::new([11; 32])).unwrap();
        let memory = WalRecoveryMemory::standalone(config.recovery_memory_hard_bytes);
        let verified = encrypted_manifest_stream::open_from(
            &manifest_opener,
            &mut manifest_file.as_slice(),
            manifest_file.len(),
            config.max_manifest_bytes,
            &memory,
        )
        .unwrap();
        let decoded =
            EncryptedManifest::decode_plaintext(&verified.bytes, &config, DATABASE, DOMAIN)
                .unwrap();
        assert_eq!(decoded.current.id, 1);
    }
}
