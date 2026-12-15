//! Exact root wire protocol. Parsing bytes grants no filesystem ownership or
//! permission to publish records; each persistent owner checks its real root.
use crate::{Result, StableError};

pub const ENCRYPTED_ROOT_V2: &[u8; 50] = b"cogniviumdb\nformat=2\nwal=4\nencryption=aes-256-gcm\n";
pub const ENCRYPTED_ROOT_V3: &[u8; 50] = b"cogniviumdb\nformat=3\nwal=4\nencryption=aes-256-gcm\n";
pub const CURRENT_ENCRYPTED_ROOT: &[u8; 50] = ENCRYPTED_ROOT_V3;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum EncryptedRootFormat {
    LegacyV2,
    RetentionV3,
}

impl EncryptedRootFormat {
    pub fn decode(bytes: &[u8]) -> Result<Self> {
        if bytes == ENCRYPTED_ROOT_V2 {
            Ok(Self::LegacyV2)
        } else if bytes == ENCRYPTED_ROOT_V3 {
            Ok(Self::RetentionV3)
        } else {
            Err(StableError::new(
                "INCOMPATIBLE_FORMAT",
                "unsupported encrypted database root format",
            ))
        }
    }

    pub const fn encoded(self) -> &'static [u8; 50] {
        match self {
            Self::LegacyV2 => ENCRYPTED_ROOT_V2,
            Self::RetentionV3 => ENCRYPTED_ROOT_V3,
        }
    }

    pub const fn supports_encrypted_retention(self) -> bool {
        matches!(self, Self::RetentionV3)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn canonical_markers_preserve_legacy_and_advertise_retention() {
        let old = EncryptedRootFormat::decode(ENCRYPTED_ROOT_V2).unwrap();
        let new = EncryptedRootFormat::decode(CURRENT_ENCRYPTED_ROOT).unwrap();
        assert_eq!(old.encoded(), ENCRYPTED_ROOT_V2);
        assert_eq!(new.encoded(), ENCRYPTED_ROOT_V3);
        assert!(!old.supports_encrypted_retention());
        assert!(new.supports_encrypted_retention());
    }

    #[test]
    fn truncation_trailing_and_unknown_versions_never_grant_capabilities() {
        for wire in [ENCRYPTED_ROOT_V2, ENCRYPTED_ROOT_V3] {
            for length in 0..wire.len() {
                assert_eq!(
                    EncryptedRootFormat::decode(&wire[..length])
                        .unwrap_err()
                        .code,
                    "INCOMPATIBLE_FORMAT"
                );
            }
            let mut trailing = wire.to_vec();
            trailing.push(b'\n');
            assert!(EncryptedRootFormat::decode(&trailing).is_err());
            for version in b'0'..=b'9' {
                let mut bytes = *wire;
                bytes[19] = version;
                assert_eq!(
                    EncryptedRootFormat::decode(&bytes).is_ok(),
                    matches!(version, b'2' | b'3')
                );
            }
        }
    }

    #[test]
    fn changing_any_nonversion_byte_is_rejected() {
        for wire in [ENCRYPTED_ROOT_V2, ENCRYPTED_ROOT_V3] {
            for offset in 0..wire.len() {
                let mut bytes = *wire;
                bytes[offset] ^= 0x80;
                assert!(EncryptedRootFormat::decode(&bytes).is_err());
            }
        }
    }

    #[test]
    fn plaintext_marker_is_not_an_encrypted_capability() {
        assert!(EncryptedRootFormat::decode(b"cogniviumdb\nformat=1\nwal=1\n").is_err());
    }
}
