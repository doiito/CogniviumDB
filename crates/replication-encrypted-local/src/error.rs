use std::io;

use cognivium_common::StableError;
use cognivium_envelope_crypto::{CryptoError, KeyError, KeyProviderError};

pub(crate) fn limit(message: impl Into<String>) -> StableError {
    StableError::new("REPLICATION_ENCRYPTED_LIMIT", message)
}

pub(crate) fn corrupt(message: impl Into<String>) -> StableError {
    StableError::new("REPLICATION_ENCRYPTED_CORRUPT", message)
}

pub(crate) fn allocation(message: impl Into<String>) -> StableError {
    StableError {
        code: "MEMORY_ALLOCATION_FAILED".into(),
        message: message.into(),
        retryable: true,
    }
}

pub(crate) fn io_error(error: io::Error) -> StableError {
    if let Some(stable) = error
        .get_ref()
        .and_then(|source| source.downcast_ref::<StableError>())
    {
        return stable.clone();
    }
    StableError::new(
        "REPLICATION_ENCRYPTED_IO",
        "encrypted replication package I/O failed",
    )
}

pub(crate) fn key_error(error: KeyError) -> StableError {
    match error {
        KeyError::Provider(KeyProviderError::Unavailable) => StableError {
            code: "REPLICATION_ENCRYPTION_RETRY".into(),
            message: "encrypted replication key service is unavailable".into(),
            retryable: true,
        },
        KeyError::Provider(KeyProviderError::AccessDenied) => StableError::new(
            "REPLICATION_KEY_DENIED",
            "encrypted replication key access was denied",
        ),
        KeyError::Crypto(CryptoError::AllocationFailed) => {
            allocation("encrypted replication key allocation failed")
        }
        KeyError::Crypto(CryptoError::RandomUnavailable) => StableError {
            code: "REPLICATION_RANDOM_UNAVAILABLE".into(),
            message: "encrypted replication randomness is unavailable".into(),
            retryable: true,
        },
        _ => corrupt("encrypted replication key identity or response is invalid"),
    }
}

pub(crate) fn crypto_error(error: CryptoError) -> StableError {
    match error {
        CryptoError::AllocationFailed => {
            allocation("encrypted replication frame allocation failed")
        }
        CryptoError::RandomUnavailable => StableError {
            code: "REPLICATION_RANDOM_UNAVAILABLE".into(),
            message: "encrypted replication randomness is unavailable".into(),
            retryable: true,
        },
        CryptoError::LimitExceeded => limit("encrypted replication frame exceeds its limit"),
        _ => corrupt("encrypted replication frame authentication failed"),
    }
}
