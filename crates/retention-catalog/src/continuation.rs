//! Fixed-size authenticated transport of the existing bounded page position.

use std::sync::Arc;

use cognivium_common::{Result, StableError};
use cognivium_retention_api::{
    RETENTION_CONTINUATION_VERSION, RetentionCatalogContinuation, RetentionLifecycleState,
};
use cognivium_types::Generation;
use uuid::Uuid;

use super::{RetentionCatalog, RetentionCatalogCursor};

pub(super) struct CursorSigner {
    epoch: [u8; 16],
    key: [u8; 32],
}

impl Default for CursorSigner {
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

impl std::fmt::Debug for CursorSigner {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        formatter.write_str("CursorSigner { secrets: redacted }")
    }
}

impl CursorSigner {
    #[cfg(test)]
    fn authenticate(&self, position: &RetentionCatalogContinuation) -> blake3::Hash {
        self.authenticate_scoped(position, None)
    }

    fn authenticate_scoped(
        &self,
        position: &RetentionCatalogContinuation,
        scope: Option<&[u8; 32]>,
    ) -> blake3::Hash {
        let mut hasher = blake3::Hasher::new_keyed(&self.key);
        hasher.update(b"cognivium-retention-catalog-cursor-v1\0");
        hasher.update(&position.version.to_be_bytes());
        hasher.update(&position.catalog_epoch);
        hasher.update(&position.revision.to_be_bytes());
        hasher.update(&position.after_generation.to_be_bytes());
        hasher.update(&[match position.state {
            None => 0,
            Some(RetentionLifecycleState::Building) => 1,
            Some(RetentionLifecycleState::Ready) => 2,
            Some(RetentionLifecycleState::Active) => 3,
            Some(RetentionLifecycleState::Retired) => 4,
            Some(RetentionLifecycleState::Reclaimed) => 5,
            Some(RetentionLifecycleState::Failed) => 6,
        }]);
        if let Some(scope) = scope {
            hasher.update(b"\0retention-authorized-read-scope-v1\0");
            hasher.update(scope);
        }
        hasher.finalize()
    }
}

impl RetentionCatalog {
    /// Exports a current position without exposing an Arc, config, path or MAC
    /// key. A concurrent catalog mutation rejects the whole export, not a mix
    /// of rows from one revision and a continuation from another.
    pub fn export_cursor(
        &self,
        cursor: &RetentionCatalogCursor,
    ) -> Result<RetentionCatalogContinuation> {
        self.export_cursor_with_scope(cursor, None)
    }

    /// Public transports bind the continuation to a trusted authorization
    /// scope. A scoped token cannot resume on the unscoped/internal path.
    pub fn export_scoped_cursor(
        &self,
        cursor: &RetentionCatalogCursor,
        scope: &[u8; 32],
    ) -> Result<RetentionCatalogContinuation> {
        self.export_cursor_with_scope(cursor, Some(scope))
    }

    fn export_cursor_with_scope(
        &self,
        cursor: &RetentionCatalogCursor,
        scope: Option<&[u8; 32]>,
    ) -> Result<RetentionCatalogContinuation> {
        if !Arc::ptr_eq(&self.identity, &cursor.identity) {
            return Err(cursor_error());
        }
        let state = self.try_read()?;
        if state.summary.revision != cursor.revision || !state.entries.contains_key(&cursor.after) {
            return Err(cursor_error());
        }
        let mut position = RetentionCatalogContinuation {
            version: RETENTION_CONTINUATION_VERSION,
            catalog_epoch: self.cursor_signer.epoch,
            revision: cursor.revision,
            after_generation: cursor.after.0,
            state: cursor.filter,
            authentication: [0; 32],
        };
        position.authentication = *self
            .cursor_signer
            .authenticate_scoped(&position, scope)
            .as_bytes();
        Ok(position)
    }

    /// Authenticates untrusted transport data before returning the original
    /// process-local cursor. The subsequent page call still checks its filter,
    /// identity and revision and consumes the original caller's resource budget.
    pub fn resume_cursor(
        &self,
        position: &RetentionCatalogContinuation,
    ) -> Result<RetentionCatalogCursor> {
        self.resume_cursor_with_scope(position, None)
    }

    pub fn resume_scoped_cursor(
        &self,
        position: &RetentionCatalogContinuation,
        scope: &[u8; 32],
    ) -> Result<RetentionCatalogCursor> {
        self.resume_cursor_with_scope(position, Some(scope))
    }

    fn resume_cursor_with_scope(
        &self,
        position: &RetentionCatalogContinuation,
        scope: Option<&[u8; 32]>,
    ) -> Result<RetentionCatalogCursor> {
        if position.version != RETENTION_CONTINUATION_VERSION
            || position.catalog_epoch != self.cursor_signer.epoch
            || position.after_generation == 0
            // Hash equality is constant-time; do not compare raw MAC arrays.
            || blake3::Hash::from_bytes(position.authentication)
                != self.cursor_signer.authenticate_scoped(position, scope)
        {
            return Err(cursor_error());
        }
        let state = self.try_read()?;
        let after = Generation(position.after_generation);
        if state.summary.revision != position.revision || !state.entries.contains_key(&after) {
            return Err(cursor_error());
        }
        Ok(RetentionCatalogCursor {
            identity: self.identity.clone(),
            revision: position.revision,
            filter: position.state,
            after,
        })
    }
}

fn cursor_error() -> StableError {
    StableError::new(
        "RETENTION_CATALOG_CURSOR",
        "retention continuation is invalid, expired or belongs to another catalog",
    )
}

#[cfg(test)]
mod mac_tests;
