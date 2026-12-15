use cognivium_common::{Result, StableError};

use crate::framed_object::maximum_physical_bytes;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct EncryptedReplicationConfig {
    pub max_reference_entries: usize,
    pub max_staging_entries: usize,
    pub max_catalog_entries: usize,
    pub max_term_transitions_per_catalog_entry: usize,
    pub max_orphan_entries: usize,
    pub max_dependency_objects: usize,
    pub max_logical_manifest_bytes: u64,
    pub max_physical_manifest_bytes: u64,
    pub max_locator_bytes: u64,
    pub max_control_bytes: u64,
    pub max_catalog_entry_bytes: u64,
    pub max_catalog_bytes: u64,
    pub max_backup_anchor_bytes: u64,
    pub max_backup_files: usize,
    pub max_backup_bytes: u64,
    pub max_payload_bytes: u64,
    pub max_path_bytes: usize,
    pub max_allowed_key_ids: usize,
    pub capacity_emergency_reserve_bytes: u64,
}

impl Default for EncryptedReplicationConfig {
    fn default() -> Self {
        Self {
            max_reference_entries: 100_000,
            max_staging_entries: 1024,
            max_catalog_entries: 100_000,
            max_term_transitions_per_catalog_entry: 1024,
            max_orphan_entries: 1024,
            max_dependency_objects: 300_002,
            max_logical_manifest_bytes: 8 * 1024 * 1024,
            max_physical_manifest_bytes: 32 * 1024 * 1024,
            max_locator_bytes: 16 * 1024 * 1024,
            max_control_bytes: 1024 * 1024,
            max_catalog_entry_bytes: 20 * 1024 * 1024,
            max_catalog_bytes: 64 * 1024 * 1024 * 1024,
            max_backup_anchor_bytes: 20 * 1024 * 1024,
            max_backup_files: 300_008,
            max_backup_bytes: 1024 * 1024 * 1024 * 1024,
            max_payload_bytes: 64 * 1024 * 1024 * 1024,
            max_path_bytes: 4096,
            max_allowed_key_ids: 17,
            capacity_emergency_reserve_bytes: 1024 * 1024 * 1024,
        }
    }
}

impl EncryptedReplicationConfig {
    pub fn validate(self) -> Result<Self> {
        if !(1..=100_000).contains(&self.max_reference_entries)
            || !(1..=100_000).contains(&self.max_staging_entries)
            || !(1..=100_000).contains(&self.max_catalog_entries)
            || self.max_reference_entries < self.max_catalog_entries
            || !(1..=100_000).contains(&self.max_term_transitions_per_catalog_entry)
            || !(1..=100_000).contains(&self.max_orphan_entries)
            || !(1..=300_002).contains(&self.max_dependency_objects)
            || self.max_logical_manifest_bytes == 0
            || self.max_physical_manifest_bytes < self.max_logical_manifest_bytes
            || self.max_locator_bytes < self.max_logical_manifest_bytes
            || self.max_control_bytes == 0
            || self.max_catalog_entry_bytes < self.max_locator_bytes
            || self.max_catalog_bytes < self.max_catalog_entry_bytes
            || self.max_backup_anchor_bytes < self.max_locator_bytes
            || !(4..=300_008).contains(&self.max_backup_files)
            || self.max_backup_bytes < self.max_payload_bytes
            || self.max_payload_bytes == 0
            || !(256..=1024 * 1024).contains(&self.max_path_bytes)
            || !(1..=17).contains(&self.max_allowed_key_ids)
        {
            return Err(config_error(
                "encrypted replication package limits are invalid",
            ));
        }
        maximum_physical_bytes(self.max_payload_bytes)
            .map_err(|_| config_error("encrypted replication payload physical bound overflows"))?;
        maximum_physical_bytes(self.max_physical_manifest_bytes)
            .map_err(|_| config_error("encrypted replication manifest physical bound overflows"))?;
        Ok(self)
    }
}

fn config_error(message: &str) -> StableError {
    StableError::new("REPLICATION_ENCRYPTED_CONFIG", message)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn defaults_are_valid_and_each_independent_limit_is_enforced() {
        let defaults = EncryptedReplicationConfig::default();
        assert_eq!(defaults.validate().unwrap(), defaults);
        for invalid in [
            EncryptedReplicationConfig {
                max_reference_entries: 0,
                ..defaults
            },
            EncryptedReplicationConfig {
                max_reference_entries: 100_001,
                ..defaults
            },
            EncryptedReplicationConfig {
                max_staging_entries: 0,
                ..defaults
            },
            EncryptedReplicationConfig {
                max_catalog_entries: 0,
                ..defaults
            },
            EncryptedReplicationConfig {
                max_reference_entries: defaults.max_catalog_entries - 1,
                ..defaults
            },
            EncryptedReplicationConfig {
                max_term_transitions_per_catalog_entry: 0,
                ..defaults
            },
            EncryptedReplicationConfig {
                max_orphan_entries: 0,
                ..defaults
            },
            EncryptedReplicationConfig {
                max_dependency_objects: 0,
                ..defaults
            },
            EncryptedReplicationConfig {
                max_physical_manifest_bytes: defaults.max_logical_manifest_bytes - 1,
                ..defaults
            },
            EncryptedReplicationConfig {
                max_locator_bytes: defaults.max_logical_manifest_bytes - 1,
                ..defaults
            },
            EncryptedReplicationConfig {
                max_payload_bytes: 0,
                ..defaults
            },
            EncryptedReplicationConfig {
                max_control_bytes: 0,
                ..defaults
            },
            EncryptedReplicationConfig {
                max_catalog_entry_bytes: defaults.max_locator_bytes - 1,
                ..defaults
            },
            EncryptedReplicationConfig {
                max_catalog_bytes: defaults.max_catalog_entry_bytes - 1,
                ..defaults
            },
            EncryptedReplicationConfig {
                max_backup_anchor_bytes: 0,
                ..defaults
            },
            EncryptedReplicationConfig {
                max_backup_files: 3,
                ..defaults
            },
            EncryptedReplicationConfig {
                max_backup_bytes: defaults.max_payload_bytes - 1,
                ..defaults
            },
            EncryptedReplicationConfig {
                max_path_bytes: 255,
                ..defaults
            },
            EncryptedReplicationConfig {
                max_allowed_key_ids: 18,
                ..defaults
            },
        ] {
            assert_eq!(
                invalid.validate().unwrap_err().code,
                "REPLICATION_ENCRYPTED_CONFIG"
            );
        }
    }

    #[test]
    fn package_member_path_limit_has_an_exact_boundary() {
        let root = std::path::PathBuf::from(format!("/private/{}", "r".repeat(128)));
        let longest = root
            .join("packages")
            .join(format!("p-{}-r-{}", "0".repeat(64), "0".repeat(64)))
            .join("PHYSICAL-MANIFEST.enc")
            .as_os_str()
            .as_encoded_bytes()
            .len();
        let exact = EncryptedReplicationConfig {
            max_path_bytes: longest,
            ..EncryptedReplicationConfig::default()
        };
        super::super::store::validate_store_paths(&root, exact).unwrap();
        assert_eq!(
            super::super::store::validate_store_paths(
                &root,
                EncryptedReplicationConfig {
                    max_path_bytes: longest - 1,
                    ..exact
                },
            )
            .unwrap_err()
            .code,
            "REPLICATION_ENCRYPTED_LIMIT"
        );
    }
}
