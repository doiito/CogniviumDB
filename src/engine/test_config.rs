use std::path::Path;

use cognivium_storage_local::LocalStorageConfig;

use super::DatabaseConfig;

const FIXTURE_SEGMENT_BYTES: usize = 16 * 1024 * 1024;

pub(super) fn bounded_storage_fixture(config: &mut LocalStorageConfig) {
    config.columnar.max_segment_bytes = FIXTURE_SEGMENT_BYTES;
    config.columnar.max_cached_row_group_bytes = FIXTURE_SEGMENT_BYTES;
    config.columnar.max_row_group_bytes = FIXTURE_SEGMENT_BYTES;
    config.columnar.max_column_bytes = FIXTURE_SEGMENT_BYTES;
    config.max_base_segment_bytes = FIXTURE_SEGMENT_BYTES;
    config.base_segment_target_bytes = FIXTURE_SEGMENT_BYTES / 2;
}

pub(super) fn bounded_database_fixture(data_dir: &Path) -> DatabaseConfig {
    let mut config = DatabaseConfig::new(data_dir);
    bounded_storage_fixture(&mut config.storage);
    config
}
