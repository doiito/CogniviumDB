use cognivium_common::SharedMemoryBudget;
use cognivium_page_codec::PageCodecRuntime;

use super::PagedRetentionResources;
use crate::build::{LocatorScratchReadLimits, RetentionBuildResources};
use crate::factory::PagedRetentionOpenFactory;
use crate::generation::RetentionScrubResources;

#[test]
fn retention_resources_accept_codec_child_but_reject_siblings_and_unrelated_accounts() {
    let root = SharedMemoryBudget::new(1024 * 1024);
    let codec_pool = root.child(128 * 1024);
    let codecs = PageCodecRuntime::with_builtins(codec_pool.clone()).unwrap();
    let reads = LocatorScratchReadLimits {
        maximum_read_calls: 100,
        maximum_read_bytes: 1024 * 1024,
    };
    let resources = PagedRetentionResources::new(root.clone(), codecs.clone()).unwrap();
    RetentionBuildResources::new(root.clone(), codecs.clone(), reads).unwrap();
    RetentionScrubResources::new(root.clone(), codecs.clone()).unwrap();
    for wrong in [
        root.child(1024 * 1024),
        SharedMemoryBudget::new(1024 * 1024),
    ] {
        assert!(PagedRetentionResources::new(wrong.clone(), codecs.clone()).is_err());
        assert!(RetentionBuildResources::new(wrong.clone(), codecs.clone(), reads).is_err());
        assert!(RetentionScrubResources::new(wrong, codecs.clone()).is_err());
    }
    let factory = PagedRetentionOpenFactory::new(resources).unwrap();
    assert!(root.usage().used > 0);
    assert_eq!(codec_pool.usage().used, 0);
    assert_eq!(codecs.memory_snapshot().sessions.used, 0);
    drop(factory);
    assert_eq!(root.usage().used, 0);
}
