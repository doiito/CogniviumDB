use cognivium_page_codec::PageCodecRuntime;
use cognivium_resource_governor::{DeviceIoGovernor, IoContext};

use crate::{RecoveryPackCapacityCounters, RecoveryPackNamespaceCounters};

/// Explicit resources shared by recovery-pack readers and writers.
#[derive(Debug, Clone, Copy)]
pub struct RecoveryPackResources<'a> {
    pub(crate) device_io: &'a DeviceIoGovernor,
    pub(crate) context: IoContext,
    pub(crate) page_codecs: &'a PageCodecRuntime,
    pub(crate) capacity_counters: Option<&'a RecoveryPackCapacityCounters>,
    pub(crate) namespace_counters: Option<&'a RecoveryPackNamespaceCounters>,
}

impl<'a> RecoveryPackResources<'a> {
    pub const fn new(
        device_io: &'a DeviceIoGovernor,
        context: IoContext,
        page_codecs: &'a PageCodecRuntime,
    ) -> Self {
        Self {
            device_io,
            context,
            page_codecs,
            capacity_counters: None,
            namespace_counters: None,
        }
    }

    pub const fn with_capacity_counters(
        mut self,
        counters: &'a RecoveryPackCapacityCounters,
    ) -> Self {
        self.capacity_counters = Some(counters);
        self
    }

    pub const fn with_namespace_counters(
        mut self,
        counters: &'a RecoveryPackNamespaceCounters,
    ) -> Self {
        self.namespace_counters = Some(counters);
        self
    }
}
