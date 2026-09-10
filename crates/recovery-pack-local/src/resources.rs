use cognivium_page_codec::PageCodecRuntime;
use cognivium_resource_governor::{DeviceIoGovernor, IoContext};

/// Explicit resources shared by recovery-pack readers and writers.
#[derive(Debug, Clone, Copy)]
pub struct RecoveryPackResources<'a> {
    pub(crate) device_io: &'a DeviceIoGovernor,
    pub(crate) context: IoContext,
    pub(crate) page_codecs: &'a PageCodecRuntime,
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
        }
    }
}
