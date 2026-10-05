//! Immutable identities for the control files actually encoded by this crate.

/// Stable identifiers. New members must receive a new tag, never reuse one.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
#[repr(u8)]
pub enum ControlFormatKind {
    Plan = 1,
    Workload = 2,
    Event = 3,
    Request = 4,
    Receipt = 5,
    Diagnostic = 6,
    AuthorityState = 7,
    FinalReport = 8,
    Owner = 9,
}

/// Owner has no minor field: its second header integer is its byte length.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ControlFormatVersion {
    Major(u16),
    MajorMinor { major: u16, minor: u16 },
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ControlFormatLayout {
    FixedBinary { bytes: u32 },
    BoundedCanonicalJson { maximum_bytes: u32 },
}

/// A value describing a format, not a replaceable codec registration.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct ControlFormatDescriptor {
    pub kind: ControlFormatKind,
    pub version: ControlFormatVersion,
    pub layout: ControlFormatLayout,
}

impl ControlFormatDescriptor {
    pub const fn major(self) -> u16 {
        match self.version {
            ControlFormatVersion::Major(major) | ControlFormatVersion::MajorMinor { major, .. } => {
                major
            }
        }
    }

    pub const fn minor(self) -> Option<u16> {
        match self.version {
            ControlFormatVersion::Major(_) => None,
            ControlFormatVersion::MajorMinor { minor, .. } => Some(minor),
        }
    }

    pub(crate) const fn fixed_bytes(self) -> usize {
        match self.layout {
            ControlFormatLayout::FixedBinary { bytes } => bytes as usize,
            ControlFormatLayout::BoundedCanonicalJson { .. } => {
                panic!("JSON format does not have a fixed byte length")
            }
        }
    }

    pub(crate) const fn maximum_bytes(self) -> usize {
        match self.layout {
            ControlFormatLayout::FixedBinary { bytes }
            | ControlFormatLayout::BoundedCanonicalJson {
                maximum_bytes: bytes,
            } => bytes as usize,
        }
    }
}

const fn fixed(
    kind: ControlFormatKind,
    major: u16,
    minor: u16,
    bytes: u32,
) -> ControlFormatDescriptor {
    ControlFormatDescriptor {
        kind,
        version: ControlFormatVersion::MajorMinor { major, minor },
        layout: ControlFormatLayout::FixedBinary { bytes },
    }
}

pub(crate) const PLAN: ControlFormatDescriptor = fixed(ControlFormatKind::Plan, 1, 1, 512);
pub(crate) const WORKLOAD: ControlFormatDescriptor = fixed(ControlFormatKind::Workload, 1, 0, 512);
pub(crate) const EVENT: ControlFormatDescriptor = fixed(ControlFormatKind::Event, 1, 2, 13_312);
pub(crate) const REQUEST: ControlFormatDescriptor = fixed(ControlFormatKind::Request, 1, 0, 512);
pub(crate) const RECEIPT: ControlFormatDescriptor = fixed(ControlFormatKind::Receipt, 1, 1, 13_312);
pub(crate) const DIAGNOSTIC: ControlFormatDescriptor =
    fixed(ControlFormatKind::Diagnostic, 1, 0, 512);
pub(crate) const AUTHORITY_STATE: ControlFormatDescriptor =
    fixed(ControlFormatKind::AuthorityState, 1, 0, 1_024);
pub(crate) const FINAL_REPORT: ControlFormatDescriptor = ControlFormatDescriptor {
    kind: ControlFormatKind::FinalReport,
    version: ControlFormatVersion::MajorMinor { major: 1, minor: 1 },
    layout: ControlFormatLayout::BoundedCanonicalJson {
        maximum_bytes: 131_072,
    },
};
pub(crate) const OWNER: ControlFormatDescriptor = ControlFormatDescriptor {
    kind: ControlFormatKind::Owner,
    version: ControlFormatVersion::Major(1),
    layout: ControlFormatLayout::FixedBinary { bytes: 64 },
};

const DESCRIPTORS: [ControlFormatDescriptor; 9] = [
    PLAN,
    WORKLOAD,
    EVENT,
    REQUEST,
    RECEIPT,
    DIAGNOSTIC,
    AUTHORITY_STATE,
    FINAL_REPORT,
    OWNER,
];

/// Fixed tag order, independent of host architecture and runtime configuration.
pub const fn control_format_descriptors() -> &'static [ControlFormatDescriptor; 9] {
    &DESCRIPTORS
}

/// O(1) metadata hash. This is not a payload integrity or compatibility check.
pub fn control_formats_digest() -> [u8; 32] {
    digest_descriptors(&DESCRIPTORS)
}

fn digest_descriptors(descriptors: &[ControlFormatDescriptor; 9]) -> [u8; 32] {
    let mut hasher = blake3::Hasher::new();
    hasher.update(b"cognivium-soak-control-format-set-v1\0");
    hasher.update(&9_u32.to_le_bytes());
    for descriptor in descriptors {
        hasher.update(&[descriptor.kind as u8]);
        match descriptor.version {
            ControlFormatVersion::Major(major) => {
                hasher.update(&[1]);
                hasher.update(&major.to_le_bytes());
            }
            ControlFormatVersion::MajorMinor { major, minor } => {
                hasher.update(&[2]);
                hasher.update(&major.to_le_bytes());
                hasher.update(&minor.to_le_bytes());
            }
        }
        let (tag, length) = match descriptor.layout {
            ControlFormatLayout::FixedBinary { bytes } => (1, bytes),
            ControlFormatLayout::BoundedCanonicalJson { maximum_bytes } => (2, maximum_bytes),
        };
        hasher.update(&[tag]);
        hasher.update(&length.to_le_bytes());
    }
    *hasher.finalize().as_bytes()
}

#[cfg(test)]
mod tests;
