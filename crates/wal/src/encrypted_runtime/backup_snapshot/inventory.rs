use super::*;

/// Names are local to the authenticated WAL directory; no arbitrary paths.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum EncryptedWalBackupFileName {
    Head,
    Manifest0,
    Manifest1,
    Segment(u64),
    Witness(u64),
}
impl fmt::Display for EncryptedWalBackupFileName {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Head => f.write_str("MANIFEST.head"),
            Self::Manifest0 => f.write_str("MANIFEST-0.enc"),
            Self::Manifest1 => f.write_str("MANIFEST-1.enc"),
            Self::Segment(id) => write!(f, "WAL-{id:06}.enc"),
            Self::Witness(id) => write!(f, "WITNESS-{id:06}.enc"),
        }
    }
}

/// One authenticated physical input. A missing pinned input means an immutable
/// name protected by this snapshot's history lease, to open sequentially and
/// verify against the exact bytes/digest during copying. Pinned complete files
/// and committed prefixes must use their original readonly positioned source.
pub struct EncryptedWalBackupFile<'a> {
    name: EncryptedWalBackupFileName,
    bytes: u64,
    digest: [u8; 32],
    prefix: bool,
    source: Option<&'a dyn PositionedRead>,
}
impl fmt::Debug for EncryptedWalBackupFile<'_> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("EncryptedWalBackupFile")
            .field("bytes", &self.bytes)
            .field("prefix", &self.prefix)
            .field("pinned", &self.source.is_some())
            .finish_non_exhaustive()
    }
}
impl<'a> EncryptedWalBackupFile<'a> {
    pub const fn name(&self) -> EncryptedWalBackupFileName {
        self.name
    }
    pub const fn bytes(&self) -> u64 {
        self.bytes
    }
    pub const fn digest(&self) -> [u8; 32] {
        self.digest
    }
    pub const fn is_prefix(&self) -> bool {
        self.prefix
    }
    pub fn pinned_source(&self) -> Option<&'a dyn PositionedRead> {
        self.source
    }
}

pub(super) struct Files<'a> {
    snapshot: &'a AuthenticatedEncryptedWalBackupSnapshot,
    index: usize,
}
impl<'a> Files<'a> {
    pub(super) const fn new(snapshot: &'a AuthenticatedEncryptedWalBackupSnapshot) -> Self {
        Self { snapshot, index: 0 }
    }
}
impl<'a> Iterator for Files<'a> {
    type Item = EncryptedWalBackupFile<'a>;
    fn next(&mut self) -> Option<Self::Item> {
        let s = self.snapshot;
        let name = EncryptedWalBackupFileName::Head;
        let file = match self.index {
            0 => EncryptedWalBackupFile {
                name,
                bytes: s.control.head_bytes(),
                digest: s.control.head_digest(),
                prefix: false,
                source: Some(s.control.head_source()),
            },
            1 => EncryptedWalBackupFile {
                name: if s.control.slot_name() == "MANIFEST-0.enc" {
                    EncryptedWalBackupFileName::Manifest0
                } else {
                    EncryptedWalBackupFileName::Manifest1
                },
                bytes: s.control.slot_bytes(),
                digest: s.control.slot_digest(),
                prefix: false,
                source: Some(s.control.slot_source()),
            },
            index => {
                let item = index - 2;
                let witness = item % 2 == 1;
                let pair = item / 2;
                if let Some(proof) = s.sealed.get(pair) {
                    EncryptedWalBackupFile {
                        name: if witness {
                            EncryptedWalBackupFileName::Witness(proof.id)
                        } else {
                            EncryptedWalBackupFileName::Segment(proof.id)
                        },
                        bytes: if witness {
                            proof.witness_bytes
                        } else {
                            proof.segment_bytes
                        },
                        digest: if witness {
                            proof.witness_digest
                        } else {
                            proof.segment_digest
                        },
                        prefix: false,
                        source: None,
                    }
                } else if pair == s.sealed.len() {
                    let id = s.control.manifest().current.id;
                    EncryptedWalBackupFile {
                        name: if witness {
                            EncryptedWalBackupFileName::Witness(id)
                        } else {
                            EncryptedWalBackupFileName::Segment(id)
                        },
                        bytes: if witness {
                            s.current.witness_bytes()
                        } else {
                            s.current.segment_bytes()
                        },
                        digest: if witness {
                            s.current.witness_digest()
                        } else {
                            s.current.segment_digest()
                        },
                        prefix: true,
                        source: Some(if witness {
                            s.current.witness_source()
                        } else {
                            s.current.segment_source()
                        }),
                    }
                } else {
                    return None;
                }
            }
        };
        self.index += 1;
        Some(file)
    }
    fn nth(&mut self, n: usize) -> Option<Self::Item> {
        let remaining = self.len();
        if n >= remaining {
            self.index += remaining;
            return None;
        }
        self.index += n;
        self.next()
    }
    fn size_hint(&self) -> (usize, Option<usize>) {
        let n = (self.snapshot.sealed.len() * 2 + 4).saturating_sub(self.index);
        (n, Some(n))
    }
}
impl ExactSizeIterator for Files<'_> {}
