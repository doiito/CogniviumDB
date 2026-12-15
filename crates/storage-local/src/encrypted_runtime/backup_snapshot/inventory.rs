//! Borrowed typed inventory; no per-row allocation, path reopen or new FD.
use super::*;
use cognivium_common::positioned_io::PositionedRead;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum EncryptedStorageBackupName<'a> {
    Head,
    Manifest0,
    Manifest1,
    Immutable(&'a str),
}

impl EncryptedStorageBackupName<'_> {
    pub fn as_str(&self) -> &str {
        match self {
            Self::Head => "MANIFEST.head",
            Self::Manifest0 => "MANIFEST-0.enc",
            Self::Manifest1 => "MANIFEST-1.enc",
            Self::Immutable(name) => name,
        }
    }
}
impl fmt::Display for EncryptedStorageBackupName<'_> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(self.as_str())
    }
}

pub struct EncryptedStorageBackupFile<'a> {
    name: EncryptedStorageBackupName<'a>,
    bytes: u64,
    digest: [u8; 32],
    source: &'a dyn PositionedRead,
}
impl fmt::Debug for EncryptedStorageBackupFile<'_> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("EncryptedStorageBackupFile")
            .field("bytes", &self.bytes)
            .finish_non_exhaustive()
    }
}
impl<'a> EncryptedStorageBackupFile<'a> {
    pub fn name(&self) -> EncryptedStorageBackupName<'a> {
        self.name
    }
    pub fn bytes(&self) -> u64 {
        self.bytes
    }
    pub fn digest(&self) -> [u8; 32] {
        self.digest
    }
    pub fn pinned_source(&self) -> &'a dyn PositionedRead {
        self.source
    }
}

pub struct EncryptedStorageBackupFiles<'a> {
    pub(super) snapshot: &'a AuthenticatedEncryptedStorageBackupSnapshot,
    pub(super) position: usize,
}
impl fmt::Debug for EncryptedStorageBackupFiles<'_> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("EncryptedStorageBackupFiles")
            .field("remaining", &self.len())
            .finish_non_exhaustive()
    }
}
impl<'a> Iterator for EncryptedStorageBackupFiles<'a> {
    type Item = EncryptedStorageBackupFile<'a>;
    fn next(&mut self) -> Option<Self::Item> {
        let p = self.position;
        let model = &self.snapshot.model.manifest;
        if p >= model.physical.len() + 2 {
            return None;
        }
        self.position += 1;
        let (head, head_bytes, head_digest, slot, slot_bytes, slot_digest) =
            self.snapshot.source.control.inputs();
        Some(match p {
            0 => EncryptedStorageBackupFile {
                name: EncryptedStorageBackupName::Head,
                bytes: head_bytes,
                digest: head_digest,
                source: head,
            },
            1 => EncryptedStorageBackupFile {
                name: if self.snapshot.head.head.slot == 0 {
                    EncryptedStorageBackupName::Manifest0
                } else {
                    EncryptedStorageBackupName::Manifest1
                },
                bytes: slot_bytes,
                digest: slot_digest,
                source: slot,
            },
            _ => {
                let index = p - 2;
                let file = model
                    .logical
                    .bases
                    .get(index)
                    .map(|b| &b.file)
                    .unwrap_or_else(|| &model.logical.runs[index - model.logical.bases.len()].file);
                let physical = &model.physical[index];
                let input = physical_input(&self.snapshot.source.view, index)
                    .expect("authenticated complete physical input");
                EncryptedStorageBackupFile {
                    name: EncryptedStorageBackupName::Immutable(&file.name),
                    bytes: physical.physical_bytes,
                    digest: physical.physical_digest,
                    source: input.input,
                }
            }
        })
    }
    fn size_hint(&self) -> (usize, Option<usize>) {
        let n = self.len();
        (n, Some(n))
    }
    fn nth(&mut self, n: usize) -> Option<Self::Item> {
        let remaining = self.len();
        if n >= remaining {
            self.position += remaining;
            return None;
        }
        self.position += n;
        self.next()
    }
}
impl ExactSizeIterator for EncryptedStorageBackupFiles<'_> {
    fn len(&self) -> usize {
        (self.snapshot.model.manifest.physical.len() + 2).saturating_sub(self.position)
    }
}
