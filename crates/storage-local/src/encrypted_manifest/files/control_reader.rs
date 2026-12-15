//! Strict Storage Control protocol over original positioned inputs.
use super::*;
use cognivium_common::{Deadline, MemoryReservation, positioned_io::PositionedRead};
use cognivium_resource_governor::stream_io::GovernedReader;

pub(crate) struct AuthenticatedHead {
    pub(crate) head: head::ManifestHead,
    pub(crate) digest: [u8; 32],
    pub(crate) bytes: u64,
    _owner: MemoryReservation,
}

pub(crate) struct VerifiedControlModel {
    pub(crate) manifest: EncryptedManifest,
    _owner: MemoryReservation,
}

pub(crate) struct ControlReader<'a> {
    pub(crate) config: &'a LocalStorageConfig,
    pub(crate) governor: &'a DeviceIoGovernor,
    pub(crate) memory: &'a SharedMemoryBudget,
    pub(crate) provider: &'a dyn KeyProvider,
    pub(crate) root: root::TrustedEncryptedRoot<'a>,
    pub(crate) allowed_keys: &'a [&'a str],
}

impl EncryptedManifestFiles<'_> {
    pub(super) fn control_reader(&self) -> ControlReader<'_> {
        ControlReader {
            config: self.config,
            governor: self.governor,
            memory: self.memory,
            provider: self.provider,
            root: self.root,
            allowed_keys: &self.allowed_keys,
        }
    }

    pub(super) fn read_head(&self) -> Result<head::ManifestHead> {
        self.read_opened_head().map(|(verified, _)| verified.head)
    }

    pub(super) fn read_opened_head(
        &self,
    ) -> Result<(AuthenticatedHead, resident_control::ControlFile)> {
        let (file, bytes) =
            FileByteSource::open(&self.directory.join(HEAD_NAME), self.governor.clone())?
                .into_file();
        let mut input = resident_control::ControlFile::new(file, bytes, [0; 32]);
        let verified = self.control_reader().read_head(&input, bytes, None)?;
        input.digest = verified.digest;
        Ok((verified, input))
    }

    pub(super) fn read_opened_manifest(
        &self,
        head: &head::ManifestHead,
    ) -> Result<(VerifiedControlModel, resident_control::ControlFile)> {
        let (file, bytes) = FileByteSource::open(
            &self.directory.join(SLOT_NAMES[head.slot as usize]),
            self.governor.clone(),
        )?
        .into_file();
        let input = resident_control::ControlFile::new(file, bytes, head.file_digest);
        let model = self.control_reader().read_manifest(&input, bytes, head)?;
        Ok((model, input))
    }
}

impl ControlReader<'_> {
    fn reader<'a>(&self, input: &'a dyn PositionedRead) -> GovernedReader<ControlCursor<'a>> {
        GovernedReader::new(
            ControlCursor { input, position: 0 },
            self.governor.clone(),
            IoContext::commit_recovery(),
        )
    }

    fn check(&self) -> Result<()> {
        self.governor
            .operation_deadline(Deadline::unbounded())
            .map(|_| ())
    }

    fn policy(&self) -> head::HeadPolicy<'_> {
        head::HeadPolicy {
            database_id: self.root.database_id,
            security_domain: self.root.security_domain,
            head_key_ids: self.allowed_keys,
            slot_key_ids: self.allowed_keys,
            max_manifest_file_bytes: self.config.max_manifest_bytes,
            memory: self.memory,
        }
    }

    pub(super) fn read_head(
        &self,
        input: &dyn PositionedRead,
        bytes: u64,
        expected_digest: Option<[u8; 32]>,
    ) -> Result<AuthenticatedHead> {
        self.check()?;
        if bytes > head::MAX_FILE_BYTES as u64 {
            return Err(limit());
        }
        let owner = reserve_memory(self.memory, 2 * head::MAX_FILE_BYTES)?;
        let expected = head::head_identity(self.root.database_id, self.root.security_domain)?;
        let header = read_header(&mut self.reader(input), bytes)?;
        self.check()?;
        let opener = self
            .root
            .opener_for_header(self.provider, expected, &header)?;
        self.check()?;
        let mut reader = HashingReader::new(self.reader(input));
        let head = head::open_head_from(
            &opener,
            &self.policy(),
            &mut reader,
            usize::try_from(bytes).map_err(|_| limit())?,
        )?;
        let digest = reader.finish();
        if expected_digest.is_some_and(|expected| expected != digest) {
            return Err(corrupt());
        }
        self.check()?;
        Ok(AuthenticatedHead {
            head,
            digest,
            bytes,
            _owner: owner,
        })
    }

    pub(super) fn read_manifest(
        &self,
        input: &dyn PositionedRead,
        bytes: u64,
        head: &head::ManifestHead,
    ) -> Result<VerifiedControlModel> {
        self.check()?;
        let expectation = head.control_expectation(&self.policy())?;
        if bytes != head.file_bytes {
            return Err(corrupt());
        }
        let _header_memory = reserve_memory(self.memory, MAX_HEADER_BYTES)?;
        let header = read_header(&mut self.reader(input), bytes)?;
        if *blake3::hash(&header).as_bytes() != head.header_digest {
            return Err(corrupt());
        }
        let parsed = Header::decode_for(&header, expectation.identity).map_err(|_| corrupt())?;
        if parsed.key_id() != head.key_id || !self.root.allows_key(parsed.key_id()) {
            return Err(corrupt());
        }
        self.check()?;
        let opener = self
            .root
            .opener_for_header(self.provider, expectation.identity, &header)?;
        self.check()?;
        let payload =
            stream::open_from(&opener, &expectation, self.memory, &mut self.reader(input))?;
        let owner = reserve_memory(
            self.memory,
            payload.bytes.len().checked_mul(2).ok_or_else(limit)?,
        )?;
        let mut manifest = EncryptedManifest::decode_plaintext(
            &payload.bytes,
            self.config,
            self.root.database_id,
            self.root.security_domain,
            self.allowed_keys,
        )?;
        manifest.retired.pay_decoded(self.memory)?;
        if manifest.generation != head.generation
            || manifest.logical.durable_delta_watermark.0 != head.durable_head
        {
            return Err(corrupt());
        }
        self.check()?;
        Ok(VerifiedControlModel {
            manifest,
            _owner: owner,
        })
    }
}

struct ControlCursor<'a> {
    input: &'a dyn PositionedRead,
    position: u64,
}

impl Read for ControlCursor<'_> {
    fn read(&mut self, buffer: &mut [u8]) -> io::Result<usize> {
        let count = self.input.read_at(buffer, self.position)?;
        self.position = self
            .position
            .checked_add(count as u64)
            .ok_or_else(|| io::Error::other("Control cursor offset overflow"))?;
        Ok(count)
    }
}

struct HashingReader<R> {
    inner: R,
    hasher: blake3::Hasher,
}
impl<R> HashingReader<R> {
    fn new(inner: R) -> Self {
        Self {
            inner,
            hasher: blake3::Hasher::new(),
        }
    }
    fn finish(self) -> [u8; 32] {
        *self.hasher.finalize().as_bytes()
    }
}
impl<R: Read> Read for HashingReader<R> {
    fn read(&mut self, buffer: &mut [u8]) -> io::Result<usize> {
        let count = self.inner.read(buffer)?;
        self.hasher.update(&buffer[..count]);
        Ok(count)
    }
}

fn read_header(reader: &mut impl Read, physical_bytes: u64) -> Result<Vec<u8>> {
    if physical_bytes < 80 {
        return Err(corrupt());
    }
    let mut fixed = [0_u8; 80];
    reader.read_exact(&mut fixed).map_err(source_error)?;
    let key_len = usize::from(u16::from_le_bytes([fixed[76], fixed[77]]));
    let wrapped_len = usize::from(u16::from_le_bytes([fixed[78], fixed[79]]));
    let length = 80_usize
        .checked_add(key_len)
        .and_then(|bytes| bytes.checked_add(wrapped_len))
        .ok_or_else(limit)?;
    if length > MAX_HEADER_BYTES || length as u64 > physical_bytes {
        return Err(corrupt());
    }
    let mut header = Vec::new();
    header
        .try_reserve_exact(length)
        .map_err(|_| allocation_failed())?;
    header.resize(length, 0);
    header[..80].copy_from_slice(&fixed);
    reader.read_exact(&mut header[80..]).map_err(source_error)?;
    Ok(header)
}
