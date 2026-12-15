//! Original head/slot protocol over caller-owned inputs, without namespace access.
use super::*;

pub(crate) struct VerifiedControlModel {
    pub(crate) manifest: EncryptedManifest,
    _owner: cognivium_common::MemoryReservation,
}

pub(super) struct ControlReader<'a> {
    pub(super) config: &'a WalConfig,
    pub(super) governor: &'a DeviceIoGovernor,
    pub(super) memory: &'a WalRecoveryMemory,
    pub(super) provider: &'a dyn KeyProvider,
    pub(super) root: TrustedManifestRoot<'a>,
    pub(super) deadline: Option<Deadline>,
}

impl ControlReader<'_> {
    fn io(&self, context: IoContext) -> WalIo<'_> {
        WalIo::with_optional_deadline(self.governor, context, self.deadline)
    }
    pub(super) fn read_head_input(
        &self,
        input: impl Read,
        physical_bytes: u64,
        expected_digest: Option<[u8; 32]>,
    ) -> Result<(ManifestHead, authenticated_parent::HeadCiphertextBinding)> {
        let context = IoContext::commit_recovery();
        let io = self.io(context);
        if physical_bytes > encrypted_manifest_head::MAX_FILE_BYTES as u64 {
            return Err(limit("encrypted WAL head exceeds byte budget"));
        }
        let _head_memory = self
            .memory
            .reserve_adapter_decode(encrypted_manifest_head::MAX_FILE_BYTES)?;
        let mut reader = io.reader(input);
        let bytes = read_exact_file(&mut reader, physical_bytes as usize)?;
        if expected_digest.is_some_and(|expected| expected != *blake3::hash(&bytes).as_bytes()) {
            return Err(corrupt("encrypted WAL captured head ciphertext differs"));
        }
        let header = header_slice(&bytes)?;
        let identity = encrypted_manifest_head::head_identity(
            self.root.database_id,
            self.root.security_domain,
        )?;
        io.check()?;
        let opener = self
            .root
            .opener_for_header(self.provider, identity, header)?;
        io.check()?;
        let head = encrypted_manifest_head::open_head_from(
            &opener,
            self.root.database_id,
            self.root.security_domain,
            &mut bytes.as_slice(),
            bytes.len(),
            self.config.max_manifest_bytes,
        )?;
        Ok((
            head,
            authenticated_parent::HeadCiphertextBinding {
                bytes: bytes.len(),
                digest: *blake3::hash(&bytes).as_bytes(),
            },
        ))
    }

    pub(super) fn read_manifest_input(
        &self,
        input: impl Read + Seek,
        physical_bytes: u64,
        head: &ManifestHead,
        expected_model_digest: Option<[u8; 32]>,
    ) -> Result<VerifiedControlModel> {
        if !self.root.allows_key(&head.key_id) {
            return Err(corrupt("encrypted WAL manifest key policy differs"));
        }
        let context = IoContext::commit_recovery();
        let io = self.io(context);
        if physical_bytes != head.file_bytes
            || physical_bytes > self.config.max_manifest_bytes as u64
        {
            return Err(corrupt("encrypted WAL manifest file length differs"));
        }
        let identity = ObjectIdentity {
            database_id: self.root.database_id,
            security_domain: self.root.security_domain,
            object_id: head.object_id,
            generation: head.generation,
            kind: ObjectKind::Control,
        };
        let _header_memory = self.memory.reserve_adapter_decode(MAX_HEADER_BYTES)?;
        let mut reader = io.reader(input);
        let header = read_header(&mut reader)?;
        if *blake3::hash(&header).as_bytes() != head.header_digest {
            return Err(corrupt("encrypted WAL manifest header digest differs"));
        }
        io.check()?;
        let opener =
            self.root
                .opener_for_expected(self.provider, identity, &head.key_id, &header)?;
        io.check()?;
        reader.seek(SeekFrom::Start(0)).map_err(io_error)?;
        let mut digest_reader = DigestReader::new(reader);
        let payload = encrypted_manifest_stream::open_from(
            &opener,
            &mut digest_reader,
            physical_bytes as usize,
            self.config.max_manifest_bytes,
            self.memory,
        )?;
        if digest_reader.finish() != head.file_digest {
            return Err(corrupt("encrypted WAL manifest file digest differs"));
        }
        if expected_model_digest
            .is_some_and(|expected| expected != *blake3::hash(&payload.bytes).as_bytes())
        {
            return Err(corrupt("encrypted WAL captured Control payload differs"));
        }
        let decode_budget = payload
            .bytes
            .len()
            .checked_mul(2)
            .and_then(|bytes| {
                bytes.checked_add(self.config.max_sealed_segments.saturating_mul(256))
            })
            .ok_or_else(|| limit("encrypted WAL manifest decode memory overflow"))?;
        let decode_owner = self.memory.reserve_adapter_decode(decode_budget)?;
        let manifest = EncryptedManifest::decode_plaintext(
            &payload.bytes,
            self.config,
            self.root.database_id,
            self.root.security_domain,
        )?;
        if manifest.generation != head.generation || manifest.durable_head != head.durable_head {
            return Err(corrupt("encrypted WAL manifest pointer and payload differ"));
        }
        Ok(VerifiedControlModel {
            manifest,
            _owner: decode_owner,
        })
    }
}
