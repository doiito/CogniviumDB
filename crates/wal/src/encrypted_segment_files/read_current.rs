//! Original current/witness decoders over bounded read-only inputs.
//! Only the namespace-open wrappers may attach a repair File.
use super::*;

impl EncryptedSegmentFiles<'_> {
    pub(super) fn observe_witness(
        &self,
        current: &SegmentIdentity,
        mode: WitnessTailMode,
    ) -> Result<WitnessObservation> {
        let context = IoContext::commit_recovery();
        let io = self.io(context);
        let opened = namespace::verified_open_io(
            &files::encrypted_witness_path(&self.directory, current.id),
            mode == WitnessTailMode::RepairIncomplete,
            io,
            &self.namespace,
        )?;
        let mut file = opened.file;
        let mut observed = self.observe_witness_stream(current, mode, &mut file, opened.bytes)?;
        if mode == WitnessTailMode::RepairIncomplete {
            observed.repair_file = Some(file);
        }
        Ok(observed)
    }

    pub(super) fn observe_witness_stream(
        &self,
        current: &SegmentIdentity,
        mode: WitnessTailMode,
        input: &mut impl Read,
        physical_bytes: u64,
    ) -> Result<WitnessObservation> {
        let io = self.io(IoContext::commit_recovery());
        if physical_bytes > self.config.segment_bytes
            || physical_bytes < 80 + encrypted_witness::FRAME_BYTES as u64
        {
            return Err(corrupt("encrypted WAL witness file length is invalid"));
        }
        let _memory = self
            .memory
            .reserve_adapter_decode(MAX_HEADER_BYTES + encrypted_witness::FRAME_BYTES)?;
        let mut reader = io.reader(input);
        let header = read_header(&mut reader)?;
        if !current
            .witness_header_digest
            .matches_blake3(*blake3::hash(&header).as_bytes())
        {
            return Err(corrupt("encrypted WAL witness header digest differs"));
        }
        if header.len() as u64 > physical_bytes {
            return Err(corrupt("encrypted WAL witness grew during read"));
        }
        let identity = encrypted_witness::witness_identity(
            self.root.database_id,
            self.root.security_domain,
            current.object_id,
            current.generation,
        )?;
        io.check()?;
        let opener =
            self.root
                .opener_for_expected(self.provider, identity, &current.key_id, &header)?;
        io.check()?;
        let mut remaining = physical_bytes - header.len() as u64;
        let frame_bytes = encrypted_witness::FRAME_BYTES as u64;
        let partial_bytes = remaining % frame_bytes;
        if remaining < frame_bytes || (mode == WitnessTailMode::Strict && partial_bytes != 0) {
            return Err(corrupt("encrypted WAL witness frame count differs"));
        }
        let complete_bytes = physical_bytes - partial_bytes;
        let mut digest = blake3::Hasher::new();
        digest.update(&header);
        let mut frame = [0_u8; encrypted_witness::FRAME_BYTES];
        reader.read_exact(&mut frame).map_err(io_error)?;
        digest.update(&frame);
        remaining -= frame_bytes;
        let initial = encrypted_witness::open_initial_for(
            &opener,
            current.id,
            current.generation,
            current.object_id,
            current.first_commit_seq,
            &frame,
        )?;
        let mut latest = initial;
        while remaining >= frame_bytes {
            reader.read_exact(&mut frame).map_err(io_error)?;
            digest.update(&frame);
            latest = encrypted_witness::open_next(&opener, latest, &frame)?;
            remaining -= frame_bytes;
        }
        if remaining > 0 {
            reader
                .read_exact(&mut frame[..remaining as usize])
                .map_err(io_error)?;
            digest.update(&frame[..remaining as usize]);
        }
        let mut extra = [0_u8; 1];
        if reader.read(&mut extra).map_err(io_error)? != 0 {
            return Err(corrupt("encrypted WAL witness EOF differs"));
        }
        Ok(WitnessObservation {
            chain: WitnessChain { initial, latest },
            physical_bytes,
            complete_bytes,
            digest: *digest.finalize().as_bytes(),
            repair_file: None,
        })
    }

    pub(super) fn scan_segment_with(
        &self,
        current: &SegmentIdentity,
        witness: Option<WitnessChain>,
        visitor: &mut impl FnMut(RecoveredFrame) -> Result<()>,
    ) -> Result<RecoveredCurrent> {
        self.scan_segment_with_mode(current, witness, visitor, TailMode::Strict)
    }

    pub(super) fn scan_segment_with_mode(
        &self,
        current: &SegmentIdentity,
        witness: Option<WitnessChain>,
        visitor: &mut impl FnMut(RecoveredFrame) -> Result<()>,
        tail: TailMode,
    ) -> Result<RecoveredCurrent> {
        if tail != TailMode::Strict && witness.is_none() {
            return Err(corrupt("encrypted WAL incomplete-tail scan needs witness"));
        }
        let context = IoContext::commit_recovery();
        let io = self.io(context);
        let opened = namespace::verified_open_io(
            &files::encrypted_segment_path(&self.directory, current.id),
            tail == TailMode::RepairIncomplete,
            io,
            &self.namespace,
        )?;
        let mut file = opened.file;
        let mut recovered =
            self.scan_segment_stream(current, witness, visitor, tail, &mut file, opened.bytes)?;
        if tail == TailMode::RepairIncomplete {
            recovered.repair_file = Some(file);
        }
        Ok(recovered)
    }

    pub(super) fn scan_segment_stream(
        &self,
        current: &SegmentIdentity,
        witness: Option<WitnessChain>,
        visitor: &mut impl FnMut(RecoveredFrame) -> Result<()>,
        tail: TailMode,
        input: &mut impl Read,
        physical_bytes: u64,
    ) -> Result<RecoveredCurrent> {
        if tail != TailMode::Strict && witness.is_none() {
            return Err(corrupt("encrypted WAL incomplete-tail scan needs witness"));
        }
        let io = self.io(IoContext::commit_recovery());
        let max_record = RecordPlan::new(crate::frame::MAX_FRAME_BYTES, 1)?.encoded_bytes;
        let max_file = self
            .config
            .segment_bytes
            .checked_add(max_record)
            .ok_or_else(|| limit("encrypted WAL segment file budget overflow"))?;
        if physical_bytes > max_file || physical_bytes < 80 + SEALED_PRELUDE_BYTES as u64 {
            return Err(corrupt("encrypted WAL segment file length is invalid"));
        }
        let _header_memory = self
            .memory
            .reserve_adapter_decode(MAX_HEADER_BYTES + SEALED_PRELUDE_BYTES)?;
        let mut reader = DigestReader::new(io.reader(input));
        let header = read_header(&mut reader)?;
        if !current
            .header_digest
            .matches_blake3(*blake3::hash(&header).as_bytes())
        {
            return Err(corrupt("encrypted WAL segment header digest differs"));
        }
        let identity = ObjectIdentity {
            database_id: self.root.database_id,
            security_domain: self.root.security_domain,
            object_id: current.object_id,
            generation: current.generation,
            kind: ObjectKind::Wal,
        };
        io.check()?;
        let opener =
            self.root
                .opener_for_expected(self.provider, identity, &current.key_id, &header)?;
        io.check()?;
        let mut prelude = [0_u8; SEALED_PRELUDE_BYTES];
        reader.read_exact(&mut prelude).map_err(io_error)?;
        encrypted_segment::open_prelude(
            &opener,
            SegmentPrelude {
                segment_id: current.id,
                generation: current.generation,
                first_commit_seq: current.first_commit_seq,
            },
            &prelude,
        )?;
        let mut offset = header.len() as u64 + SEALED_PRELUDE_BYTES as u64;
        let mut next_commit_seq = current.first_commit_seq;
        let mut next_frame_index = 1_u64;
        let mut frame_count = 1_u64;
        let mut matched_witness = false;
        if let Some(chain) = witness {
            if chain.initial.file_bytes != offset
                || chain.initial.frame_count != frame_count
                || chain.initial.file_digest != reader.digest_now()
                || chain.latest.file_bytes > physical_bytes
            {
                return Err(corrupt(
                    "encrypted WAL initial witness differs from segment",
                ));
            }
            matched_witness = chain.latest == chain.initial;
        }
        while offset < physical_bytes {
            let frame_index = u32::try_from(next_frame_index)
                .map_err(|_| corrupt("encrypted WAL frame nonce space exhausted"))?;
            let prefix_digest = reader.digest_now();
            let (opened_record, record_bytes) = {
                let mut counted = CountingReader::new(&mut reader);
                let result = encrypted_record::open_record_from(
                    &opener,
                    next_commit_seq,
                    frame_index,
                    &mut counted,
                    self.memory,
                );
                (result, counted.bytes)
            };
            let verified = match opened_record {
                Ok(record) => record,
                Err(error)
                    if error.code == "WAL_ENCRYPTED_INCOMPLETE_RECORD"
                        && tail != TailMode::Strict
                        && matched_witness =>
                {
                    if offset.checked_add(record_bytes) != Some(physical_bytes) {
                        return Err(corrupt("encrypted WAL incomplete tail changed during scan"));
                    }
                    let repair_file = None;
                    return Ok(RecoveredCurrent {
                        frames: Vec::new(),
                        observed_bytes: offset,
                        physical_bytes,
                        frame_count,
                        next_commit_seq,
                        next_frame_index,
                        file_digest: prefix_digest,
                        repair_file,
                    });
                }
                Err(error) => return Err(error),
            };
            if record_bytes != verified.plan.encoded_bytes {
                return Err(corrupt("encrypted WAL record file length differs"));
            }
            let record_offset = offset;
            offset = offset
                .checked_add(record_bytes)
                .ok_or_else(|| corrupt("encrypted WAL segment offset overflow"))?;
            if offset > physical_bytes {
                return Err(corrupt("encrypted WAL segment grew during recovery"));
            }
            next_frame_index = verified.next_frame_index;
            frame_count = frame_count
                .checked_add(u64::from(verified.plan.frame_count()))
                .ok_or_else(|| corrupt("encrypted WAL segment frame count overflow"))?;
            next_commit_seq = next_commit_seq
                .checked_add(1)
                .ok_or_else(|| corrupt("encrypted WAL commit sequence exhausted"))?;
            if let Some(chain) = witness
                && !matched_witness
                && offset == chain.latest.file_bytes
            {
                if chain.latest.commit_seq != next_commit_seq - 1
                    || chain.latest.frame_count != frame_count
                    || chain.latest.file_digest != reader.digest_now()
                {
                    return Err(corrupt("encrypted WAL committed witness differs"));
                }
                matched_witness = true;
            }
            visitor(RecoveredFrame {
                segment_id: current.id,
                format_version: 4,
                commit_seq: next_commit_seq - 1,
                offset: record_offset,
                payload: verified.payload,
                _memory: Some(verified._memory),
            })?;
        }
        let mut extra = [0_u8; 1];
        if !matched_witness && witness.is_some()
            || offset != physical_bytes
            || reader.read(&mut extra).map_err(io_error)? != 0
        {
            return Err(corrupt("encrypted WAL current segment EOF differs"));
        }
        let file_digest = reader.digest_now();
        let repair_file = None;
        Ok(RecoveredCurrent {
            frames: Vec::new(),
            observed_bytes: offset,
            physical_bytes: offset,
            frame_count,
            next_commit_seq,
            next_frame_index,
            file_digest,
            repair_file,
        })
    }
}
