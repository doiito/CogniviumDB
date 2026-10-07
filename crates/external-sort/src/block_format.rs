use std::io::{Read, Seek, SeekFrom, Write};

use cognivium_common::{Deadline, Result};

use crate::codec_runtime::RunCodecCapability;
use crate::format::{
    FOOTER_BYTES, HEADER_BYTES, RunIntegrity, decode_footer, decode_header, encode_footer,
    encode_header,
};
use crate::plan::{RUN_FOOTER_BYTES, RUN_HEADER_BYTES};
use crate::record::{append_wire, decode_wire, validate_record};
use crate::{RunBlockDescriptor, SortPlan, SortRecord, corrupt, invalid, io_error, limit};

const RUN_FLAG_BLOCK_FRAMED: u32 = 1;

/// Production run writer. Records are accumulated into independently verified
/// frames and are never split across frame boundaries.
#[derive(Debug)]
pub(crate) struct BlockedStreamingRunWriter<W> {
    inner: W,
    plan: SortPlan,
    codecs: RunCodecCapability,
    decoded: Vec<u8>,
    block_records: u32,
    block_first_key: Option<Vec<u8>>,
    block_last_key: Option<Vec<u8>>,
    records: u64,
    body_bytes: u64,
    blocks: u64,
    first_key_digest: Option<[u8; 32]>,
    last_key_digest: Option<[u8; 32]>,
    previous_key: Option<Vec<u8>>,
    body_digest: blake3::Hasher,
}

impl<W: Write + Seek> BlockedStreamingRunWriter<W> {
    #[cfg(test)]
    pub(crate) fn new(inner: W, plan: SortPlan) -> Result<Self> {
        let plan = plan.validate()?;
        let codecs = RunCodecCapability::raw(plan)?;
        Self::new_with_codecs(inner, plan, codecs)
    }

    pub(crate) fn new_with_codecs(
        mut inner: W,
        plan: SortPlan,
        codecs: RunCodecCapability,
    ) -> Result<Self> {
        let plan = plan.validate()?;
        if !codecs.belongs_to(plan) {
            return Err(invalid("run writer codec capability has the wrong plan"));
        }
        if plan.shape.records == 0 || plan.maximum_decoded_block_bytes == 0 {
            return Err(invalid("an empty sort plan cannot produce a run"));
        }
        let maximum_decoded = usize::try_from(plan.maximum_decoded_block_bytes)
            .map_err(|_| limit("run block decoded limit exceeds address space"))?;
        let mut decoded = Vec::new();
        decoded
            .try_reserve_exact(maximum_decoded)
            .map_err(|_| limit("run block buffer allocation failed"))?;
        inner.write_all(&[0_u8; HEADER_BYTES]).map_err(io_error)?;
        Ok(Self {
            inner,
            plan,
            codecs,
            decoded,
            block_records: 0,
            block_first_key: None,
            block_last_key: None,
            records: 0,
            body_bytes: 0,
            blocks: 0,
            first_key_digest: None,
            last_key_digest: None,
            previous_key: None,
            body_digest: blake3::Hasher::new(),
        })
    }

    pub(crate) fn push(&mut self, record: &SortRecord) -> Result<()> {
        validate_record(self.plan, record)?;
        if self.records >= self.plan.shape.records
            || self
                .previous_key
                .as_ref()
                .is_some_and(|previous| previous.as_slice() > record.key())
        {
            return Err(invalid("blocked run exceeds its plan or is unordered"));
        }
        let encoded = usize::try_from(record.encoded_bytes()?)
            .map_err(|_| limit("run record length exceeds address space"))?;
        let target = self.plan.policy.run_block_bytes as usize;
        if !self.decoded.is_empty()
            && self
                .decoded
                .len()
                .checked_add(encoded)
                .is_none_or(|bytes| bytes > target)
        {
            self.flush_block(false)?;
        }
        self.block_first_key
            .get_or_insert_with(|| record.key().to_vec());
        self.block_last_key = Some(record.key().to_vec());
        append_wire(record, &mut self.decoded)?;
        self.block_records = self
            .block_records
            .checked_add(1)
            .ok_or_else(|| limit("run block record count overflows"))?;
        let key_digest = *blake3::hash(record.key()).as_bytes();
        self.first_key_digest.get_or_insert(key_digest);
        self.last_key_digest = Some(key_digest);
        self.records = self
            .records
            .checked_add(1)
            .ok_or_else(|| limit("blocked run record count overflows"))?;
        self.previous_key = Some(record.key().to_vec());
        if encoded > target {
            self.flush_block(true)?;
        }
        Ok(())
    }

    fn flush_block(&mut self, dedicated: bool) -> Result<()> {
        if self.decoded.is_empty() {
            return Ok(());
        }
        let first = self
            .block_first_key
            .as_deref()
            .ok_or_else(|| corrupt("nonempty block is missing its first key"))?;
        let last = self
            .block_last_key
            .as_deref()
            .ok_or_else(|| corrupt("nonempty block is missing its last key"))?;
        let frame =
            self.codecs
                .encode(&self.decoded, self.block_records, first, last, dedicated)?;
        let frame_bytes = frame.descriptor().frame_bytes()?;
        let next_body = self
            .body_bytes
            .checked_add(frame_bytes)
            .ok_or_else(|| limit("blocked run body byte count overflows"))?;
        let next_blocks = self
            .blocks
            .checked_add(1)
            .ok_or_else(|| limit("blocked run block count overflows"))?;
        if next_body > self.plan.maximum_run_body_bytes
            || next_blocks > self.plan.maximum_run_blocks
        {
            return Err(limit("blocked run exceeds its frozen block plan"));
        }
        self.inner.write_all(frame.bytes()).map_err(io_error)?;
        self.body_digest.update(frame.bytes());
        self.body_bytes = next_body;
        self.blocks = next_blocks;
        self.decoded.clear();
        self.block_records = 0;
        self.block_first_key = None;
        self.block_last_key = None;
        Ok(())
    }

    pub(crate) fn finish(mut self) -> Result<(W, u64, u64)> {
        self.flush_block(false)?;
        let first = self
            .first_key_digest
            .ok_or_else(|| invalid("an empty blocked run cannot be published"))?;
        let last = self
            .last_key_digest
            .expect("blocked run first and last digests are set together");
        let footer = encode_footer(
            self.records,
            self.body_bytes,
            first,
            last,
            *self.body_digest.finalize().as_bytes(),
        );
        self.inner.write_all(&footer).map_err(io_error)?;
        self.inner.flush().map_err(io_error)?;
        self.inner.seek(SeekFrom::Start(0)).map_err(io_error)?;
        let header = encode_header(
            self.plan,
            RUN_FLAG_BLOCK_FRAMED,
            self.records,
            self.body_bytes,
            first,
            last,
        )?;
        self.inner.write_all(&header).map_err(io_error)?;
        self.inner.flush().map_err(io_error)?;
        self.inner.seek(SeekFrom::End(0)).map_err(io_error)?;
        Ok((self.inner, self.records, self.body_bytes))
    }
}

/// Verified production run reader. Open performs a complete fail-closed scan;
/// iteration then retains only one decoded frame per input run.
#[derive(Debug)]
pub(crate) struct BlockedRunReader<R> {
    inner: R,
    plan: SortPlan,
    codecs: RunCodecCapability,
    records: u64,
    body_bytes: u64,
    emitted_records: u64,
    consumed_body_bytes: u64,
    frame: Vec<u8>,
    frame_offset: usize,
    frame_records: u32,
    frame_emitted: u32,
    frame_first: [u8; 32],
    frame_last: [u8; 32],
    previous_key: Option<Vec<u8>>,
}

impl<R: Read + Seek> BlockedRunReader<R> {
    #[cfg(test)]
    pub(crate) fn open(inner: R, plan: SortPlan) -> Result<Self> {
        Self::open_with_deadline(inner, plan, None)
    }

    #[cfg(test)]
    pub(crate) fn open_with_deadline(
        inner: R,
        plan: SortPlan,
        deadline: Option<Deadline>,
    ) -> Result<Self> {
        let codecs = RunCodecCapability::raw(plan)?;
        Self::open_with_codecs(inner, plan, deadline, codecs)
    }

    pub(crate) fn open_with_codecs(
        mut inner: R,
        plan: SortPlan,
        deadline: Option<Deadline>,
        codecs: RunCodecCapability,
    ) -> Result<Self> {
        check_deadline(deadline)?;
        let plan = plan.validate()?;
        if !codecs.belongs_to(plan) {
            return Err(invalid("run reader codec capability has the wrong plan"));
        }
        let length = inner.seek(SeekFrom::End(0)).map_err(io_error)?;
        if length < RUN_HEADER_BYTES + RUN_FOOTER_BYTES {
            return Err(corrupt("blocked run is shorter than fixed framing"));
        }
        inner.seek(SeekFrom::Start(0)).map_err(io_error)?;
        let mut header = [0_u8; HEADER_BYTES];
        inner.read_exact(&mut header).map_err(io_error)?;
        let (records, body_bytes, first, last) =
            decode_header(&header, plan, RUN_FLAG_BLOCK_FRAMED)?;
        let expected_length = RUN_HEADER_BYTES
            .checked_add(body_bytes)
            .and_then(|bytes| bytes.checked_add(RUN_FOOTER_BYTES))
            .ok_or_else(|| corrupt("blocked run file length overflows"))?;
        if length != expected_length {
            return Err(corrupt("blocked run length disagrees with its header"));
        }
        inner
            .seek(SeekFrom::Start(RUN_HEADER_BYTES + body_bytes))
            .map_err(io_error)?;
        let mut footer = [0_u8; FOOTER_BYTES];
        inner.read_exact(&mut footer).map_err(io_error)?;
        let (body_digest, first_digest, last_digest) =
            decode_footer(&footer, records, body_bytes, first, last)?;
        let integrity = RunIntegrity {
            records,
            body_bytes,
            first_key_digest: first_digest,
            last_key_digest: last_digest,
            body_digest,
        };
        verify_body(&mut inner, plan, integrity, deadline, &codecs)?;
        inner
            .seek(SeekFrom::Start(RUN_HEADER_BYTES))
            .map_err(io_error)?;
        Ok(Self {
            inner,
            plan,
            codecs,
            records,
            body_bytes,
            emitted_records: 0,
            consumed_body_bytes: 0,
            frame: Vec::new(),
            frame_offset: 0,
            frame_records: 0,
            frame_emitted: 0,
            frame_first: [0; 32],
            frame_last: [0; 32],
            previous_key: None,
        })
    }

    pub(crate) fn next_record(&mut self) -> Result<Option<SortRecord>> {
        if self.emitted_records == self.records {
            if self.consumed_body_bytes != self.body_bytes
                || self.frame_emitted != self.frame_records
                || self.frame_offset != self.frame.len()
            {
                return Err(corrupt("blocked run iteration ended at the wrong boundary"));
            }
            return Ok(None);
        }
        if self.frame_emitted == self.frame_records {
            self.load_frame()?;
        }
        let (record, encoded) = decode_wire(&self.frame, self.frame_offset, self.plan)?;
        let digest = *blake3::hash(record.key()).as_bytes();
        if (self.frame_emitted == 0 && digest != self.frame_first)
            || (self.frame_emitted + 1 == self.frame_records && digest != self.frame_last)
            || self
                .previous_key
                .as_ref()
                .is_some_and(|previous| previous.as_slice() > record.key())
        {
            return Err(corrupt("blocked run iteration fences or order are invalid"));
        }
        self.frame_offset = self
            .frame_offset
            .checked_add(encoded)
            .ok_or_else(|| corrupt("blocked run frame offset overflows"))?;
        self.frame_emitted += 1;
        self.emitted_records += 1;
        self.previous_key = Some(record.key().to_vec());
        if self.frame_emitted == self.frame_records && self.frame_offset != self.frame.len() {
            return Err(corrupt("blocked run frame has trailing decoded bytes"));
        }
        Ok(Some(record))
    }

    fn load_frame(&mut self) -> Result<()> {
        let remaining = self
            .body_bytes
            .checked_sub(self.consumed_body_bytes)
            .ok_or_else(|| corrupt("blocked run body accounting underflows"))?;
        let decoded = self.codecs.read(&mut self.inner, remaining, None)?;
        validate_descriptor(self.plan, decoded.descriptor(), decoded.bytes().len())?;
        self.consumed_body_bytes = self
            .consumed_body_bytes
            .checked_add(decoded.descriptor().frame_bytes()?)
            .ok_or_else(|| corrupt("blocked run consumed byte count overflows"))?;
        if self.consumed_body_bytes > self.body_bytes {
            return Err(corrupt("blocked run iteration crossed its body boundary"));
        }
        let descriptor = decoded.descriptor();
        self.frame = decoded.into_bytes();
        self.frame_offset = 0;
        self.frame_records = descriptor.record_count;
        self.frame_emitted = 0;
        self.frame_first = descriptor.first_key_digest;
        self.frame_last = descriptor.last_key_digest;
        Ok(())
    }

    pub(crate) fn into_inner(self) -> R {
        self.inner
    }
}

fn verify_body<R: Read + Seek>(
    inner: &mut R,
    plan: SortPlan,
    integrity: RunIntegrity,
    deadline: Option<Deadline>,
    codecs: &RunCodecCapability,
) -> Result<()> {
    inner
        .seek(SeekFrom::Start(RUN_HEADER_BYTES))
        .map_err(io_error)?;
    let mut digest = blake3::Hasher::new();
    let mut consumed = 0_u64;
    let mut records = 0_u64;
    let mut blocks = 0_u64;
    let mut first = None;
    let mut last = None;
    let mut previous: Option<Vec<u8>> = None;
    while consumed < integrity.body_bytes {
        check_deadline(deadline)?;
        let remaining = integrity.body_bytes - consumed;
        let frame = codecs.read(inner, remaining, Some(&mut digest))?;
        let descriptor = frame.descriptor();
        validate_descriptor(plan, descriptor, frame.bytes().len())?;
        let (frame_first, frame_last, frame_last_key) = validate_records(
            frame.bytes(),
            descriptor.record_count,
            plan,
            previous.as_deref(),
        )?;
        if frame_first != descriptor.first_key_digest || frame_last != descriptor.last_key_digest {
            return Err(corrupt(
                "blocked run frame fences disagree with its records",
            ));
        }
        if first.is_none() {
            first = Some(frame_first);
        }
        last = Some(frame_last);
        previous = Some(frame_last_key);
        consumed = consumed
            .checked_add(descriptor.frame_bytes()?)
            .ok_or_else(|| corrupt("blocked run verification byte count overflows"))?;
        records = records
            .checked_add(u64::from(descriptor.record_count))
            .ok_or_else(|| corrupt("blocked run verification record count overflows"))?;
        blocks = blocks
            .checked_add(1)
            .ok_or_else(|| corrupt("blocked run verification block count overflows"))?;
        if consumed > integrity.body_bytes
            || records > integrity.records
            || blocks > plan.maximum_run_blocks
        {
            return Err(corrupt("blocked run exceeds its declared counts"));
        }
    }
    if consumed != integrity.body_bytes
        || records != integrity.records
        || digest.finalize().as_bytes() != &integrity.body_digest
        || first != Some(integrity.first_key_digest)
        || last != Some(integrity.last_key_digest)
    {
        return Err(corrupt(
            "blocked run body count, digest or fences are invalid",
        ));
    }
    Ok(())
}

fn validate_records(
    bytes: &[u8],
    expected_records: u32,
    plan: SortPlan,
    previous_run_key: Option<&[u8]>,
) -> Result<([u8; 32], [u8; 32], Vec<u8>)> {
    let mut offset = 0_usize;
    let mut previous = previous_run_key.map(<[u8]>::to_vec);
    let mut first = None;
    let mut last = None;
    for _ in 0..expected_records {
        let (record, encoded) = decode_wire(bytes, offset, plan)?;
        if previous
            .as_ref()
            .is_some_and(|key| key.as_slice() > record.key())
        {
            return Err(corrupt("blocked run records are unordered"));
        }
        let key_digest = *blake3::hash(record.key()).as_bytes();
        first.get_or_insert(key_digest);
        last = Some(key_digest);
        previous = Some(record.key().to_vec());
        offset = offset
            .checked_add(encoded)
            .ok_or_else(|| corrupt("blocked run decoded offset overflows"))?;
    }
    if offset != bytes.len() {
        return Err(corrupt(
            "blocked run frame count or decoded length is invalid",
        ));
    }
    Ok((
        first.ok_or_else(|| corrupt("blocked run frame has no first record"))?,
        last.expect("nonempty frame has a last record"),
        previous.expect("nonempty frame has a last key"),
    ))
}

fn validate_descriptor(
    plan: SortPlan,
    descriptor: RunBlockDescriptor,
    decoded_len: usize,
) -> Result<()> {
    let target = u64::from(plan.policy.run_block_bytes);
    let decoded = u64::try_from(decoded_len)
        .map_err(|_| corrupt("blocked run decoded length exceeds u64"))?;
    if decoded != descriptor.decoded_bytes
        || decoded > plan.maximum_decoded_block_bytes
        || (descriptor.dedicated && (descriptor.record_count != 1 || decoded <= target))
        || (!descriptor.dedicated && decoded > target)
    {
        return Err(corrupt(
            "blocked run frame violates block sizing invariants",
        ));
    }
    Ok(())
}

fn check_deadline(deadline: Option<Deadline>) -> Result<()> {
    if let Some(deadline) = deadline {
        deadline.check()?;
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use std::io::Cursor;

    use cognivium_common::{SharedMemoryBudget, checksum};
    use cognivium_page_codec::{CompressionProbeKey, PageCodecRuntime};

    use super::*;
    use crate::{ExternalSortAdmissionPlan, RunCodecKey, RunCompression, SortPolicy, SourceShape};

    fn record(key: &[u8], value_bytes: usize) -> SortRecord {
        SortRecord::new(key.to_vec(), vec![key[0]; value_bytes]).unwrap()
    }

    fn plan(records: &[SortRecord]) -> SortPlan {
        SortPlan::build(
            SourceShape {
                records: records.len() as u64,
                key_bytes: records.iter().map(|value| value.key().len() as u64).sum(),
                value_bytes: records.iter().map(|value| value.value().len() as u64).sum(),
                maximum_key_bytes: records
                    .iter()
                    .map(|value| value.key().len() as u32)
                    .max()
                    .unwrap_or(0),
                maximum_value_bytes: records
                    .iter()
                    .map(|value| value.value().len() as u32)
                    .max()
                    .unwrap_or(0),
            },
            SortPolicy {
                run_block_bytes: 16 * 1024,
                ..SortPolicy::default()
            },
        )
        .unwrap()
    }

    fn encode(records: &[SortRecord], plan: SortPlan) -> Vec<u8> {
        let mut writer = BlockedStreamingRunWriter::new(Cursor::new(Vec::new()), plan).unwrap();
        for record in records {
            writer.push(record).unwrap();
        }
        writer.finish().unwrap().0.into_inner()
    }

    fn adaptive(
        records: &[SortRecord],
        codec: RunCodecKey,
    ) -> (SortPlan, PageCodecRuntime, RunCodecCapability) {
        let shape = SourceShape {
            records: records.len() as u64,
            key_bytes: records.iter().map(|record| record.key().len() as u64).sum(),
            value_bytes: records
                .iter()
                .map(|record| record.value().len() as u64)
                .sum(),
            maximum_key_bytes: records
                .iter()
                .map(|record| record.key().len() as u32)
                .max()
                .unwrap_or(0),
            maximum_value_bytes: records
                .iter()
                .map(|record| record.value().len() as u32)
                .max()
                .unwrap_or(0),
        };
        let plan = SortPlan::build(
            shape,
            SortPolicy {
                run_block_bytes: 16 * 1024,
                run_compression: RunCompression::Adaptive {
                    codec,
                    probe: CompressionProbeKey::sampled_correlation(),
                    minimum_savings_bps: 1_250,
                },
                ..SortPolicy::default()
            },
        )
        .unwrap();
        let runtime =
            PageCodecRuntime::with_builtins(SharedMemoryBudget::new(64 * 1024 * 1024)).unwrap();
        let admission = ExternalSortAdmissionPlan::build(plan, Some(&runtime)).unwrap();
        let codecs = RunCodecCapability::new(admission, Some(&runtime)).unwrap();
        (plan, runtime, codecs)
    }

    fn encode_with_codecs(
        records: &[SortRecord],
        plan: SortPlan,
        codecs: RunCodecCapability,
    ) -> Vec<u8> {
        let mut writer =
            BlockedStreamingRunWriter::new_with_codecs(Cursor::new(Vec::new()), plan, codecs)
                .unwrap();
        for record in records {
            writer.push(record).unwrap();
        }
        writer.finish().unwrap().0.into_inner()
    }

    fn repair_block_header_and_run_footer(bytes: &mut [u8]) {
        let block = HEADER_BYTES;
        let block_crc = checksum::hash(&bytes[block..block + 124]);
        bytes[block + 124..block + 128].copy_from_slice(&block_crc.to_le_bytes());
        let footer = bytes.len() - FOOTER_BYTES;
        let body_digest = *blake3::hash(&bytes[HEADER_BYTES..footer]).as_bytes();
        bytes[footer + 88..footer + 120].copy_from_slice(&body_digest);
        let footer_crc = checksum::hash(&bytes[footer..footer + 124]);
        bytes[footer + 124..footer + 128].copy_from_slice(&footer_crc.to_le_bytes());
    }

    #[test]
    fn block_run_round_trip_is_deterministic_and_uses_dedicated_records() {
        let records = vec![
            record(b"a", 8_000),
            record(b"b", 8_000),
            record(b"c", 20_000),
            record(b"d", 1),
        ];
        let plan = plan(&records);
        let first = encode(&records, plan);
        assert_eq!(first, encode(&records, plan));
        crate::format::assert_cleanup_plan_transition(
            &first,
            plan,
            "7eff70c0f95ae079ed1a3ae4a86c435ba8c339185e2915acb8c8a974be303d42",
        );
        assert_eq!(
            blake3::hash(&first).to_hex().to_string(),
            "3889125223a5a06b7569f2e990106f48441fb82482753f842a68a673000ab558"
        );
        assert!(first.len() as u64 <= plan.maximum_final_bytes);
        let mut reader = BlockedRunReader::open(Cursor::new(first), plan).unwrap();
        assert_eq!(reader.records, records.len() as u64);
        let mut actual = Vec::new();
        while let Some(record) = reader.next_record().unwrap() {
            actual.push(record);
        }
        assert_eq!(actual, records);
    }

    #[test]
    fn every_frame_region_is_verified_before_open_returns() {
        let records = vec![
            record(b"a", 8_000),
            record(b"b", 8_000),
            record(b"c", 20_000),
        ];
        let plan = plan(&records);
        let valid = encode(&records, plan);
        for offset in [
            HEADER_BYTES,
            HEADER_BYTES + 20,
            HEADER_BYTES + 128,
            valid.len() - 9,
        ] {
            let mut damaged = valid.clone();
            damaged[offset] ^= 0x5a;
            assert!(BlockedRunReader::open(Cursor::new(damaged), plan).is_err());
        }
    }

    #[test]
    fn recomputed_outer_layers_do_not_hide_codec_or_record_corruption() {
        let records = vec![record(b"k", 32 * 1024)];
        let (adaptive_plan, _runtime, codecs) = adaptive(&records, RunCodecKey::lz4_fast());
        let valid = encode_with_codecs(&records, adaptive_plan, codecs.clone());

        let mut unknown_codec = valid.clone();
        unknown_codec[HEADER_BYTES + 12..HEADER_BYTES + 14]
            .copy_from_slice(&65_000_u16.to_le_bytes());
        repair_block_header_and_run_footer(&mut unknown_codec);
        assert!(
            BlockedRunReader::open_with_codecs(
                Cursor::new(unknown_codec),
                adaptive_plan,
                None,
                codecs.clone(),
            )
            .is_err()
        );

        let mut forged_decoded_crc = valid;
        forged_decoded_crc[HEADER_BYTES + 44] ^= 0x5a;
        repair_block_header_and_run_footer(&mut forged_decoded_crc);
        assert!(
            BlockedRunReader::open_with_codecs(
                Cursor::new(forged_decoded_crc),
                adaptive_plan,
                None,
                codecs,
            )
            .is_err()
        );

        let raw_records = vec![record(b"r", 1024)];
        let raw_plan = plan(&raw_records);
        let mut forged_record = encode(&raw_records, raw_plan);
        let payload = HEADER_BYTES + crate::RUN_BLOCK_HEADER_BYTES;
        forged_record[payload + 9] ^= 0x33;
        let footer = forged_record.len() - FOOTER_BYTES;
        let encoded_crc = checksum::hash(&forged_record[payload..footer]);
        forged_record[HEADER_BYTES + 40..HEADER_BYTES + 44]
            .copy_from_slice(&encoded_crc.to_le_bytes());
        forged_record[HEADER_BYTES + 44..HEADER_BYTES + 48]
            .copy_from_slice(&encoded_crc.to_le_bytes());
        repair_block_header_and_run_footer(&mut forged_record);
        assert!(BlockedRunReader::open(Cursor::new(forged_record), raw_plan).is_err());
    }
}
