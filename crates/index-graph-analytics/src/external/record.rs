use std::cmp::Ordering;

use cognivium_common::{Digest, Result, StableError, checksum};

const RECORD_VERSION: u8 = 1;
const RECORD_HEADER_BYTES: usize = 12;
const RECORD_CRC_BYTES: usize = 4;
const MAX_FIELD_BYTES: usize = 4_096;
const MAX_FIELDS: usize = 8;
const MAX_RECORD_BYTES: usize = 64 * 1024;

#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord)]
#[repr(u8)]
pub(crate) enum RecordKind {
    Endpoint = 1,
    EdgeBySource = 2,
    EdgeByDestination = 3,
    ForwardOrdinal = 4,
    ReverseOrdinal = 5,
    VertexOrdinal = 6,
    DestinationJoin = 7,
    ScoreResult = 8,
    MembershipResult = 9,
    WeightedEdge = 10,
}

impl RecordKind {
    fn parse(value: u8) -> Result<Self> {
        match value {
            1 => Ok(Self::Endpoint),
            2 => Ok(Self::EdgeBySource),
            3 => Ok(Self::EdgeByDestination),
            4 => Ok(Self::ForwardOrdinal),
            5 => Ok(Self::ReverseOrdinal),
            6 => Ok(Self::VertexOrdinal),
            7 => Ok(Self::DestinationJoin),
            8 => Ok(Self::ScoreResult),
            9 => Ok(Self::MembershipResult),
            10 => Ok(Self::WeightedEdge),
            _ => Err(corrupt("external graph record kind is unknown")),
        }
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) struct ResultTenantSpan {
    pub(crate) first: u32,
    pub(crate) last: u32,
}

impl ResultTenantSpan {
    pub(crate) fn new(first: u32, last: u32) -> Result<Self> {
        if first > last {
            return Err(invalid("result tenant ordinal span is reversed"));
        }
        Ok(Self { first, last })
    }
}

/// Versioned external-sort record. Ordering includes kind and canonical key;
/// payload never participates in ordering or duplicate identity.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct RunRecord {
    kind: RecordKind,
    key: Vec<u8>,
    value: Vec<u8>,
}

impl RunRecord {
    pub(crate) fn new(kind: RecordKind, key: Vec<u8>, value: Vec<u8>) -> Result<Self> {
        let record = Self {
            kind,
            key: exact(key),
            value: exact(value),
        };
        record.validate()?;
        Ok(record)
    }

    pub(crate) fn endpoint(tenant: &str, vertex: &str) -> Result<Self> {
        Self::new(
            RecordKind::Endpoint,
            encode_key_fields(&[tenant.as_bytes(), vertex.as_bytes()])?,
            encode_value_fields(&[])?,
        )
    }

    pub(crate) fn edge(
        order: RecordKind,
        tenant: &str,
        source: &str,
        destination: &str,
        claim: &str,
        relationship: &str,
    ) -> Result<Self> {
        let ordered = match order {
            RecordKind::EdgeBySource => [source.as_bytes(), destination.as_bytes()],
            RecordKind::EdgeByDestination => [destination.as_bytes(), source.as_bytes()],
            _ => {
                return Err(invalid(
                    "edge record requires a source or destination order",
                ));
            }
        };
        Self::new(
            order,
            encode_key_fields(&[tenant.as_bytes(), ordered[0], ordered[1], claim.as_bytes()])?,
            encode_value_fields(&[relationship.as_bytes()])?,
        )
    }

    pub(crate) fn ordinal_edge(
        order: RecordKind,
        tenant: &str,
        source: u32,
        destination: u32,
        claim: &str,
    ) -> Result<Self> {
        let source = source.to_be_bytes();
        let destination = destination.to_be_bytes();
        let ordered = match order {
            RecordKind::ForwardOrdinal => [source.as_slice(), destination.as_slice()],
            RecordKind::ReverseOrdinal => [destination.as_slice(), source.as_slice()],
            _ => return Err(invalid("ordinal record requires forward or reverse order")),
        };
        Self::new(
            order,
            encode_key_fields(&[tenant.as_bytes(), ordered[0], ordered[1], claim.as_bytes()])?,
            encode_value_fields(&[source.as_slice(), destination.as_slice()])?,
        )
    }

    pub(crate) fn vertex_ordinal(tenant: &str, vertex: &str, ordinal: u32) -> Result<Self> {
        Self::new(
            RecordKind::VertexOrdinal,
            encode_key_fields(&[tenant.as_bytes(), vertex.as_bytes()])?,
            encode_value_fields(&[ordinal.to_be_bytes().as_slice()])?,
        )
    }

    pub(crate) fn destination_join(
        tenant: &str,
        source: &str,
        destination: &str,
        claim: &str,
        relationship: &str,
        source_ordinal: u32,
    ) -> Result<Self> {
        Self::new(
            RecordKind::DestinationJoin,
            encode_key_fields(&[
                tenant.as_bytes(),
                destination.as_bytes(),
                source.as_bytes(),
                claim.as_bytes(),
            ])?,
            encode_value_fields(&[
                relationship.as_bytes(),
                source_ordinal.to_be_bytes().as_slice(),
            ])?,
        )
    }

    pub(crate) fn score_result(
        job: &str,
        tenant: &str,
        ordinal: u32,
        value: f64,
        span: ResultTenantSpan,
    ) -> Result<Self> {
        let kind = [1_u8];
        let ordinal = ordinal.to_be_bytes();
        let first = span.first.to_be_bytes();
        let last = span.last.to_be_bytes();
        let value = canonical_score(value)?.to_bits().to_le_bytes();
        Self::new(
            RecordKind::ScoreResult,
            encode_key_fields(&[job.as_bytes(), tenant.as_bytes(), &kind, &ordinal])?,
            encode_value_fields(&[&first, &last, &value])?,
        )
    }

    pub(crate) fn similarity_result(
        job: &str,
        tenant: &str,
        pair_ordinal: u32,
        pair: (u32, u32),
        value: f64,
        span: ResultTenantSpan,
    ) -> Result<Self> {
        let kind = [2_u8];
        let ordinal = pair_ordinal.to_be_bytes();
        let first = span.first.to_be_bytes();
        let last = span.last.to_be_bytes();
        let left = pair.0.to_be_bytes();
        let right = pair.1.to_be_bytes();
        let value = canonical_score(value)?.to_bits().to_le_bytes();
        Self::new(
            RecordKind::ScoreResult,
            encode_key_fields(&[job.as_bytes(), tenant.as_bytes(), &kind, &ordinal])?,
            encode_value_fields(&[&first, &last, &left, &right, &value])?,
        )
    }

    pub(crate) fn membership_result(
        job: &str,
        tenant: &str,
        ordinal: u32,
        community: u32,
        span: ResultTenantSpan,
    ) -> Result<Self> {
        let kind = [1_u8];
        let ordinal = ordinal.to_be_bytes();
        let first = span.first.to_be_bytes();
        let last = span.last.to_be_bytes();
        let community = community.to_be_bytes();
        Self::new(
            RecordKind::MembershipResult,
            encode_key_fields(&[job.as_bytes(), tenant.as_bytes(), &kind, &ordinal])?,
            encode_value_fields(&[&first, &last, &community])?,
        )
    }

    pub(crate) fn weighted_edge(source: u32, destination: u32, weight: u64) -> Result<Self> {
        if weight == 0 {
            return Err(invalid("weighted run record weight must be non-zero"));
        }
        Self::new(
            RecordKind::WeightedEdge,
            encode_key_fields(&[
                source.to_be_bytes().as_slice(),
                destination.to_be_bytes().as_slice(),
            ])?,
            encode_value_fields(&[weight.to_le_bytes().as_slice()])?,
        )
    }

    pub(crate) fn decode_weighted_edge(&self) -> Result<(u32, u32, u64)> {
        if self.kind != RecordKind::WeightedEdge {
            return Err(corrupt("run record is not a weighted edge"));
        }
        let key = self.key_fields()?;
        let [source, destination] = key.as_slice() else {
            return Err(corrupt("weighted run key field count differs"));
        };
        let value = self.value_fields()?;
        let [weight] = value.as_slice() else {
            return Err(corrupt("weighted run value field count differs"));
        };
        let source = u32::from_be_bytes(
            (*source)
                .try_into()
                .map_err(|_| corrupt("weighted run source width differs"))?,
        );
        let destination = u32::from_be_bytes(
            (*destination)
                .try_into()
                .map_err(|_| corrupt("weighted run destination width differs"))?,
        );
        let weight = u64::from_le_bytes(
            (*weight)
                .try_into()
                .map_err(|_| corrupt("weighted run weight width differs"))?,
        );
        if weight == 0 {
            return Err(corrupt("weighted run record has zero weight"));
        }
        Ok((source, destination, weight))
    }

    pub(crate) fn kind(&self) -> RecordKind {
        self.kind
    }

    pub(crate) fn key(&self) -> &[u8] {
        &self.key
    }

    pub(crate) fn value(&self) -> &[u8] {
        &self.value
    }

    pub(crate) fn same_identity(&self, other: &Self) -> bool {
        self.kind == other.kind && self.key == other.key
    }

    pub(crate) fn encoded_bytes(&self) -> Result<usize> {
        RECORD_HEADER_BYTES
            .checked_add(self.key.len())
            .and_then(|bytes| bytes.checked_add(self.value.len()))
            .and_then(|bytes| bytes.checked_add(RECORD_CRC_BYTES))
            .filter(|bytes| *bytes <= MAX_RECORD_BYTES)
            .ok_or_else(|| limit("external graph record exceeds wire limit"))
    }

    pub(crate) fn encode(&self, output: &mut Vec<u8>) -> Result<usize> {
        self.validate()?;
        let encoded = self.encoded_bytes()?;
        output
            .try_reserve(encoded)
            .map_err(|_| limit("external graph record allocation failed"))?;
        let start = output.len();
        output.push(RECORD_VERSION);
        output.push(self.kind as u8);
        output.extend_from_slice(&0_u16.to_le_bytes());
        output.extend_from_slice(
            &u32::try_from(self.key.len())
                .map_err(|_| limit("external graph key exceeds u32"))?
                .to_le_bytes(),
        );
        output.extend_from_slice(
            &u32::try_from(self.value.len())
                .map_err(|_| limit("external graph value exceeds u32"))?
                .to_le_bytes(),
        );
        output.extend_from_slice(&self.key);
        output.extend_from_slice(&self.value);
        let crc = checksum::hash(&output[start..]);
        output.extend_from_slice(&crc.to_le_bytes());
        Ok(encoded)
    }

    pub(crate) fn decode(bytes: &[u8], offset: usize) -> Result<(Self, usize)> {
        let header_end = offset
            .checked_add(RECORD_HEADER_BYTES)
            .ok_or_else(|| corrupt("external graph record header offset overflow"))?;
        let header = bytes
            .get(offset..header_end)
            .ok_or_else(|| corrupt("external graph record header is truncated"))?;
        if header[0] != RECORD_VERSION || header[2..4] != [0, 0] {
            return Err(corrupt("external graph record header is incompatible"));
        }
        let kind = RecordKind::parse(header[1])?;
        let key_bytes = read_u32(&header[4..8])? as usize;
        let value_bytes = read_u32(&header[8..12])? as usize;
        let encoded = RECORD_HEADER_BYTES
            .checked_add(key_bytes)
            .and_then(|value| value.checked_add(value_bytes))
            .and_then(|value| value.checked_add(RECORD_CRC_BYTES))
            .filter(|value| *value <= MAX_RECORD_BYTES)
            .ok_or_else(|| corrupt("external graph record length is invalid"))?;
        let end = offset
            .checked_add(encoded)
            .ok_or_else(|| corrupt("external graph record end offset overflow"))?;
        let wire = bytes
            .get(offset..end)
            .ok_or_else(|| corrupt("external graph record body is truncated"))?;
        let crc_offset = encoded - RECORD_CRC_BYTES;
        let expected = read_u32(&wire[crc_offset..])?;
        if checksum::hash(&wire[..crc_offset]) != expected {
            return Err(corrupt("external graph record CRC is invalid"));
        }
        let key_start = RECORD_HEADER_BYTES;
        let value_start = key_start + key_bytes;
        let record = Self::new(
            kind,
            wire[key_start..value_start].to_vec(),
            wire[value_start..crc_offset].to_vec(),
        )
        .map_err(|_| corrupt("external graph record payload is invalid"))?;
        Ok((record, encoded))
    }

    pub(crate) fn key_fields(&self) -> Result<Vec<&[u8]>> {
        decode_fields(&self.key, true)
    }

    pub(crate) fn value_fields(&self) -> Result<Vec<&[u8]>> {
        decode_fields(&self.value, false)
    }

    pub(crate) fn key_digest(&self) -> Digest {
        Digest::from_blake3_bytes(self.key_digest_bytes())
    }

    pub(crate) fn key_digest_bytes(&self) -> [u8; 32] {
        let mut bytes = Vec::with_capacity(self.key.len() + 1);
        bytes.push(self.kind as u8);
        bytes.extend_from_slice(&self.key);
        *blake3::hash(&bytes).as_bytes()
    }

    fn validate(&self) -> Result<()> {
        if self.key.is_empty() || self.encoded_bytes()? > MAX_RECORD_BYTES {
            return Err(invalid("external graph record shape is invalid"));
        }
        decode_fields(&self.key, true)?;
        decode_fields(&self.value, false)?;
        Ok(())
    }
}

fn canonical_score(value: f64) -> Result<f64> {
    if !value.is_finite() {
        return Err(invalid("external result score is not finite"));
    }
    Ok(if value == 0.0 { 0.0 } else { value })
}

impl Ord for RunRecord {
    fn cmp(&self, other: &Self) -> Ordering {
        self.kind
            .cmp(&other.kind)
            .then_with(|| self.key.cmp(&other.key))
            .then_with(|| self.value.cmp(&other.value))
    }
}

impl PartialOrd for RunRecord {
    fn partial_cmp(&self, other: &Self) -> Option<Ordering> {
        Some(self.cmp(other))
    }
}

fn encode_key_fields(fields: &[&[u8]]) -> Result<Vec<u8>> {
    encode_fields(fields, true)
}

fn encode_value_fields(fields: &[&[u8]]) -> Result<Vec<u8>> {
    encode_fields(fields, false)
}

fn encode_fields(fields: &[&[u8]], ordered: bool) -> Result<Vec<u8>> {
    if fields.len() > MAX_FIELDS || (ordered && fields.is_empty()) {
        return Err(invalid("external graph field count is invalid"));
    }
    let capacity = fields.iter().try_fold(1_usize, |total, value| {
        if value.len() > MAX_FIELD_BYTES {
            return Err(limit("external graph field exceeds byte limit"));
        }
        total
            .checked_add(4)
            .and_then(|bytes| bytes.checked_add(value.len()))
            .ok_or_else(|| limit("external graph field bytes overflow"))
    })?;
    let mut output = Vec::new();
    output
        .try_reserve_exact(capacity)
        .map_err(|_| limit("external graph field allocation failed"))?;
    output.push(fields.len() as u8);
    for field in fields {
        let length =
            u32::try_from(field.len()).map_err(|_| limit("external graph field exceeds u32"))?;
        if ordered {
            output.extend_from_slice(&length.to_be_bytes());
        } else {
            output.extend_from_slice(&length.to_le_bytes());
        }
        output.extend_from_slice(field);
    }
    Ok(output)
}

fn decode_fields(bytes: &[u8], ordered: bool) -> Result<Vec<&[u8]>> {
    let (&count, mut rest) = bytes
        .split_first()
        .ok_or_else(|| corrupt("external graph field list is truncated"))?;
    if usize::from(count) > MAX_FIELDS || (ordered && count == 0) {
        return Err(corrupt("external graph field count is invalid"));
    }
    let mut fields = Vec::new();
    fields
        .try_reserve_exact(usize::from(count))
        .map_err(|_| limit("external graph field directory allocation failed"))?;
    for _ in 0..count {
        let length_bytes = rest
            .get(..4)
            .ok_or_else(|| corrupt("external graph field length is truncated"))?;
        let length = if ordered {
            u32::from_be_bytes(
                length_bytes
                    .try_into()
                    .map_err(|_| corrupt("external graph field length width differs"))?,
            )
        } else {
            read_u32(length_bytes)?
        } as usize;
        if length > MAX_FIELD_BYTES {
            return Err(corrupt("external graph field exceeds byte limit"));
        }
        rest = &rest[4..];
        let (field, tail) = rest
            .split_at_checked(length)
            .ok_or_else(|| corrupt("external graph field bytes are truncated"))?;
        fields.push(field);
        rest = tail;
    }
    if !rest.is_empty() {
        return Err(corrupt("external graph field list has trailing bytes"));
    }
    Ok(fields)
}

fn read_u32(bytes: &[u8]) -> Result<u32> {
    Ok(u32::from_le_bytes(
        bytes
            .get(..4)
            .ok_or_else(|| corrupt("external graph u32 is truncated"))?
            .try_into()
            .map_err(|_| corrupt("external graph u32 width differs"))?,
    ))
}

fn exact(bytes: Vec<u8>) -> Vec<u8> {
    bytes.into_boxed_slice().into_vec()
}

fn invalid(message: impl Into<String>) -> StableError {
    StableError::new("GRAPH_ANALYTICS_EXTERNAL_RECORD", message)
}

fn limit(message: impl Into<String>) -> StableError {
    StableError::new("GRAPH_ANALYTICS_LIMIT", message)
}

fn corrupt(message: impl Into<String>) -> StableError {
    StableError::new("GRAPH_ANALYTICS_EXTERNAL_CORRUPT", message)
}

#[cfg(test)]
mod tests {
    use cognivium_common::checksum::{Crc32Kernel, Crc32Mode};

    use super::*;

    #[test]
    fn every_record_kind_round_trips_and_has_a_strict_order() {
        let records = vec![
            RunRecord::endpoint("tenant", "source").unwrap(),
            RunRecord::edge(
                RecordKind::EdgeBySource,
                "tenant",
                "source",
                "destination",
                "claim",
                "rel",
            )
            .unwrap(),
            RunRecord::edge(
                RecordKind::EdgeByDestination,
                "tenant",
                "source",
                "destination",
                "claim",
                "rel",
            )
            .unwrap(),
            RunRecord::ordinal_edge(RecordKind::ForwardOrdinal, "tenant", 7, 11, "claim").unwrap(),
            RunRecord::ordinal_edge(RecordKind::ReverseOrdinal, "tenant", 7, 11, "claim").unwrap(),
            RunRecord::weighted_edge(7, 11, 13).unwrap(),
        ];
        assert!(records.windows(2).all(|pair| pair[0] < pair[1]));
        for record in records {
            let mut wire = Vec::new();
            let encoded = record.encode(&mut wire).unwrap();
            let (decoded, consumed) = RunRecord::decode(&wire, 0).unwrap();
            assert_eq!(record, decoded);
            assert_eq!(encoded, consumed);
            assert_eq!(consumed, wire.len());
            assert!(!decoded.key_fields().unwrap().is_empty());
        }
    }

    #[test]
    fn record_crc_detects_every_single_bit_sample() {
        let record = RunRecord::edge(
            RecordKind::EdgeBySource,
            "tenant",
            "source",
            "destination",
            "claim",
            "relationship",
        )
        .unwrap();
        let mut wire = Vec::new();
        record.encode(&mut wire).unwrap();
        for offset in (0..wire.len()).step_by(7) {
            let mut damaged = wire.clone();
            damaged[offset] ^= 1;
            assert!(RunRecord::decode(&damaged, 0).is_err(), "offset {offset}");
        }
    }

    #[test]
    fn crc_backend_identity_preserves_record_bytes() {
        let record = RunRecord::endpoint("tenant", "vertex").unwrap();
        let mut wire = Vec::new();
        record.encode(&mut wire).unwrap();
        let body = &wire[..wire.len() - RECORD_CRC_BYTES];
        let portable = Crc32Kernel::new(Crc32Mode::Portable).unwrap().hash(body);
        let automatic = Crc32Kernel::new(Crc32Mode::Auto).unwrap().hash(body);
        assert_eq!(portable, automatic);
        assert_eq!(automatic, read_u32(&wire[wire.len() - 4..]).unwrap());
    }

    #[test]
    fn value_and_ordinal_fields_are_unambiguous() {
        let record =
            RunRecord::ordinal_edge(RecordKind::ForwardOrdinal, "tenant", 7, 11, "claim").unwrap();
        assert_eq!(record.kind(), RecordKind::ForwardOrdinal);
        assert_eq!(
            record.value_fields().unwrap(),
            [7_u32.to_be_bytes(), 11_u32.to_be_bytes()]
        );
        assert_ne!(record.key_digest(), Digest::blake3(record.key()));
        assert!(!record.value().is_empty());
    }

    #[test]
    fn weighted_edges_order_by_unsigned_ordinals_and_reject_zero() {
        let mut records = [
            RunRecord::weighted_edge(2, 0, 9).unwrap(),
            RunRecord::weighted_edge(0, u32::MAX, 7).unwrap(),
            RunRecord::weighted_edge(0, 1, 5).unwrap(),
        ];
        records.sort_unstable();
        assert_eq!(records[0].decode_weighted_edge().unwrap(), (0, 1, 5));
        assert_eq!(records[1].decode_weighted_edge().unwrap(), (0, u32::MAX, 7));
        assert_eq!(records[2].decode_weighted_edge().unwrap(), (2, 0, 9));
        assert!(RunRecord::weighted_edge(0, 0, 0).is_err());
    }

    #[test]
    fn result_records_are_canonical_typed_and_reject_non_finite_scores() {
        let span = ResultTenantSpan::new(10, 19).unwrap();
        let score = RunRecord::score_result("rank", "tenant", 10, -0.0, span).unwrap();
        let similarity =
            RunRecord::similarity_result("rank", "tenant", 0, (10, 11), 0.5, span).unwrap();
        let membership = RunRecord::membership_result("wcc", "tenant", 10, 10, span).unwrap();
        assert_eq!(score.kind(), RecordKind::ScoreResult);
        assert_eq!(similarity.kind(), RecordKind::ScoreResult);
        assert_eq!(membership.kind(), RecordKind::MembershipResult);
        assert!(score < similarity);
        assert_eq!(
            score.value_fields().unwrap()[2],
            0.0_f64.to_bits().to_le_bytes()
        );
        assert!(RunRecord::score_result("rank", "tenant", 10, f64::NAN, span).is_err());
        assert!(ResultTenantSpan::new(19, 10).is_err());
    }

    #[test]
    fn oversize_and_trailing_fields_fail_closed() {
        assert!(RunRecord::endpoint("tenant", &"v".repeat(MAX_FIELD_BYTES + 1)).is_err());
        let mut malformed = encode_key_fields(&[b"tenant", b"vertex"]).unwrap();
        malformed.push(0);
        assert!(
            RunRecord::new(
                RecordKind::Endpoint,
                malformed,
                encode_value_fields(&[]).unwrap()
            )
            .is_err()
        );
    }
}
