use std::cmp::Ordering;

use cognivium_common::{Result, StableError};

use super::{corrupt, limit};

const DATA_MAGIC: &[u8; 8] = b"CGAVTXD2";
const ROOT_MAGIC: &[u8; 8] = b"CGAVTXR2";
const LOGICAL_VERSION: u16 = 1;
const DATA_HEADER_BYTES: usize = 32;
const ROOT_HEADER_BYTES: usize = 32;
const ROUTE_ENTRY_BYTES: usize = 32;
pub(crate) const RESTART_INTERVAL: u16 = 16;
const MAXIMUM_FIELD_BYTES: usize = 4_096;
const MAXIMUM_IDENTITY_BYTES: usize = 2 * MAXIMUM_FIELD_BYTES + 4;

#[derive(Debug)]
pub(crate) struct VertexPageSizer {
    maximum_page_bytes: usize,
    records: usize,
    area_bytes: usize,
    previous_identity: Vec<u8>,
}

impl VertexPageSizer {
    pub(crate) fn new(maximum_page_bytes: u32) -> Result<Self> {
        if !(32 * 1024..=64 * 1024).contains(&maximum_page_bytes) {
            return Err(limit("vertex page sizer bound is invalid"));
        }
        Ok(Self {
            maximum_page_bytes: maximum_page_bytes as usize,
            records: 0,
            area_bytes: 0,
            previous_identity: Vec::new(),
        })
    }

    /// Returns false without mutation when the record belongs in the next
    /// page. A first record that cannot fit fails because retry cannot help.
    pub(crate) fn try_push(&mut self, record: &VertexIdentity) -> Result<bool> {
        let identity = encode_identity(&record.tenant, &record.vertex)?;
        let restart = self.records.is_multiple_of(usize::from(RESTART_INTERVAL));
        let shared = if restart {
            0
        } else {
            common_prefix(&self.previous_identity, &identity).min(u16::MAX as usize)
        };
        let record_bytes = 4_usize
            .checked_add(identity.len() - shared)
            .ok_or_else(|| limit("vertex record size overflow"))?;
        let records = self
            .records
            .checked_add(1)
            .ok_or_else(|| limit("vertex page record count overflow"))?;
        let area = self
            .area_bytes
            .checked_add(record_bytes)
            .ok_or_else(|| limit("vertex page record area overflow"))?;
        let restarts = records.div_ceil(usize::from(RESTART_INTERVAL));
        let total = DATA_HEADER_BYTES
            .checked_add(area)
            .and_then(|bytes| bytes.checked_add(restarts.checked_mul(4)?))
            .and_then(|bytes| bytes.checked_add(4))
            .ok_or_else(|| limit("vertex projected page size overflow"))?;
        if total > self.maximum_page_bytes {
            if self.records == 0 {
                return Err(limit("one vertex identity cannot fit a data page"));
            }
            return Ok(false);
        }
        self.records = records;
        self.area_bytes = area;
        self.previous_identity = identity;
        Ok(true)
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct VertexIdentity {
    pub(crate) ordinal: u32,
    pub(crate) tenant: String,
    pub(crate) vertex: String,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) struct VertexRoute {
    pub(crate) first_ordinal: u32,
    pub(crate) last_ordinal: u32,
    pub(crate) page_id: u64,
    pub(crate) offset: u64,
    pub(crate) span_bytes: u32,
    pub(crate) record_count: u32,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct VertexRoot {
    pub(crate) vertices: u64,
    pub(crate) routes: Vec<VertexRoute>,
}

pub(crate) fn ordinal_fence(ordinal: u32) -> [u8; 32] {
    let mut fence = [0_u8; 32];
    fence[0] = 1;
    fence[1..5].copy_from_slice(&ordinal.to_be_bytes());
    fence
}

pub(crate) fn encode_data_page(
    records: &[VertexIdentity],
    maximum_page_bytes: u32,
) -> Result<Vec<u8>> {
    if records.is_empty()
        || !(32 * 1024..=64 * 1024).contains(&maximum_page_bytes)
        || records.len() > u32::MAX as usize
    {
        return Err(limit("vertex data page input is invalid"));
    }
    validate_ordinals(records)?;
    let mut area = Vec::new();
    let mut restarts = Vec::new();
    let mut previous = Vec::new();
    for (index, record) in records.iter().enumerate() {
        let identity = encode_identity(&record.tenant, &record.vertex)?;
        let restart = index % usize::from(RESTART_INTERVAL) == 0;
        let shared = if restart {
            restarts.push(to_u32(area.len(), "vertex restart offset exceeds u32")?);
            0
        } else {
            common_prefix(&previous, &identity).min(u16::MAX as usize)
        };
        let suffix = &identity[shared..];
        area.try_reserve(4 + suffix.len())
            .map_err(|_| limit("vertex record area allocation failed"))?;
        area.extend_from_slice(
            &u16::try_from(shared)
                .map_err(|_| limit("vertex shared prefix exceeds u16"))?
                .to_le_bytes(),
        );
        area.extend_from_slice(
            &u16::try_from(suffix.len())
                .map_err(|_| limit("vertex identity suffix exceeds u16"))?
                .to_le_bytes(),
        );
        area.extend_from_slice(suffix);
        previous = identity;
    }
    let directory_bytes = restarts
        .len()
        .checked_mul(4)
        .and_then(|bytes| bytes.checked_add(4))
        .ok_or_else(|| limit("vertex restart directory size overflow"))?;
    let total = DATA_HEADER_BYTES
        .checked_add(area.len())
        .and_then(|bytes| bytes.checked_add(directory_bytes))
        .filter(|bytes| *bytes <= maximum_page_bytes as usize)
        .ok_or_else(|| limit("vertex data page exceeds decoded page bound"))?;
    let mut output = Vec::new();
    output
        .try_reserve_exact(total)
        .map_err(|_| limit("vertex data page allocation failed"))?;
    output.extend_from_slice(DATA_MAGIC);
    output.extend_from_slice(&LOGICAL_VERSION.to_le_bytes());
    output.extend_from_slice(&RESTART_INTERVAL.to_le_bytes());
    output.extend_from_slice(
        &to_u32(records.len(), "vertex record count exceeds u32")?.to_le_bytes(),
    );
    output.extend_from_slice(&records[0].ordinal.to_le_bytes());
    output.extend_from_slice(&records[records.len() - 1].ordinal.to_le_bytes());
    output.extend_from_slice(&to_u32(area.len(), "vertex record area exceeds u32")?.to_le_bytes());
    output.extend_from_slice(&0_u32.to_le_bytes());
    output.extend_from_slice(&area);
    for restart in &restarts {
        output.extend_from_slice(&restart.to_le_bytes());
    }
    output.extend_from_slice(
        &to_u32(restarts.len(), "vertex restart count exceeds u32")?.to_le_bytes(),
    );
    Ok(output)
}

pub(crate) fn decode_data_page(bytes: &[u8]) -> Result<Vec<VertexIdentity>> {
    let view = DataPageView::parse(bytes)?;
    let mut records = Vec::new();
    records
        .try_reserve_exact(view.records as usize)
        .map_err(|_| limit("vertex decoded record allocation failed"))?;
    let mut cursor = 0_usize;
    let mut previous = Vec::new();
    let mut restart_index = 0_usize;
    for row in 0..view.records {
        if row % u32::from(RESTART_INTERVAL) == 0 {
            if view.restarts[restart_index] as usize != cursor {
                return Err(corrupt("vertex restart does not point to its record"));
            }
            restart_index += 1;
        }
        let (identity, consumed, shared) = decode_record(view.area, cursor, &previous)?;
        if row % u32::from(RESTART_INTERVAL) == 0 && shared != 0 {
            return Err(corrupt("vertex restart record has a shared prefix"));
        }
        cursor = cursor
            .checked_add(consumed)
            .ok_or_else(|| corrupt("vertex record cursor overflow"))?;
        let (tenant, vertex) = decode_identity(&identity)?;
        let ordinal = view
            .first_ordinal
            .checked_add(row)
            .ok_or_else(|| corrupt("vertex ordinal overflow"))?;
        if let Some(prior) = records.last() {
            validate_identity_order(prior, tenant, vertex)?;
        }
        records.push(VertexIdentity {
            ordinal,
            tenant: tenant.to_owned(),
            vertex: vertex.to_owned(),
        });
        previous = identity;
    }
    if cursor != view.area.len() || restart_index != view.restarts.len() {
        return Err(corrupt(
            "vertex record or restart directory has trailing bytes",
        ));
    }
    Ok(records)
}

pub(crate) fn lookup_data_page(bytes: &[u8], ordinal: u32) -> Result<VertexIdentity> {
    let view = DataPageView::parse(bytes)?;
    if ordinal < view.first_ordinal || ordinal > view.last_ordinal {
        return Err(StableError::new(
            "GRAPH_ANALYTICS_VERTEX_NOT_FOUND",
            "ordinal is outside vertex page fence",
        ));
    }
    let target = ordinal - view.first_ordinal;
    let restart = target / u32::from(RESTART_INTERVAL);
    let mut row = restart * u32::from(RESTART_INTERVAL);
    let mut cursor = view.restarts[restart as usize] as usize;
    let mut previous = Vec::new();
    loop {
        let (identity, consumed, shared) = decode_record(view.area, cursor, &previous)?;
        if row == restart * u32::from(RESTART_INTERVAL) && shared != 0 {
            return Err(corrupt("vertex lookup restart has a shared prefix"));
        }
        if row == target {
            let (tenant, vertex) = decode_identity(&identity)?;
            return Ok(VertexIdentity {
                ordinal,
                tenant: tenant.to_owned(),
                vertex: vertex.to_owned(),
            });
        }
        cursor = cursor
            .checked_add(consumed)
            .ok_or_else(|| corrupt("vertex lookup cursor overflow"))?;
        previous = identity;
        row += 1;
    }
}

pub(crate) fn encode_root(root: &VertexRoot, maximum_root_bytes: u32) -> Result<Vec<u8>> {
    validate_root(root, None)?;
    let total = ROOT_HEADER_BYTES
        .checked_add(
            root.routes
                .len()
                .checked_mul(ROUTE_ENTRY_BYTES)
                .ok_or_else(|| limit("vertex root route bytes overflow"))?,
        )
        .filter(|bytes| *bytes <= maximum_root_bytes as usize)
        .ok_or_else(|| limit("vertex root exceeds configured resident bound"))?;
    let mut output = Vec::new();
    output
        .try_reserve_exact(total)
        .map_err(|_| limit("vertex root allocation failed"))?;
    output.extend_from_slice(ROOT_MAGIC);
    output.extend_from_slice(&LOGICAL_VERSION.to_le_bytes());
    output.extend_from_slice(&(ROUTE_ENTRY_BYTES as u16).to_le_bytes());
    output.extend_from_slice(
        &to_u32(root.routes.len(), "vertex root route count exceeds u32")?.to_le_bytes(),
    );
    output.extend_from_slice(&root.vertices.to_le_bytes());
    output.extend_from_slice(&(root.routes.len() as u64).to_le_bytes());
    for route in &root.routes {
        output.extend_from_slice(&route.first_ordinal.to_le_bytes());
        output.extend_from_slice(&route.last_ordinal.to_le_bytes());
        output.extend_from_slice(&route.page_id.to_le_bytes());
        output.extend_from_slice(&route.offset.to_le_bytes());
        output.extend_from_slice(&route.span_bytes.to_le_bytes());
        output.extend_from_slice(&route.record_count.to_le_bytes());
    }
    Ok(output)
}

pub(crate) fn decode_root(
    bytes: &[u8],
    maximum_root_bytes: u32,
    root_offset: u64,
) -> Result<VertexRoot> {
    if bytes.len() < ROOT_HEADER_BYTES || bytes.len() > maximum_root_bytes as usize {
        return Err(corrupt("vertex root length is invalid"));
    }
    if bytes.get(..8) != Some(ROOT_MAGIC)
        || read_u16(bytes, 8)? != LOGICAL_VERSION
        || read_u16(bytes, 10)? != ROUTE_ENTRY_BYTES as u16
    {
        return Err(corrupt("vertex root identity is invalid"));
    }
    let entries = read_u32(bytes, 12)? as usize;
    let vertices = read_u64(bytes, 16)?;
    if read_u64(bytes, 24)? != entries as u64 {
        return Err(corrupt("vertex root data page count differs"));
    }
    let expected = ROOT_HEADER_BYTES
        .checked_add(
            entries
                .checked_mul(ROUTE_ENTRY_BYTES)
                .ok_or_else(|| corrupt("vertex root route bytes overflow"))?,
        )
        .ok_or_else(|| corrupt("vertex root length overflow"))?;
    if bytes.len() != expected {
        return Err(corrupt("vertex root has truncated or trailing bytes"));
    }
    let mut routes = Vec::new();
    routes
        .try_reserve_exact(entries)
        .map_err(|_| limit("vertex root route allocation failed"))?;
    for entry in bytes[ROOT_HEADER_BYTES..]
        .as_chunks::<ROUTE_ENTRY_BYTES>()
        .0
    {
        routes.push(VertexRoute {
            first_ordinal: read_u32(entry, 0)?,
            last_ordinal: read_u32(entry, 4)?,
            page_id: read_u64(entry, 8)?,
            offset: read_u64(entry, 16)?,
            span_bytes: read_u32(entry, 24)?,
            record_count: read_u32(entry, 28)?,
        });
    }
    let root = VertexRoot { vertices, routes };
    validate_root(&root, Some(root_offset))?;
    Ok(root)
}

impl VertexRoot {
    pub(crate) fn route(&self, ordinal: u32) -> Option<VertexRoute> {
        let index = self
            .routes
            .partition_point(|route| route.last_ordinal < ordinal);
        self.routes
            .get(index)
            .copied()
            .filter(|route| route.first_ordinal <= ordinal)
    }
}

#[derive(Debug)]
struct DataPageView<'a> {
    records: u32,
    first_ordinal: u32,
    last_ordinal: u32,
    area: &'a [u8],
    restarts: Vec<u32>,
}

impl<'a> DataPageView<'a> {
    fn parse(bytes: &'a [u8]) -> Result<Self> {
        if bytes.len() < DATA_HEADER_BYTES + 8 || bytes.get(..8) != Some(DATA_MAGIC) {
            return Err(corrupt("vertex data page identity or length is invalid"));
        }
        if read_u16(bytes, 8)? != LOGICAL_VERSION
            || read_u16(bytes, 10)? != RESTART_INTERVAL
            || read_u32(bytes, 28)? != 0
        {
            return Err(corrupt("vertex data page header is incompatible"));
        }
        let records = read_u32(bytes, 12)?;
        let first_ordinal = read_u32(bytes, 16)?;
        let last_ordinal = read_u32(bytes, 20)?;
        let area_bytes = read_u32(bytes, 24)? as usize;
        if records == 0
            || first_ordinal
                .checked_add(records - 1)
                .is_none_or(|last| last != last_ordinal)
        {
            return Err(corrupt("vertex data page ordinal fence is invalid"));
        }
        let restart_count = records.div_ceil(u32::from(RESTART_INTERVAL));
        let directory_bytes = (restart_count as usize)
            .checked_mul(4)
            .and_then(|value| value.checked_add(4))
            .ok_or_else(|| corrupt("vertex restart directory size overflow"))?;
        let expected = DATA_HEADER_BYTES
            .checked_add(area_bytes)
            .and_then(|value| value.checked_add(directory_bytes))
            .ok_or_else(|| corrupt("vertex data page length overflow"))?;
        if expected != bytes.len()
            || read_u32(bytes, bytes.len() - 4)? != restart_count
            || area_bytes == 0
        {
            return Err(corrupt("vertex data page directory shape differs"));
        }
        let area = &bytes[DATA_HEADER_BYTES..DATA_HEADER_BYTES + area_bytes];
        let directory = &bytes[DATA_HEADER_BYTES + area_bytes..bytes.len() - 4];
        let mut restarts = Vec::new();
        restarts
            .try_reserve_exact(restart_count as usize)
            .map_err(|_| limit("vertex restart allocation failed"))?;
        for offset in directory.as_chunks::<4>().0 {
            restarts.push(read_u32(offset, 0)?);
        }
        if restarts.first() != Some(&0)
            || restarts.windows(2).any(|pair| pair[0] >= pair[1])
            || restarts
                .last()
                .is_none_or(|offset| *offset as usize >= area.len())
        {
            return Err(corrupt("vertex restart offsets are invalid"));
        }
        Ok(Self {
            records,
            first_ordinal,
            last_ordinal,
            area,
            restarts,
        })
    }
}

fn validate_ordinals(records: &[VertexIdentity]) -> Result<()> {
    for pair in records.windows(2) {
        if pair[0].ordinal.checked_add(1) != Some(pair[1].ordinal)
            || compare_identity(
                pair[0].tenant.as_bytes(),
                pair[0].vertex.as_bytes(),
                pair[1].tenant.as_bytes(),
                pair[1].vertex.as_bytes(),
            ) != Ordering::Less
        {
            return Err(corrupt(
                "vertex page records are not canonical and contiguous",
            ));
        }
    }
    Ok(())
}

fn validate_root(root: &VertexRoot, root_offset: Option<u64>) -> Result<()> {
    if root.routes.is_empty() {
        if root.vertices != 0 {
            return Err(corrupt("empty vertex root has a non-zero vertex count"));
        }
        return Ok(());
    }
    let mut expected_ordinal = 0_u64;
    let mut previous_end = None;
    for (expected_page, route) in root.routes.iter().enumerate() {
        let expected_page = u64::try_from(expected_page)
            .map_err(|_| corrupt("vertex root page ordinal exceeds u64"))?;
        let count = route
            .last_ordinal
            .checked_sub(route.first_ordinal)
            .and_then(|value| value.checked_add(1))
            .ok_or_else(|| corrupt("vertex root ordinal range is invalid"))?;
        if u64::from(route.first_ordinal) != expected_ordinal
            || route.page_id != expected_page
            || route.record_count != count
            || route.span_bytes <= 128
            || route.offset < 128
            || (previous_end.is_none() && route.offset != 128)
            || previous_end.is_some_and(|end| route.offset != end)
        {
            return Err(corrupt("vertex root route is not physically contiguous"));
        }
        let end = route
            .offset
            .checked_add(u64::from(route.span_bytes))
            .ok_or_else(|| corrupt("vertex root route range overflow"))?;
        if root_offset.is_some_and(|root| end > root) {
            return Err(corrupt("vertex data route crosses root offset"));
        }
        previous_end = Some(end);
        expected_ordinal = expected_ordinal
            .checked_add(u64::from(count))
            .ok_or_else(|| corrupt("vertex root count overflow"))?;
    }
    if expected_ordinal != root.vertices
        || root_offset.is_some_and(|root| previous_end != Some(root))
    {
        return Err(corrupt("vertex root totals differ from routes"));
    }
    Ok(())
}

fn encode_identity(tenant: &str, vertex: &str) -> Result<Vec<u8>> {
    if tenant.is_empty()
        || vertex.is_empty()
        || tenant.len() > MAXIMUM_FIELD_BYTES
        || vertex.len() > MAXIMUM_FIELD_BYTES
    {
        return Err(limit("vertex identity field exceeds format bound"));
    }
    let mut output = Vec::new();
    output
        .try_reserve_exact(tenant.len() + vertex.len() + 4)
        .map_err(|_| limit("vertex identity allocation failed"))?;
    output.extend_from_slice(&(tenant.len() as u16).to_le_bytes());
    output.extend_from_slice(tenant.as_bytes());
    output.extend_from_slice(&(vertex.len() as u16).to_le_bytes());
    output.extend_from_slice(vertex.as_bytes());
    Ok(output)
}

fn decode_identity(bytes: &[u8]) -> Result<(&str, &str)> {
    if bytes.len() > MAXIMUM_IDENTITY_BYTES {
        return Err(corrupt("decoded vertex identity exceeds format bound"));
    }
    let tenant_bytes = read_u16(bytes, 0)? as usize;
    let tenant_end = 2_usize
        .checked_add(tenant_bytes)
        .ok_or_else(|| corrupt("vertex tenant range overflow"))?;
    let vertex_bytes = read_u16(bytes, tenant_end)? as usize;
    let vertex_start = tenant_end + 2;
    let end = vertex_start
        .checked_add(vertex_bytes)
        .ok_or_else(|| corrupt("vertex identity range overflow"))?;
    if tenant_bytes == 0
        || vertex_bytes == 0
        || tenant_bytes > MAXIMUM_FIELD_BYTES
        || vertex_bytes > MAXIMUM_FIELD_BYTES
        || end != bytes.len()
    {
        return Err(corrupt("vertex identity field shape is invalid"));
    }
    let tenant = std::str::from_utf8(&bytes[2..tenant_end])
        .map_err(|_| corrupt("vertex tenant is not valid UTF-8"))?;
    let vertex = std::str::from_utf8(&bytes[vertex_start..end])
        .map_err(|_| corrupt("vertex ResourceID is not valid UTF-8"))?;
    Ok((tenant, vertex))
}

fn decode_record(bytes: &[u8], offset: usize, previous: &[u8]) -> Result<(Vec<u8>, usize, u16)> {
    let shared = read_u16(bytes, offset)?;
    let suffix = read_u16(bytes, offset + 2)? as usize;
    let end = offset
        .checked_add(4)
        .and_then(|value| value.checked_add(suffix))
        .ok_or_else(|| corrupt("vertex compressed record range overflow"))?;
    if usize::from(shared) > previous.len()
        || usize::from(shared)
            .checked_add(suffix)
            .is_none_or(|bytes| bytes > MAXIMUM_IDENTITY_BYTES)
    {
        return Err(corrupt("vertex compressed prefix or suffix is invalid"));
    }
    let suffix_bytes = bytes
        .get(offset + 4..end)
        .ok_or_else(|| corrupt("vertex compressed suffix is truncated"))?;
    let mut identity = Vec::new();
    identity
        .try_reserve_exact(usize::from(shared) + suffix)
        .map_err(|_| limit("vertex identity decode allocation failed"))?;
    identity.extend_from_slice(&previous[..usize::from(shared)]);
    identity.extend_from_slice(suffix_bytes);
    Ok((identity, end - offset, shared))
}

fn validate_identity_order(previous: &VertexIdentity, tenant: &str, vertex: &str) -> Result<()> {
    if compare_identity(
        previous.tenant.as_bytes(),
        previous.vertex.as_bytes(),
        tenant.as_bytes(),
        vertex.as_bytes(),
    ) != Ordering::Less
    {
        return Err(corrupt(
            "decoded vertex identities are not strictly ordered",
        ));
    }
    Ok(())
}

fn compare_identity(
    left_tenant: &[u8],
    left_vertex: &[u8],
    right_tenant: &[u8],
    right_vertex: &[u8],
) -> Ordering {
    compare_field(left_tenant, right_tenant).then_with(|| compare_field(left_vertex, right_vertex))
}

fn compare_field(left: &[u8], right: &[u8]) -> Ordering {
    left.len().cmp(&right.len()).then_with(|| left.cmp(right))
}

fn common_prefix(left: &[u8], right: &[u8]) -> usize {
    left.iter()
        .zip(right)
        .position(|(left, right)| left != right)
        .unwrap_or_else(|| left.len().min(right.len()))
}

fn read_u16(bytes: &[u8], offset: usize) -> Result<u16> {
    Ok(u16::from_le_bytes(
        bytes
            .get(offset..offset.saturating_add(2))
            .ok_or_else(|| corrupt("vertex u16 is truncated"))?
            .try_into()
            .map_err(|_| corrupt("vertex u16 width differs"))?,
    ))
}

fn read_u32(bytes: &[u8], offset: usize) -> Result<u32> {
    Ok(u32::from_le_bytes(
        bytes
            .get(offset..offset.saturating_add(4))
            .ok_or_else(|| corrupt("vertex u32 is truncated"))?
            .try_into()
            .map_err(|_| corrupt("vertex u32 width differs"))?,
    ))
}

fn read_u64(bytes: &[u8], offset: usize) -> Result<u64> {
    Ok(u64::from_le_bytes(
        bytes
            .get(offset..offset.saturating_add(8))
            .ok_or_else(|| corrupt("vertex u64 is truncated"))?
            .try_into()
            .map_err(|_| corrupt("vertex u64 width differs"))?,
    ))
}

fn to_u32(value: usize, message: &'static str) -> Result<u32> {
    u32::try_from(value).map_err(|_| limit(message))
}

#[cfg(test)]
mod tests {
    use super::*;

    fn vertices(count: u32) -> Vec<VertexIdentity> {
        (0..count)
            .map(|ordinal| VertexIdentity {
                ordinal,
                tenant: "tenant".into(),
                vertex: format!("vertex-{ordinal:05}"),
            })
            .collect()
    }

    #[test]
    fn restart_compression_round_trips_and_lookup_scans_one_interval() {
        let expected = vertices(37);
        let bytes = encode_data_page(&expected, 32 * 1024).unwrap();
        assert_eq!(decode_data_page(&bytes).unwrap(), expected);
        for ordinal in [0, 15, 16, 31, 36] {
            assert_eq!(
                lookup_data_page(&bytes, ordinal).unwrap(),
                expected[ordinal as usize]
            );
        }
        assert!(ordinal_fence(1) < ordinal_fence(2));
    }

    #[test]
    fn restart_prefix_and_utf8_damage_fail_closed() {
        let expected = vertices(17);
        let mut bytes = encode_data_page(&expected, 32 * 1024).unwrap();
        let restart_area = DATA_HEADER_BYTES + read_u32(&bytes, 24).unwrap() as usize;
        bytes[restart_area + 4] = 1;
        assert_eq!(
            decode_data_page(&bytes).unwrap_err().code,
            "GRAPH_ANALYTICS_V2_CORRUPT"
        );

        let mut bytes = encode_data_page(&expected[..1], 32 * 1024).unwrap();
        bytes[DATA_HEADER_BYTES + 4 + 2] = 0xff;
        assert_eq!(
            decode_data_page(&bytes).unwrap_err().code,
            "GRAPH_ANALYTICS_V2_CORRUPT"
        );
    }

    #[test]
    fn root_routes_are_contiguous_bounded_and_binary_searchable() {
        let root = VertexRoot {
            vertices: 5,
            routes: vec![
                VertexRoute {
                    first_ordinal: 0,
                    last_ordinal: 2,
                    page_id: 0,
                    offset: 128,
                    span_bytes: 500,
                    record_count: 3,
                },
                VertexRoute {
                    first_ordinal: 3,
                    last_ordinal: 4,
                    page_id: 1,
                    offset: 628,
                    span_bytes: 400,
                    record_count: 2,
                },
            ],
        };
        let bytes = encode_root(&root, 64 * 1024).unwrap();
        let decoded = decode_root(&bytes, 64 * 1024, 1_028).unwrap();
        assert_eq!(decoded, root);
        assert_eq!(decoded.route(0), Some(root.routes[0]));
        assert_eq!(decoded.route(4), Some(root.routes[1]));
        assert_eq!(decoded.route(5), None);

        let mut damaged = bytes;
        let second_offset = ROOT_HEADER_BYTES + ROUTE_ENTRY_BYTES + 16;
        damaged[second_offset] ^= 1;
        assert!(decode_root(&damaged, 64 * 1024, 1_028).is_err());
    }

    #[test]
    fn empty_root_is_explicit_and_long_fields_are_bounded() {
        let empty = VertexRoot {
            vertices: 0,
            routes: Vec::new(),
        };
        let bytes = encode_root(&empty, 64 * 1024).unwrap();
        assert_eq!(decode_root(&bytes, 64 * 1024, 128).unwrap(), empty);
        let mut records = vertices(1);
        records[0].vertex = "x".repeat(MAXIMUM_FIELD_BYTES + 1);
        assert_eq!(
            encode_data_page(&records, 32 * 1024).unwrap_err().code,
            "GRAPH_ANALYTICS_LIMIT"
        );
    }
}
