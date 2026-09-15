use std::cmp::Ordering;
use std::ops::Range;

use cognivium_common::Result;

use super::super::bytes::{put_u16, put_u32, put_u64, read_u16, read_u32, read_u64};
use super::super::{corrupt, limit};

const SCORE_MAGIC: &[u8; 8] = b"CGASCRR2";
const MEMBERSHIP_MAGIC: &[u8; 8] = b"CGAMEMR2";
const LOGICAL_VERSION: u16 = 1;
const ROOT_HEADER_BYTES: usize = 48;
const ROUTE_FIXED_BYTES: usize = 60;
const MAXIMUM_KEY_BYTES: usize = 4_096;
pub(crate) const RESULT_PROOF_VERSION: u32 = 1;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum ResultFileKind {
    Scores,
    Memberships,
}

impl ResultFileKind {
    fn magic(self) -> &'static [u8; 8] {
        match self {
            Self::Scores => SCORE_MAGIC,
            Self::Memberships => MEMBERSHIP_MAGIC,
        }
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord)]
pub(crate) enum ResultRowKind {
    VertexScore,
    Similarity,
    Membership,
}

impl ResultRowKind {
    fn encode(self, file: ResultFileKind) -> Result<u8> {
        match (file, self) {
            (ResultFileKind::Scores, Self::VertexScore)
            | (ResultFileKind::Memberships, Self::Membership) => Ok(1),
            (ResultFileKind::Scores, Self::Similarity) => Ok(2),
            _ => Err(corrupt("result route row kind differs from file kind")),
        }
    }

    fn parse(file: ResultFileKind, value: u8) -> Result<Self> {
        match (file, value) {
            (ResultFileKind::Scores, 1) => Ok(Self::VertexScore),
            (ResultFileKind::Scores, 2) => Ok(Self::Similarity),
            (ResultFileKind::Memberships, 1) => Ok(Self::Membership),
            _ => Err(corrupt("result route row kind is unknown")),
        }
    }

    fn starts_at_tenant(self) -> bool {
        !matches!(self, Self::Similarity)
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct ResultRoute {
    pub(crate) kind: ResultRowKind,
    pub(crate) continues_from_previous: bool,
    pub(crate) continues_to_next: bool,
    pub(crate) job: String,
    pub(crate) tenant: String,
    pub(crate) first_row: u32,
    pub(crate) last_row: u32,
    pub(crate) logical_route: u64,
    pub(crate) page_id: u64,
    pub(crate) offset: u64,
    pub(crate) span_bytes: u32,
    pub(crate) record_count: u32,
    pub(crate) tenant_first: u32,
    pub(crate) tenant_last: u32,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct ResultRoot {
    pub(crate) file: ResultFileKind,
    pub(crate) vertices: u64,
    pub(crate) routes: Vec<ResultRoute>,
}

impl ResultRoot {
    pub(crate) fn route_range(&self, job: &str, tenant: &str, kind: ResultRowKind) -> Range<usize> {
        let target = RouteKey { job, tenant, kind };
        let start = self
            .routes
            .partition_point(|route| compare_route(route, target) == Ordering::Less);
        let end = self.routes[start..]
            .partition_point(|route| compare_route(route, target) == Ordering::Equal)
            + start;
        start..end
    }
}

#[derive(Clone, Copy)]
struct RouteKey<'a> {
    job: &'a str,
    tenant: &'a str,
    kind: ResultRowKind,
}

#[derive(Debug, Clone, Copy)]
struct RootStats {
    records: u64,
    jobs: u32,
    tenant_routes: u32,
}

pub(crate) fn encode_root(root: &ResultRoot, maximum_root_bytes: u32) -> Result<Vec<u8>> {
    let stats = validate_root(root, None)?;
    if ROOT_HEADER_BYTES > maximum_root_bytes as usize {
        return Err(limit("result root exceeds resident bound"));
    }
    let total = root
        .routes
        .iter()
        .try_fold(ROOT_HEADER_BYTES, |total, route| {
            total
                .checked_add(route_entry_bytes(route)?)
                .filter(|bytes| *bytes <= maximum_root_bytes as usize)
                .ok_or_else(|| limit("result root exceeds resident bound"))
        })?;
    let mut output = vec![0_u8; ROOT_HEADER_BYTES];
    output
        .try_reserve_exact(total - ROOT_HEADER_BYTES)
        .map_err(|_| limit("result root allocation failed"))?;
    output[..8].copy_from_slice(root.file.magic());
    put_u16(&mut output, 8, LOGICAL_VERSION)?;
    put_u16(&mut output, 10, ROUTE_FIXED_BYTES as u16)?;
    put_u32(&mut output, 12, to_u32(root.routes.len())?)?;
    put_u64(&mut output, 16, stats.records)?;
    put_u64(&mut output, 24, root.vertices)?;
    put_u32(&mut output, 32, stats.jobs)?;
    put_u32(&mut output, 36, stats.tenant_routes)?;
    put_u32(&mut output, 40, RESULT_PROOF_VERSION)?;
    for route in &root.routes {
        let entry_bytes = route_entry_bytes(route)?;
        let start = output.len();
        output.resize(start + ROUTE_FIXED_BYTES, 0);
        put_u32(&mut output, start, to_u32(entry_bytes)?)?;
        output[start + 4] = route.kind.encode(root.file)?;
        output[start + 5] =
            u8::from(route.continues_from_previous) | (u8::from(route.continues_to_next) << 1);
        put_u16(&mut output, start + 6, to_u16(route.job.len())?)?;
        put_u16(&mut output, start + 8, to_u16(route.tenant.len())?)?;
        put_u32(&mut output, start + 12, route.first_row)?;
        put_u32(&mut output, start + 16, route.last_row)?;
        put_u64(&mut output, start + 20, route.logical_route)?;
        put_u64(&mut output, start + 28, route.page_id)?;
        put_u64(&mut output, start + 36, route.offset)?;
        put_u32(&mut output, start + 44, route.span_bytes)?;
        put_u32(&mut output, start + 48, route.record_count)?;
        put_u32(&mut output, start + 52, route.tenant_first)?;
        put_u32(&mut output, start + 56, route.tenant_last)?;
        output.extend_from_slice(route.job.as_bytes());
        output.extend_from_slice(route.tenant.as_bytes());
    }
    debug_assert_eq!(output.len(), total);
    Ok(output)
}

pub(crate) fn decode_root(
    file: ResultFileKind,
    bytes: &[u8],
    maximum_root_bytes: u32,
    root_offset: u64,
) -> Result<ResultRoot> {
    if bytes.len() < ROOT_HEADER_BYTES || bytes.len() > maximum_root_bytes as usize {
        return Err(corrupt("result root length is invalid"));
    }
    if bytes.get(..8) != Some(file.magic())
        || read_u16(bytes, 8)? != LOGICAL_VERSION
        || read_u16(bytes, 10)? != ROUTE_FIXED_BYTES as u16
        || read_u32(bytes, 40)? != RESULT_PROOF_VERSION
        || read_u32(bytes, 44)? != 0
    {
        return Err(corrupt("result root header is incompatible"));
    }
    let route_count = read_u32(bytes, 12)? as usize;
    if route_count > (bytes.len() - ROOT_HEADER_BYTES) / ROUTE_FIXED_BYTES {
        return Err(corrupt("result root route count exceeds encoded bytes"));
    }
    let mut routes = Vec::new();
    routes
        .try_reserve_exact(route_count)
        .map_err(|_| limit("result root route allocation failed"))?;
    let mut cursor = ROOT_HEADER_BYTES;
    for _ in 0..route_count {
        let fixed = bytes
            .get(cursor..cursor.saturating_add(ROUTE_FIXED_BYTES))
            .ok_or_else(|| corrupt("result root route is truncated"))?;
        let entry_bytes = read_u32(fixed, 0)? as usize;
        let job_bytes = read_u16(fixed, 6)? as usize;
        let tenant_bytes = read_u16(fixed, 8)? as usize;
        let expected = ROUTE_FIXED_BYTES
            .checked_add(job_bytes)
            .and_then(|value| value.checked_add(tenant_bytes))
            .ok_or_else(|| corrupt("result route entry length overflow"))?;
        if entry_bytes != expected || fixed[5] & !3 != 0 || read_u16(fixed, 10)? != 0 {
            return Err(corrupt("result route entry shape is invalid"));
        }
        let end = cursor
            .checked_add(entry_bytes)
            .ok_or_else(|| corrupt("result route cursor overflow"))?;
        let variable = bytes
            .get(cursor + ROUTE_FIXED_BYTES..end)
            .ok_or_else(|| corrupt("result route strings are truncated"))?;
        let job = parse_text(&variable[..job_bytes])?.to_owned();
        let tenant = parse_text(&variable[job_bytes..])?.to_owned();
        routes.push(ResultRoute {
            kind: ResultRowKind::parse(file, fixed[4])?,
            continues_from_previous: fixed[5] & 1 != 0,
            continues_to_next: fixed[5] & 2 != 0,
            job,
            tenant,
            first_row: read_u32(fixed, 12)?,
            last_row: read_u32(fixed, 16)?,
            logical_route: read_u64(fixed, 20)?,
            page_id: read_u64(fixed, 28)?,
            offset: read_u64(fixed, 36)?,
            span_bytes: read_u32(fixed, 44)?,
            record_count: read_u32(fixed, 48)?,
            tenant_first: read_u32(fixed, 52)?,
            tenant_last: read_u32(fixed, 56)?,
        });
        cursor = end;
    }
    if cursor != bytes.len() {
        return Err(corrupt("result root has trailing bytes"));
    }
    let root = ResultRoot {
        file,
        vertices: read_u64(bytes, 24)?,
        routes,
    };
    let stats = validate_root(&root, Some(root_offset))?;
    if stats.records != read_u64(bytes, 16)?
        || stats.jobs != read_u32(bytes, 32)?
        || stats.tenant_routes != read_u32(bytes, 36)?
    {
        return Err(corrupt("result root derived totals differ"));
    }
    Ok(root)
}

fn validate_root(root: &ResultRoot, root_offset: Option<u64>) -> Result<RootStats> {
    if root.vertices > u64::from(u32::MAX) {
        return Err(corrupt("result root vertex fence exceeds ordinal space"));
    }
    if root.routes.is_empty() {
        if root_offset.is_some_and(|offset| offset != 128) {
            return Err(corrupt("empty result root offset differs"));
        }
        return Ok(RootStats {
            records: 0,
            jobs: 0,
            tenant_routes: 0,
        });
    }
    if root.vertices == 0 {
        return Err(corrupt("non-empty result root has no vertices"));
    }
    let mut records = 0_u64;
    let mut jobs = 0_u32;
    let mut tenant_routes = 0_u32;
    let mut previous: Option<&ResultRoute> = None;
    for (page, route) in root.routes.iter().enumerate() {
        route.kind.encode(root.file)?;
        validate_route_shape(route, root.vertices, page)?;
        records = records
            .checked_add(u64::from(route.record_count))
            .ok_or_else(|| corrupt("result root record count overflow"))?;
        let key_changed =
            previous.is_none_or(|prior| compare_routes(prior, route) != Ordering::Equal);
        if key_changed {
            tenant_routes = tenant_routes
                .checked_add(1)
                .ok_or_else(|| corrupt("result tenant route count overflow"))?;
            if previous.is_none_or(|prior| compare_text(&prior.job, &route.job) != Ordering::Equal)
            {
                jobs = jobs
                    .checked_add(1)
                    .ok_or_else(|| corrupt("result job count overflow"))?;
            }
            let expected = if route.kind.starts_at_tenant() {
                route.tenant_first
            } else {
                0
            };
            if route.first_row != expected || route.continues_from_previous {
                return Err(corrupt(
                    "result route does not start at its canonical ordinal",
                ));
            }
        }
        if let Some(prior) = previous {
            validate_after(prior, route, key_changed)?;
        } else if route.logical_route != 0 || route.offset != 128 {
            return Err(corrupt("first result route identity or offset differs"));
        }
        previous = Some(route);
    }
    let last = previous.expect("non-empty routes have a last route");
    if last.continues_to_next {
        return Err(corrupt("result continuation chain remains open"));
    }
    if let Some(root_offset) = root_offset {
        let end = last
            .offset
            .checked_add(u64::from(last.span_bytes))
            .ok_or_else(|| corrupt("result route physical range overflow"))?;
        if end != root_offset {
            return Err(corrupt("result routes do not end at root offset"));
        }
    }
    Ok(RootStats {
        records,
        jobs,
        tenant_routes,
    })
}

fn validate_route_shape(route: &ResultRoute, vertices: u64, page: usize) -> Result<()> {
    let expected_records = route
        .last_row
        .checked_sub(route.first_row)
        .and_then(|difference| difference.checked_add(1));
    let end = route
        .offset
        .checked_add(u64::from(route.span_bytes))
        .ok_or_else(|| corrupt("result route physical range overflow"))?;
    if route.job.is_empty()
        || route.tenant.is_empty()
        || route.job.len() > MAXIMUM_KEY_BYTES
        || route.tenant.len() > MAXIMUM_KEY_BYTES
        || route.page_id != page as u64
        || route.offset < 128
        || route.span_bytes <= 128
        || route.record_count == 0
        || expected_records != Some(route.record_count)
        || route.tenant_first > route.tenant_last
        || u64::from(route.tenant_last) >= vertices
        || end <= route.offset
    {
        return Err(corrupt("result root route shape is invalid"));
    }
    if route.kind.starts_at_tenant()
        && (route.first_row < route.tenant_first || route.last_row > route.tenant_last)
    {
        return Err(corrupt("result row range leaves tenant ordinal span"));
    }
    Ok(())
}

fn validate_after(prior: &ResultRoute, route: &ResultRoute, key_changed: bool) -> Result<()> {
    let prior_end = prior
        .offset
        .checked_add(u64::from(prior.span_bytes))
        .ok_or_else(|| corrupt("result route physical range overflow"))?;
    if route.offset != prior_end {
        return Err(corrupt("result routes are not physically contiguous"));
    }
    let ordering = compare_routes(prior, route);
    if ordering == Ordering::Greater {
        return Err(corrupt("result route keys are not canonical"));
    }
    if key_changed {
        let next_logical = prior
            .logical_route
            .checked_add(1)
            .ok_or_else(|| corrupt("result logical route ordinal overflow"))?;
        if ordering != Ordering::Less
            || prior.continues_to_next
            || route.logical_route != next_logical
        {
            return Err(corrupt("result logical route transition is invalid"));
        }
    } else if prior.logical_route != route.logical_route
        || prior.continues_to_next != route.continues_from_previous
        || !prior.continues_to_next
        || prior.tenant_first != route.tenant_first
        || prior.tenant_last != route.tenant_last
        || prior.last_row.checked_add(1) != Some(route.first_row)
    {
        return Err(corrupt("result continuation chain is invalid"));
    }
    Ok(())
}

fn route_entry_bytes(route: &ResultRoute) -> Result<usize> {
    ROUTE_FIXED_BYTES
        .checked_add(route.job.len())
        .and_then(|value| value.checked_add(route.tenant.len()))
        .ok_or_else(|| limit("result route entry length overflow"))
}

fn compare_routes(left: &ResultRoute, right: &ResultRoute) -> Ordering {
    compare_route(
        left,
        RouteKey {
            job: &right.job,
            tenant: &right.tenant,
            kind: right.kind,
        },
    )
}

fn compare_route(route: &ResultRoute, target: RouteKey<'_>) -> Ordering {
    compare_text(&route.job, target.job)
        .then_with(|| compare_text(&route.tenant, target.tenant))
        .then_with(|| route.kind.cmp(&target.kind))
}

fn compare_text(left: &str, right: &str) -> Ordering {
    left.len()
        .cmp(&right.len())
        .then_with(|| left.as_bytes().cmp(right.as_bytes()))
}

fn parse_text(bytes: &[u8]) -> Result<&str> {
    std::str::from_utf8(bytes).map_err(|_| corrupt("result root key is not valid UTF-8"))
}

fn to_u16(value: usize) -> Result<u16> {
    u16::try_from(value).map_err(|_| limit("result root value exceeds u16"))
}

fn to_u32(value: usize) -> Result<u32> {
    u32::try_from(value).map_err(|_| limit("result root value exceeds u32"))
}

#[cfg(test)]
mod tests {
    use super::*;

    fn route(
        kind: ResultRowKind,
        job: &str,
        first_row: u32,
        last_row: u32,
        logical_route: u64,
        page_id: u64,
        continued: (bool, bool),
    ) -> ResultRoute {
        ResultRoute {
            kind,
            continues_from_previous: continued.0,
            continues_to_next: continued.1,
            job: job.into(),
            tenant: "tenant-a".into(),
            first_row,
            last_row,
            logical_route,
            page_id,
            offset: 128 + page_id * 512,
            span_bytes: 512,
            record_count: last_row - first_row + 1,
            tenant_first: 10,
            tenant_last: 29,
        }
    }

    #[test]
    fn score_root_round_trip_and_binary_route_lookup() {
        let root = ResultRoot {
            file: ResultFileKind::Scores,
            vertices: 30,
            routes: vec![
                route(ResultRowKind::Similarity, "rank", 0, 4, 0, 0, (false, true)),
                route(ResultRowKind::Similarity, "rank", 5, 8, 0, 1, (true, false)),
                route(
                    ResultRowKind::VertexScore,
                    "score-long",
                    10,
                    29,
                    1,
                    2,
                    (false, false),
                ),
            ],
        };
        let bytes = encode_root(&root, 64 * 1024).unwrap();
        let decoded = decode_root(ResultFileKind::Scores, &bytes, 64 * 1024, 1_664).unwrap();
        assert_eq!(decoded, root);
        assert_eq!(
            decoded.route_range("rank", "tenant-a", ResultRowKind::Similarity),
            0..2
        );
        assert_eq!(
            decoded.route_range("missing", "tenant-a", ResultRowKind::Similarity),
            2..2
        );
    }

    #[test]
    fn empty_membership_root_is_explicit() {
        let root = ResultRoot {
            file: ResultFileKind::Memberships,
            vertices: 0,
            routes: Vec::new(),
        };
        let bytes = encode_root(&root, 48).unwrap();
        assert_eq!(
            decode_root(ResultFileKind::Memberships, &bytes, 48, 128).unwrap(),
            root
        );
        assert!(decode_root(ResultFileKind::Scores, &bytes, 48, 128).is_err());
    }

    #[test]
    fn root_rejects_broken_continuation_and_tenant_span() {
        let mut root = ResultRoot {
            file: ResultFileKind::Memberships,
            vertices: 30,
            routes: vec![route(
                ResultRowKind::Membership,
                "wcc",
                10,
                19,
                0,
                0,
                (false, true),
            )],
        };
        assert!(encode_root(&root, 64 * 1024).is_err());
        root.routes[0].continues_to_next = false;
        root.routes[0].tenant_last = 9;
        assert!(encode_root(&root, 64 * 1024).is_err());
    }

    #[test]
    fn decoder_rejects_header_totals_and_trailing_bytes() {
        let root = ResultRoot {
            file: ResultFileKind::Memberships,
            vertices: 30,
            routes: vec![route(
                ResultRowKind::Membership,
                "wcc",
                10,
                29,
                0,
                0,
                (false, false),
            )],
        };
        let mut bytes = encode_root(&root, 64 * 1024).unwrap();
        bytes[16] ^= 1;
        assert!(decode_root(ResultFileKind::Memberships, &bytes, 64 * 1024, 640).is_err());
        let mut bytes = encode_root(&root, 64 * 1024).unwrap();
        bytes.push(0);
        assert!(decode_root(ResultFileKind::Memberships, &bytes, 64 * 1024, 640).is_err());
    }
}
