use std::io;
use std::time::Duration;

use cognivium_common::Deadline;

use super::*;
use crate::format::{
    DirectoryBranchEncoder, DirectoryLeafEncoder, EncodedBranchCursor, EncodedDirectoryBranch,
    EncodedDirectoryLeaf, EncodedLeafCursor, write_direct_directory_cursor,
    write_hierarchical_directory_cursor,
};

#[derive(Debug)]
struct MemorySource(Vec<u8>);

impl ArtifactByteSource for MemorySource {
    fn len(&self) -> u64 {
        self.0.len() as u64
    }

    fn read_exact_at(&self, offset: u64, output: &mut [u8]) -> io::Result<()> {
        let start = usize::try_from(offset)
            .map_err(|_| io::Error::new(io::ErrorKind::InvalidInput, "offset"))?;
        let end = start
            .checked_add(output.len())
            .ok_or_else(|| io::Error::new(io::ErrorKind::InvalidInput, "range"))?;
        output.copy_from_slice(
            self.0
                .get(start..end)
                .ok_or_else(|| io::Error::new(io::ErrorKind::UnexpectedEof, "range"))?,
        );
        Ok(())
    }
}

fn config() -> PagedVectorConfig {
    PagedVectorConfig {
        dimension: 4,
        directory_leaf_bytes: 16 * 1024,
        max_tenants: 10_000,
        max_documents: 10_000,
        ..PagedVectorConfig::default()
    }
}

fn locations() -> Vec<(String, TenantLocation)> {
    let mut locations = (0..700_u64)
        .map(|index| {
            (
                format!("tenant-{index:04}"),
                TenantLocation {
                    data_start: 96 + index * 32,
                    data_end: 128 + index * 32,
                    page_count: 1,
                    record_count: 1,
                    route: None,
                },
            )
        })
        .collect::<Vec<_>>();
    locations.sort_by(|left, right| {
        tenant_digest(&left.0)
            .cmp(&tenant_digest(&right.0))
            .then_with(|| left.0.cmp(&right.0))
    });
    locations
}

fn hierarchical_bytes() -> (PagedVectorConfig, Vec<(String, TenantLocation)>, Vec<u8>) {
    let config = config();
    let locations = locations();
    let mut bytes = Vec::new();
    write_directory_with_root_limit(
        &locations,
        &config,
        locations.len() as u64,
        0,
        BRANCH_HEADER_BYTES + ROOT_ENTRY_BYTES * 2,
        false,
        &mut bytes,
    )
    .unwrap();
    (config, locations, bytes)
}

fn budget(io_bytes: u64) -> ResourceBudget {
    ResourceBudget::new(
        usize::MAX,
        io_bytes,
        Deadline::after(Duration::from_secs(10)),
    )
}

#[test]
fn routed_directory_round_trips_complete_tenant_route_locators() {
    let config = config();
    let mut locations = locations();
    for (index, (_, location)) in locations.iter_mut().enumerate() {
        let route_start = 128 + index as u64 * 4_096;
        location.route = Some(RouteLocation {
            route_start,
            route_end: route_start + 4_096,
            root_offset: route_start + 3_000,
            root_bytes: 512,
            height: 2,
            leaf_count: 3,
            entry_count: location.page_count,
        });
    }
    let mut bytes = Vec::new();
    write_routed_directory(&locations, &config, locations.len() as u64, &mut bytes).unwrap();
    assert_eq!(
        u16::from_le_bytes(bytes[10..12].try_into().unwrap()),
        ROUTED_DIRECT_MINOR
    );
    let index = DirectoryIndex::open(Arc::new(MemorySource(bytes)), &config).unwrap();
    let selected = 417;
    let tenant = TenantId::parse(locations[selected].0.clone()).unwrap();
    let actual = index
        .find_tenant_budgeted(
            &tenant,
            &mut budget(u64::MAX),
            &PagedVectorMetrics::default(),
        )
        .unwrap();
    assert_eq!(actual, Some(locations[selected].1));

    let mut invalid = locations;
    invalid[0].1.route.as_mut().unwrap().entry_count += 1;
    assert!(
        write_routed_directory(&invalid, &config, invalid.len() as u64, &mut Vec::new(),).is_err()
    );
}

#[derive(Debug)]
struct LeafCursor(std::vec::IntoIter<EncodedDirectoryLeaf>);

impl EncodedLeafCursor for LeafCursor {
    fn next_leaf(&mut self) -> Result<Option<EncodedDirectoryLeaf>> {
        Ok(self.0.next())
    }
}

#[derive(Debug)]
struct BranchCursor(std::vec::IntoIter<EncodedDirectoryBranch>);

impl EncodedBranchCursor for BranchCursor {
    fn next_branch(&mut self) -> Result<Option<EncodedDirectoryBranch>> {
        Ok(self.0.next())
    }
}

#[test]
fn streamed_direct_directory_is_byte_identical_across_multiple_leaves() {
    let config = config();
    let locations = locations();
    let mut encoder = DirectoryLeafEncoder::new(config.directory_leaf_bytes).unwrap();
    let mut leaves = Vec::new();
    for (tenant, location) in &locations {
        if let Some(leaf) = encoder.push(tenant, *location).unwrap() {
            leaves.push(leaf);
        }
    }
    if let Some(leaf) = encoder.finish().unwrap() {
        leaves.push(leaf);
    }
    assert!(leaves.len() > 1);
    let leaf_bytes = leaves.iter().map(|leaf| leaf.bytes.len() as u64).sum();
    let leaf_count = leaves.len() as u64;
    let mut root_source = LeafCursor(leaves.clone().into_iter());
    let mut leaf_source = LeafCursor(leaves.into_iter());
    let mut streamed = Vec::new();
    let summary = write_direct_directory_cursor(
        &mut root_source,
        &mut leaf_source,
        leaf_count,
        leaf_bytes,
        locations.len() as u64,
        locations.len() as u64,
        &config,
        false,
        &mut streamed,
    )
    .unwrap();
    let mut buffered = Vec::new();
    write_directory(&locations, &config, locations.len() as u64, &mut buffered).unwrap();
    assert_eq!(streamed, buffered);
    assert_eq!(summary.file_bytes, streamed.len() as u64);
}

#[test]
fn streamed_hierarchical_directory_is_byte_identical_across_multiple_leaves() {
    let config = config();
    let locations = locations();
    let mut leaf_encoder = DirectoryLeafEncoder::new(config.directory_leaf_bytes).unwrap();
    let mut leaves = Vec::new();
    for (tenant, location) in &locations {
        if let Some(leaf) = leaf_encoder.push(tenant, *location).unwrap() {
            leaves.push(leaf);
        }
    }
    if let Some(leaf) = leaf_encoder.finish().unwrap() {
        leaves.push(leaf);
    }
    let leaf_count = leaves.len();
    let leaf_bytes = leaves.iter().map(|leaf| leaf.bytes.len() as u64).sum();
    let entries_per_branch = (config.directory_leaf_bytes - BRANCH_HEADER_BYTES) / ROOT_ENTRY_BYTES;
    let branch_count = leaf_count.div_ceil(entries_per_branch);
    let branch_bytes = leaf_count * ROOT_ENTRY_BYTES + branch_count * BRANCH_HEADER_BYTES;
    let leaf_start = HEADER_BYTES + branch_count * ROOT_ENTRY_BYTES + branch_bytes;
    let mut branch_encoder =
        DirectoryBranchEncoder::new(config.directory_leaf_bytes, leaf_start as u64).unwrap();
    let mut branches = Vec::new();
    for leaf in &leaves {
        if let Some(branch) = branch_encoder.push(leaf).unwrap() {
            branches.push(branch);
        }
    }
    assert_eq!(branch_encoder.leaf_end(), leaf_start as u64 + leaf_bytes);
    if let Some(branch) = branch_encoder.finish().unwrap() {
        branches.push(branch);
    }
    assert_eq!(branches.len(), branch_count);

    let mut root_source = BranchCursor(branches.clone().into_iter());
    let mut branch_source = BranchCursor(branches.into_iter());
    let mut leaf_source = LeafCursor(leaves.into_iter());
    let mut streamed = Vec::new();
    write_hierarchical_directory_cursor(
        &mut root_source,
        &mut branch_source,
        &mut leaf_source,
        branch_count as u64,
        branch_bytes as u64,
        leaf_count as u64,
        leaf_bytes,
        locations.len() as u64,
        locations.len() as u64,
        &config,
        false,
        &mut streamed,
    )
    .unwrap();
    let mut buffered = Vec::new();
    write_directory_with_root_limit(
        &locations,
        &config,
        locations.len() as u64,
        0,
        config.directory_leaf_bytes,
        false,
        &mut buffered,
    )
    .unwrap();
    assert_eq!(streamed, buffered);
}

fn first_branch_range(bytes: &[u8]) -> (usize, usize, usize) {
    let root_count = u32::from_le_bytes(bytes[16..20].try_into().unwrap()) as usize;
    let route = HEADER_BYTES;
    let start = u64::from_le_bytes(bytes[route + 64..route + 72].try_into().unwrap()) as usize;
    let length = u32::from_le_bytes(bytes[route + 72..route + 76].try_into().unwrap()) as usize;
    (root_count, start, start + length)
}

fn rebind_first_branch(bytes: &mut [u8], rebind_inner: bool) {
    let (root_count, branch_start, branch_end) = first_branch_range(bytes);
    if rebind_inner {
        let payload_crc = checksum::hash(&bytes[branch_start + BRANCH_HEADER_BYTES..branch_end]);
        overwrite_u32(bytes, branch_start + 88, payload_crc).unwrap();
        let header_crc = checksum::hash(&bytes[branch_start..branch_start + 92]);
        overwrite_u32(bytes, branch_start + 92, header_crc).unwrap();
    }
    let branch_crc = checksum::hash(&bytes[branch_start..branch_end]);
    overwrite_u32(bytes, HEADER_BYTES + 80, branch_crc).unwrap();
    let root_end = HEADER_BYTES + root_count * ROOT_ENTRY_BYTES;
    let root_crc = checksum::hash(&bytes[HEADER_BYTES..root_end]);
    overwrite_u32(bytes, 76, root_crc).unwrap();
    let header_crc = checksum::hash(&bytes[..80]);
    overwrite_u32(bytes, 80, header_crc).unwrap();
}

#[test]
fn hierarchical_directory_matches_direct_lookup_and_bounds_resident_root() {
    let (config, locations, hierarchical) = hierarchical_bytes();
    assert_eq!(
        u16::from_le_bytes(hierarchical[10..12].try_into().unwrap()),
        1
    );
    let root_count = u32::from_le_bytes(hierarchical[16..20].try_into().unwrap());
    let leaf_count = u32::from_le_bytes(hierarchical[20..24].try_into().unwrap());
    assert!(root_count > 1);
    assert!(root_count < leaf_count);
    assert!(hierarchical.len() as u64 <= maximum_directory_bytes(&locations, &config).unwrap());

    let direct_root_bytes = leaf_count as usize * ROOT_ENTRY_BYTES;
    let mut threshold_direct = Vec::new();
    write_directory_with_root_limit(
        &locations,
        &config,
        locations.len() as u64,
        direct_root_bytes,
        config.directory_leaf_bytes,
        false,
        &mut threshold_direct,
    )
    .unwrap();
    assert_eq!(
        u16::from_le_bytes(threshold_direct[10..12].try_into().unwrap()),
        DIRECT_MINOR
    );
    let mut threshold_hierarchical = Vec::new();
    write_directory_with_root_limit(
        &locations,
        &config,
        locations.len() as u64,
        direct_root_bytes - 1,
        config.directory_leaf_bytes,
        false,
        &mut threshold_hierarchical,
    )
    .unwrap();
    assert_eq!(
        u16::from_le_bytes(threshold_hierarchical[10..12].try_into().unwrap()),
        HIERARCHICAL_MINOR
    );

    let mut direct = Vec::new();
    write_directory_with_root_limit(
        &locations,
        &config,
        locations.len() as u64,
        usize::MAX,
        config.directory_leaf_bytes,
        false,
        &mut direct,
    )
    .unwrap();
    let mut canonical_direct = Vec::new();
    write_directory(
        &locations,
        &config,
        locations.len() as u64,
        &mut canonical_direct,
    )
    .unwrap();
    assert_eq!(direct, canonical_direct);
    assert_eq!(u16::from_le_bytes(direct[10..12].try_into().unwrap()), 0);

    let hierarchical = DirectoryIndex::open(Arc::new(MemorySource(hierarchical)), &config).unwrap();
    let direct = DirectoryIndex::open(Arc::new(MemorySource(direct)), &config).unwrap();
    assert!(hierarchical.root_memory_bytes() < direct.root_memory_bytes());
    for index in [0, locations.len() / 2, locations.len() - 1] {
        let tenant = TenantId::parse(locations[index].0.clone()).unwrap();
        let expected = locations[index].1;
        let metrics = PagedVectorMetrics::default();
        assert_eq!(
            hierarchical
                .find_tenant_budgeted(&tenant, &mut budget(u64::MAX), &metrics)
                .unwrap(),
            Some(expected)
        );
        assert_eq!(
            direct
                .find_tenant_budgeted(
                    &tenant,
                    &mut budget(u64::MAX),
                    &PagedVectorMetrics::default(),
                )
                .unwrap(),
            Some(expected)
        );
        assert_eq!(metrics.snapshot().directory_read_calls, 2);
    }
    assert!(
        hierarchical
            .find_tenant_budgeted(
                &TenantId::parse("tenant-missing").unwrap(),
                &mut budget(u64::MAX),
                &PagedVectorMetrics::default(),
            )
            .unwrap()
            .is_none()
    );
}

#[test]
fn hierarchical_scrub_visit_is_globally_ordered_and_bounded_by_io_budget() {
    let (config, locations, bytes) = hierarchical_bytes();
    let root_count = u32::from_le_bytes(bytes[16..20].try_into().unwrap()) as u64;
    let leaf_count = u32::from_le_bytes(bytes[20..24].try_into().unwrap()) as u64;
    let root_bytes = root_count * ROOT_ENTRY_BYTES as u64;
    let expected_checked_bytes = bytes.len() as u64 - HEADER_BYTES as u64 - root_bytes;
    let index = DirectoryIndex::open(Arc::new(MemorySource(bytes)), &config).unwrap();
    let metrics = PagedVectorMetrics::default();
    let mut visited = Vec::new();
    let summary = index
        .visit_tenants(
            &mut budget(expected_checked_bytes),
            &metrics,
            |digest, tenant, location, _budget| {
                visited.push((digest, tenant.to_owned(), location));
                Ok(())
            },
        )
        .unwrap();
    assert_eq!(summary.tenant_count, locations.len() as u64);
    assert_eq!(summary.record_count, locations.len() as u64);
    assert_eq!(summary.leaf_count, leaf_count);
    assert_eq!(summary.checked_bytes, expected_checked_bytes);
    assert_eq!(
        metrics.snapshot().directory_read_calls,
        root_count + leaf_count
    );
    assert_eq!(
        visited
            .iter()
            .map(|(_, tenant, location)| (tenant.clone(), *location))
            .collect::<Vec<_>>(),
        locations
    );

    let metrics = PagedVectorMetrics::default();
    let error = index
        .visit_tenants(
            &mut budget(1),
            &metrics,
            |_digest, _tenant, _location, _budget| Ok(()),
        )
        .unwrap_err();
    assert_eq!(error.code, "BUDGET_EXCEEDED");
    assert_eq!(metrics.snapshot().directory_read_calls, 0);
}

#[test]
fn hierarchical_directory_crc_and_each_budget_phase_fail_closed() {
    let (config, locations, bytes) = hierarchical_bytes();
    let root_count = u32::from_le_bytes(bytes[16..20].try_into().unwrap()) as usize;
    let branch_start = HEADER_BYTES + root_count * ROOT_ENTRY_BYTES;
    let first_branch_bytes = u32::from_le_bytes(
        bytes[HEADER_BYTES + 72..HEADER_BYTES + 76]
            .try_into()
            .unwrap(),
    ) as u64;
    let index = DirectoryIndex::open(Arc::new(MemorySource(bytes.clone())), &config).unwrap();
    let tenant = TenantId::parse(locations[0].0.clone()).unwrap();

    let metrics = PagedVectorMetrics::default();
    let error = index
        .find_tenant_budgeted(&tenant, &mut budget(first_branch_bytes - 1), &metrics)
        .unwrap_err();
    assert_eq!(error.code, "BUDGET_EXCEEDED");
    assert_eq!(metrics.snapshot().directory_read_calls, 0);

    let metrics = PagedVectorMetrics::default();
    let error = index
        .find_tenant_budgeted(&tenant, &mut budget(first_branch_bytes), &metrics)
        .unwrap_err();
    assert_eq!(error.code, "BUDGET_EXCEEDED");
    assert_eq!(metrics.snapshot().directory_read_calls, 1);

    let mut damaged = bytes;
    damaged[branch_start + BRANCH_HEADER_BYTES] ^= 0x40;
    let error = DirectoryIndex::open(Arc::new(MemorySource(damaged)), &config).unwrap_err();
    assert_eq!(error.code, "PAGED_VECTOR_CORRUPT");
    assert!(error.message.contains("branch checksum"));
}

#[test]
fn hierarchical_nested_checksums_coverage_and_leaf_damage_are_independent() {
    let (config, locations, bytes) = hierarchical_bytes();
    let (_, branch_start, branch_end) = first_branch_range(&bytes);

    let mut bad_header_count = bytes.clone();
    let leaf_count = u32::from_le_bytes(bad_header_count[20..24].try_into().unwrap());
    bad_header_count[20..24].copy_from_slice(&(leaf_count + 1).to_le_bytes());
    let header_crc = checksum::hash(&bad_header_count[..80]);
    overwrite_u32(&mut bad_header_count, 80, header_crc).unwrap();
    let error =
        DirectoryIndex::open(Arc::new(MemorySource(bad_header_count)), &config).unwrap_err();
    assert!(error.message.contains("header"));

    let mut bad_payload_crc = bytes.clone();
    bad_payload_crc[branch_end - 1] ^= 0x01;
    rebind_first_branch(&mut bad_payload_crc, false);
    let error = DirectoryIndex::open(Arc::new(MemorySource(bad_payload_crc)), &config).unwrap_err();
    assert!(error.message.contains("branch payload checksum"));

    let mut bad_header_crc = bytes.clone();
    bad_header_crc[branch_start + 20] ^= 0x01;
    rebind_first_branch(&mut bad_header_crc, false);
    let error = DirectoryIndex::open(Arc::new(MemorySource(bad_header_crc)), &config).unwrap_err();
    assert!(error.message.contains("branch header checksum"));

    let mut bad_coverage = bytes.clone();
    let route_offset = branch_start + BRANCH_HEADER_BYTES + 64;
    let original = u64::from_le_bytes(
        bad_coverage[route_offset..route_offset + 8]
            .try_into()
            .unwrap(),
    );
    bad_coverage[route_offset..route_offset + 8].copy_from_slice(&(original + 1).to_le_bytes());
    rebind_first_branch(&mut bad_coverage, true);
    let error = DirectoryIndex::open(Arc::new(MemorySource(bad_coverage)), &config).unwrap_err();
    assert!(
        error.message.contains("coverage") || error.message.contains("root entry"),
        "{}",
        error.message
    );

    let index = DirectoryIndex::open(Arc::new(MemorySource(bytes.clone())), &config).unwrap();
    let first_leaf = {
        let payload = branch_start + BRANCH_HEADER_BYTES;
        u64::from_le_bytes(bytes[payload + 64..payload + 72].try_into().unwrap()) as usize
    };
    let mut bad_leaf = bytes;
    bad_leaf[first_leaf + LEAF_HEADER_BYTES] ^= 0x80;
    let index = DirectoryIndex {
        source: Arc::new(MemorySource(bad_leaf)),
        ..index
    };
    let tenant = TenantId::parse(locations[0].0.clone()).unwrap();
    let metrics = PagedVectorMetrics::default();
    let error = index
        .find_tenant_budgeted(&tenant, &mut budget(u64::MAX), &metrics)
        .unwrap_err();
    assert!(error.message.contains("leaf checksum"));
    assert_eq!(metrics.snapshot().checksum_failures, 1);
}

#[test]
fn route_collision_bound_is_explicit_at_both_edges() {
    let route = |first: u8, last: u8| RootEntry {
        first_digest: [first; 32],
        last_digest: [last; 32],
        leaf_offset: 1,
        leaf_bytes: 1,
        entry_count: 1,
        leaf_crc32: 0,
    };
    let entries = vec![route(7, 7); MAX_COLLISION_LEAVES];
    assert_eq!(
        matching_range(&entries, &[7; 32]).unwrap(),
        0..MAX_COLLISION_LEAVES
    );
    assert!(matching_range(&entries, &[6; 32]).unwrap().is_empty());
    assert!(matching_range(&entries, &[8; 32]).unwrap().is_empty());
    let over_limit = vec![route(7, 7); MAX_COLLISION_LEAVES + 1];
    assert_eq!(
        matching_range(&over_limit, &[7; 32]).unwrap_err().code,
        "PAGED_VECTOR_CORRUPT"
    );
}
