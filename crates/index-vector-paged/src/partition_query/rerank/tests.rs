use super::*;

fn candidate(index: usize) -> LocatedCandidate {
    let sequence = (index * 4051) % 4096;
    LocatedCandidate {
        id: ResourceId::parse(format!("{sequence:04}-{}", "k".repeat(507))).unwrap(),
        locator: PointLocator {
            partition_ordinal: 1,
            fp32_page_offset: 4096 + ((sequence % 32) * 4096) as u64,
            fp32_page_bytes: 4096,
            record_ordinal: ((sequence / 32) % 16) as u32,
            page_header_crc32: 11,
        },
    }
}

#[test]
fn owned_rerank_borrowed_order_matches_cloning_keys_with_ties() {
    let mut old = (0..4096).map(candidate).collect::<Vec<_>>();
    let mut copies = 0_u64;
    let mut bytes = 0_u64;
    old.sort_unstable_by_key(|c| {
        copies += 1;
        bytes += c.id.as_str().len() as u64;
        (
            c.locator.fp32_page_offset,
            c.locator.record_ordinal,
            c.id.clone(),
        )
    });
    let mut current = (0..4096).map(candidate).collect::<Vec<_>>();
    order_candidates(&mut current);
    assert!(copies > current.len() as u64);
    assert_eq!(bytes, copies * 512);
    for (a, b) in current.iter().zip(&old) {
        assert_eq!(a.order_key(), b.order_key());
    }
    assert_eq!(unique_page_bytes(&current).unwrap(), 32 * 4096);
    eprintln!("candidates=4096 id_bytes=512 old_key_copies={copies} copied_bytes={bytes} pages=32");
}

#[test]
fn owned_rerank_page_group_checks_conflicting_locators_before_consumption() {
    let first = candidate(0).locator;
    let mut rest = [candidate(32), candidate(1)];
    let limit = 1 << 20;
    assert_eq!(page_group(first, &rest, limit).unwrap(), 2);
    rest[0].locator.page_header_crc32 ^= 1;
    assert!(page_group(first, &rest, limit).is_err());
    rest[0].locator.page_header_crc32 ^= 1;
    rest[0].locator.fp32_page_bytes -= 1;
    assert!(page_group(first, &rest, limit).is_err());
    assert!(page_group(first, &[], first.fp32_page_offset + 4095).is_err());
}

#[test]
fn owned_rerank_reuses_capacity_but_never_previous_page_contents() {
    let mut page = Vec::new();
    prepare_page(&mut page, 8192).unwrap();
    let ptr = page.as_ptr();
    let capacity = page.capacity();
    for n in [8192, 511, 4096, 8192, 512] {
        page.fill(0xa5);
        prepare_page(&mut page, n).unwrap();
        assert_eq!(page.as_ptr(), ptr);
        assert_eq!(page.capacity(), capacity);
        assert_eq!(page.len(), n);
        assert!(page.iter().all(|&b| b == 0));
    }
    page.fill(0xa5);
    prepare_page(&mut page, 16384).unwrap();
    assert_eq!(page.len(), 16384);
    assert!(page.iter().all(|&b| b == 0));
}
