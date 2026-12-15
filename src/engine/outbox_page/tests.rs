use super::*;
use delivery_log::DeliveryLog;

fn append(log: &mut DeliveryLog<OutboxEvent>, tenant: &str, seq: u64) {
    log.push(OutboxEvent {
        id: log.len().to_string(),
        tenant_id: tenant.into(),
        event_type: "resource.changed".into(),
        aggregate_id: "id".into(),
        commit_seq: seq,
        created_at: 0,
        hook: None,
    });
}

// D1 inspected the first matching event of the next group before stopping.
// Count every event visited, including foreign tenants and the lookahead.
fn reference<'a>(
    events: impl Iterator<Item = &'a OutboxEvent>,
    after: u64,
    maximum: usize,
) -> Result<Vec<&'a str>> {
    let mut ids = Vec::new();
    let mut previous = None;
    let mut group_size = 0;
    for e in events.filter(|e| e.tenant_id == "mine" && e.commit_seq > after) {
        if previous.is_some_and(|seq| e.commit_seq < seq) {
            return Err(corrupt_message(
                "outbox commit sequence is invalid or unordered",
            ));
        }
        if previous != Some(e.commit_seq) {
            if ids.len() >= maximum {
                break;
            }
            group_size = 0;
        }
        group_size += 1;
        if group_size > 2 {
            return Err(corrupt_message("outbox commit group exceeds two events"));
        }
        previous = Some(e.commit_seq);
        ids.push(e.id.as_str());
    }
    Ok(ids)
}

fn assert_same(expected: Result<Vec<&str>>, got: Result<Vec<OutboxEvent>>) {
    match (expected, got) {
        (Ok(ids), Ok(events)) => {
            assert_eq!(
                ids,
                events.iter().map(|e| e.id.as_str()).collect::<Vec<_>>()
            );
            assert!(events.iter().all(|e| e.tenant_id == "mine"));
        }
        (
            Err(Error::Corruption {
                offset: 0,
                reason: a,
            }),
            Err(Error::Corruption {
                offset: 0,
                reason: b,
            }),
        ) => assert_eq!(a, b),
        pair => panic!("outbox disagreement: {pair:?}"),
    }
}

#[test]
fn sparse_page_cost_stops_at_the_next_commit_only_when_full() {
    for stride in [0_u64, 1, 1024, 65_536] {
        let mut log = DeliveryLog::default();
        for i in 0_u64..65_536 {
            let mine = stride != 0 && i.is_multiple_of(stride);
            append(&mut log, if mine { "mine" } else { "other" }, i + 1);
        }
        for limit in [1, 2] {
            let mut before = 0;
            let mut after = 0;
            let candidates = log.candidate_suffix(0);
            let expected = reference(candidates.iter().inspect(|_| before += 1), 0, limit);
            let current = collect_page(
                candidates.iter().inspect(|_| after += 1),
                log.is_ordered(),
                "mine",
                0,
                limit,
            );
            assert_same(expected, current);
            let step = if stride == 0 { 65_536 } else { stride as usize };
            assert_eq!(before, (limit * step + 1).min(65_536));
            let cutoff = if stride == 0 {
                65_536
            } else {
                ((limit - 1) * step + 2).min(65_536)
            };
            assert_eq!(after, cutoff);
            println!("stride={stride} limit={limit} previous={before} current={after}");
        }
    }
}

#[test]
fn interleaved_boundary_rejects_third_peer_and_handles_maximum_sequence() {
    let mut log = DeliveryLog::default();
    for tenant in ["mine", "other", "mine", "other"] {
        append(&mut log, tenant, u64::MAX);
    }
    for limit in [1, 2, usize::MAX] {
        assert_same(Ok(vec!["0", "2"]), page(&log, "mine", u64::MAX - 1, limit));
    }
    append(&mut log, "mine", u64::MAX);
    for limit in [1, 2, usize::MAX] {
        assert_same(
            reference(log.iter(), 0, limit),
            page(&log, "mine", 0, limit),
        );
    }
    assert!(page(&log, "mine", 0, 0).unwrap().is_empty());
    assert!(page(&log, "mine", u64::MAX, 1).unwrap().is_empty());
}

#[test]
fn replay_disorder_past_foreign_commits_cannot_hide_peers_or_corruption() {
    let mut log = DeliveryLog::default();
    append(&mut log, "mine", 9);
    append(&mut log, "other", 10);
    append(&mut log, "mine", 9);
    assert!(!log.is_ordered());
    assert_same(Ok(vec!["0", "2"]), page(&log, "mine", 0, 1));
    append(&mut log, "mine", 7);
    assert!(matches!(
        page(&log, "mine", 0, 1),
        Err(Error::Corruption { .. })
    ));
    assert_same(Ok(vec!["0", "2"]), page(&log, "mine", 7, 1));
}

#[test]
fn five_event_mixed_tenant_logs_match_original_results_and_errors() {
    // All tenant assignments and all permutations with repetition over three sequences.
    for mut code in 0..6_u64.pow(5) {
        let mut log = DeliveryLog::default();
        for _ in 0..5 {
            let tenant = if code.is_multiple_of(2) {
                "mine"
            } else {
                "other"
            };
            append(&mut log, tenant, 1 + (code % 6) / 2);
            code /= 6;
        }
        for cursor in 0..=3 {
            for limit in 1..=3 {
                assert_same(
                    reference(log.iter(), cursor, limit),
                    page(&log, "mine", cursor, limit),
                );
            }
        }
    }
}
