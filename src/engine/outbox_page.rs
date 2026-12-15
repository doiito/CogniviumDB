//! A sequence cursor must never hide the second event of one atomic commit.
use super::*;

pub(super) fn page(
    events: &delivery_log::DeliveryLog<OutboxEvent>,
    tenant: &str,
    after_seq: u64,
    limit: usize,
) -> Result<Vec<OutboxEvent>> {
    let maximum = limit.min(10_000);
    if maximum == 0 {
        return Ok(Vec::new());
    }
    collect_page(
        events.candidate_suffix(after_seq).iter(),
        events.is_ordered(),
        tenant,
        after_seq,
        maximum,
    )
}

fn collect_page<'a>(
    mut events: impl Iterator<Item = &'a OutboxEvent>,
    ordered: bool,
    tenant: &str,
    after_seq: u64,
    maximum: usize,
) -> Result<Vec<OutboxEvent>> {
    let mut result = Vec::new();
    let mut group_seq = None;
    let mut group_size = 0_u8;
    while let Some(event) =
        events.find(|event| event.tenant_id == tenant && event.commit_seq > after_seq)
    {
        if event.commit_seq == 0 || group_seq.is_some_and(|seq| event.commit_seq < seq) {
            return Err(corrupt_message(
                "outbox commit sequence is invalid or unordered",
            ));
        }
        if group_seq.is_some_and(|seq| event.commit_seq != seq) {
            if result.len() >= maximum {
                break;
            }
            group_size = 0;
        }
        append_event(&mut result, &mut group_size, event)?;
        group_seq = Some(event.commit_seq);
        if ordered && result.len() == maximum {
            // The first newer commit ends this group even if it belongs to
            // another tenant. Keep checking the entire equal-sequence run.
            for peer in events
                .take_while(|peer| peer.commit_seq == event.commit_seq)
                .filter(|peer| peer.tenant_id == tenant)
            {
                append_event(&mut result, &mut group_size, peer)?;
            }
            break;
        }
    }
    Ok(result)
}

fn append_event(
    result: &mut Vec<OutboxEvent>,
    group_size: &mut u8,
    event: &OutboxEvent,
) -> Result<()> {
    if *group_size >= 2 {
        return Err(corrupt_message("outbox commit group exceeds two events"));
    }
    *group_size += 1;
    result.push(event.clone());
    Ok(())
}

#[cfg(test)]
mod tests;
