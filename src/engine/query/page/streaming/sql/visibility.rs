//! System time is pinned by Read. Valid time is an explicit grid supplied
//! to the SQL function, independent of the scalar valid_time of other tables.
use super::*;
use crate::engine::query::temporal::{Builder, MAX_CHANGED, MIN_ROWS, Summary};
use sql::{IntervalSink, VisibilityDomain as Domain};

pub(super) struct Intervals(pub(super) Arc<Read>);

impl fmt::Debug for Intervals {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str("Intervals")
    }
}

fn conflict(reason: &str) -> sql::DataFusionError {
    external(Error::Conflict(reason.into()))
}

fn aligned(found: usize, expected: usize) -> sql::Result<()> {
    if found != expected {
        return Err(external(Error::Corruption {
            offset: 0,
            reason: "SQL visibility batch lost authority alignment".into(),
        }));
    }
    Ok(())
}

type Interval = (Option<i64>, Option<i64>);

// Scope, transaction visibility, status and tombstones must be identical on
// a base build, a withdrawal at the old snapshot and a new contribution.
fn batch(
    read: &Read,
    domain: Domain,
    source: &dyn AuthorityReadSnapshot,
    snapshot: u64,
    ids: &[String],
    mut accept: impl FnMut(Interval) -> sql::Result<()>,
) -> sql::Result<()> {
    query_deadline(read.started, read.timeout).map_err(external)?;
    let tenant = read.tenant.as_str();
    let deadline = Deadline::after(read.timeout.saturating_sub(read.started.elapsed()));
    read.counters
        .authority_batches
        .fetch_add(1, Ordering::Relaxed);
    match domain {
        Domain::Claims => {
            let claims = source
                .claims_by_ids(tenant, ids, deadline)
                .map_err(external)?;
            aligned(claims.len(), ids.len())?;
            for (id, row) in ids.iter().zip(claims) {
                let Some(claim) = row else { continue };
                if claim.tenant_id != tenant || claim.id != *id {
                    return Err(conflict("visibility Claim identity mismatch"));
                }
                if claim.visible_at(snapshot, claim.valid_from) {
                    accept((Some(claim.valid_from), claim.valid_to))?;
                }
            }
        }
        Domain::Resources => {
            let rows = source
                .resources_by_ids(tenant, ids, deadline)
                .map_err(external)?;
            aligned(rows.len(), ids.len())?;
            for (id, row) in ids.iter().zip(rows) {
                let Some(resource) = row else { continue };
                if resource.tenant_id != tenant || resource.id != *id {
                    return Err(conflict("visibility Resource identity mismatch"));
                }
                if resource.system_from <= snapshot
                    && resource.system_to.is_none_or(|end| snapshot < end)
                    && !resource.deleted
                {
                    let at = |key: &str| {
                        resource
                            .attributes
                            .get(key)
                            .and_then(serde_json::Value::as_i64)
                    };
                    accept((at("valid_from"), at("valid_to")))?;
                }
            }
        }
    }
    Ok(())
}

// Commit order is the existing append-only version directory contract.
// No business field is taken from this directory. Capture only identifiers,
// release the state lock, then consult *both* authority snapshots.
fn tail<T>(
    rows: &[T],
    snapshot: u64,
    scope: &str,
    prior: Option<(u64, usize)>,
    describe: impl Fn(&T) -> (u64, &str, &str),
) -> Option<(usize, Vec<String>)> {
    let end = rows.partition_point(|row| describe(row).0 <= snapshot);
    let Some((prior_seq, versions)) = prior else {
        return Some((end, Vec::new()));
    };
    if end.checked_sub(versions)? > MAX_CHANGED
        || rows.partition_point(|row| describe(row).0 <= prior_seq) != versions
    {
        return None;
    }
    let mut ids = Vec::new();
    for row in &rows[versions..end] {
        let (seq, tenant, id) = describe(row);
        if seq <= prior_seq || seq > snapshot || id.len() > MAX_LOGICAL_ID_BYTES {
            return None;
        }
        if tenant == scope {
            ids.push(id.to_owned());
        }
    }
    ids.sort_unstable();
    ids.dedup();
    Some((end, ids))
}

fn changes(
    read: &Read,
    domain: Domain,
    prior: Option<&Summary>,
) -> Option<(usize, Vec<String>, u64)> {
    let state = read.db.state.read().ok()?;
    if state.commit_seq < read.snapshot {
        return None;
    }
    let position = prior.map(|s| (s.snapshot, s.versions));
    let (versions, ids) = match domain {
        Domain::Claims => tail(
            &state.knowledge.claim_versions,
            read.snapshot,
            read.tenant.as_str(),
            position,
            |v| (v.system_from, &v.tenant_id, &v.id),
        )?,
        Domain::Resources => tail(
            &state.resource.resource_versions,
            read.snapshot,
            read.tenant.as_str(),
            position,
            |v| (v.system_from, &v.tenant_id, &v.id),
        )?,
    };
    Some((versions, ids, state.commit_seq))
}

fn record(builder: &mut Option<Builder>, (from, until): Interval, sign: i64) {
    if let Some(b) = builder
        && b.interval(from, until, sign).is_none()
    {
        *builder = None;
    }
}

fn reuse(read: &Arc<Read>, domain: Domain, sink: &mut IntervalSink) -> sql::Result<bool> {
    let cache = &read.db.visibility_cache;
    let Some(previous) = cache.latest(read.tenant.as_str(), domain, read.snapshot) else {
        return Ok(false);
    };
    if previous.snapshot == read.snapshot {
        sink.add_counts(previous.counts())?;
        read.counters.temporal_hits.fetch_add(1, Ordering::Relaxed);
        return Ok(true);
    }

    let Ok(_scratch) = read
        .db
        .query_result_memory
        .retain_bytes(MAX_CHANGED * (MAX_LOGICAL_ID_BYTES + 96))
    else {
        return Ok(false);
    };
    let Some((versions, ids, head)) = changes(read, domain, Some(&previous)) else {
        return Ok(false);
    };
    if ids.len() * 2
        > read
            .maximum
            .saturating_sub(read.scanned.load(Ordering::Relaxed))
    {
        return Ok(false);
    }
    let next = if ids.is_empty() {
        cache.advance(&previous, read.snapshot, versions)
    } else {
        let Some(builder) = cache.extend(&previous, ids.len()) else {
            return Ok(false);
        };
        let mut builder = Some(builder);
        let Ok(old) =
            AuthorityRepository::capture_authority(&read.db.storage, head, previous.snapshot)
        else {
            return Ok(false);
        };
        let scope = ScanScope { read: read.clone() };
        for (source, seq, sign) in [
            (old.as_ref(), previous.snapshot, -1),
            (read.authority.as_ref(), read.snapshot, 1),
        ] {
            sink.check_cancelled()?;
            scope.charge(ids.len()).map_err(external)?;
            batch(read, domain, source, seq, &ids, |interval| {
                record(&mut builder, interval, sign);
                Ok(())
            })?;
        }
        builder.and_then(|b| b.finish(read.tenant.as_str(), domain, read.snapshot, versions))
    };
    let Some(next) = next else {
        cache.evict();
        return Ok(false);
    };
    sink.add_counts(next.counts())?;
    query_deadline(read.started, read.timeout).map_err(external)?;
    cache.publish(next);
    read.counters
        .temporal_updates
        .fetch_add(1, Ordering::Relaxed);
    Ok(true)
}

impl sql::VisibilitySource for Intervals {
    fn visit_cardinality(&self, domain: Domain, sink: &mut IntervalSink) -> sql::Result<()> {
        self.visit(domain, sink)?;
        let count =
            usize::try_from(sink.first_count()?).map_err(|_| conflict("SQL count overflow"))?;
        self.0
            .counters
            .count_only_rows
            .fetch_add(count, Ordering::Relaxed);
        self.0
            .counters
            .native_counts
            .fetch_add(1, Ordering::Relaxed);
        Ok(())
    }
    fn visit(&self, domain: Domain, sink: &mut IntervalSink) -> sql::Result<()> {
        let read = &self.0;
        if read.guard.is_some() {
            return Err(external(Error::Forbidden));
        }
        query_deadline(read.started, read.timeout).map_err(external)?;
        sink.check_cancelled()?;
        if reuse(read, domain, sink)? {
            return Ok(());
        }
        let cache = &read.db.visibility_cache;
        let tenant = read.tenant.as_str();
        let _permit = cache.coordinate(tenant, domain, read.snapshot, || {
            sink.check_cancelled()?;
            query_deadline(read.started, read.timeout).map_err(external)
        })?;
        // Also close the gap between the first miss and taking a build slot.
        // Never retry a partial incremental scan against the same SQL budget.
        if let Some(ready) = cache.latest(tenant, domain, read.snapshot)
            && ready.snapshot == read.snapshot
        {
            sink.add_counts(ready.counts())?;
            read.counters.temporal_hits.fetch_add(1, Ordering::Relaxed);
            return Ok(());
        }
        let relation = Relation {
            read: read.clone(),
            entity: match domain {
                Domain::Claims => EntityKind::Claim,
                Domain::Resources => EntityKind::Resource,
            },
            fields: vec!["id".into()],
            attributes: BTreeMap::new(),
        };
        let mut reader = relation.reader(&[], &[], None).map_err(external)?;
        let session = &reader.session;
        let progress = &mut reader.progress;
        let mut builder = cache.builder();
        loop {
            sink.check_cancelled()?;
            query_deadline(read.started, read.timeout).map_err(external)?;
            let page = collect_identity_batch(&read.db, session, progress, 0)
                .map_err(|failure| external(failure.error))?;
            if page.ids.is_empty() {
                if !page.exhausted {
                    return Err(conflict("stalled visibility cursor"));
                }
                break;
            }
            admit_candidate_work(session, progress, &page.ids)
                .map_err(|failure| external(failure.error))?;
            batch(
                read,
                domain,
                read.authority.as_ref(),
                read.snapshot,
                &page.ids,
                |interval| {
                    record(&mut builder, interval, 1);
                    sink.add(interval.0, interval.1)
                },
            )?;
            if page.exhausted {
                break;
            }
        }
        if progress.scanned >= MIN_ROWS
            && let Some((versions, _, _)) = changes(read, domain, None)
            && let Some(summary) = builder
                .and_then(|b| b.finish(read.tenant.as_str(), domain, read.snapshot, versions))
        {
            sink.check_cancelled()?;
            query_deadline(read.started, read.timeout).map_err(external)?;
            cache.publish(summary);
        }
        query_deadline(read.started, read.timeout).map_err(external)
    }
}

#[test]
fn visibility_tail_rejects_outdated_or_excessive_changes() {
    let history = (0..=MAX_CHANGED + 1).map(|v| v as u64).collect::<Vec<_>>();
    let keys = |end, old| tail(&history, end, "a", Some((0, old)), |v| (*v, "a", "id"));
    assert_eq!(
        keys(MAX_CHANGED as u64, 1),
        Some((MAX_CHANGED + 1, vec!["id".to_string()]))
    );
    assert!(keys(MAX_CHANGED as u64 + 1, 1).is_none());
    assert!(keys(1, 2).is_none());
}
