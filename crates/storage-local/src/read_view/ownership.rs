//! Physical ownership proof shared by publication, restart and backup validation.
use super::*;
use cognivium_common::range_watermark::KeyRange;

pub(super) fn verify(
    bases: &[Arc<SegmentReader>],
    runs: &[Arc<ImmutableRun>],
    coverage: &manifest::CoverageMap,
    previous: Option<&FileReadView>,
) -> Result<()> {
    for reader in bases {
        if reader.row_count() == 0 || reader.max_commit() <= coverage.minimum() {
            continue;
        }
        let reused =
            previous.is_some_and(|old| old.bases.iter().any(|base| Arc::ptr_eq(base, reader)));
        if reused
            && agrees(
                reader,
                coverage,
                &previous.expect("reused proof").coverage,
                true,
            )?
        {
            continue;
        }
        verify_reader(reader, coverage, true)?;
    }
    for run in runs {
        if run.row_count() == 0 || run.min_commit() > coverage.maximum() {
            continue;
        }
        let reused =
            previous.is_some_and(|old| old.runs.iter().any(|old_run| Arc::ptr_eq(old_run, run)));
        if reused
            && agrees(
                run.reader(),
                coverage,
                &previous.expect("reused proof").coverage,
                false,
            )?
        {
            continue;
        }
        verify_reader(run.reader(), coverage, false)?;
    }
    Ok(())
}

fn agrees(
    reader: &SegmentReader,
    new: &manifest::CoverageMap,
    old: &manifest::CoverageMap,
    base: bool,
) -> Result<bool> {
    let Some((min, max)) = reader.resource_range() else {
        return Ok(true);
    };
    let min = ResourceId::parse(min)?;
    let max = ResourceId::parse(max)?;
    // Reader maxima are inclusive; never omit a watermark change at max.
    let endpoint = if base {
        new.watermark(&max) >= old.watermark(&max)
    } else {
        new.watermark(&max) == old.watermark(&max)
    };
    if !endpoint || min == max {
        return Ok(endpoint);
    }
    let span = KeyRange::new(Some(min), Some(max))?;
    Ok(if base {
        new.dominates_on(old, &span)
    } else {
        new.agrees_on(old, &span)
    })
}

fn verify_reader(
    reader: &SegmentReader,
    coverage: &manifest::CoverageMap,
    base: bool,
) -> Result<()> {
    let mut cursor = reader.lazy_cursor();
    while let Some(row) = cursor.next_row()? {
        let header = row.header();
        if (header.commit_seq <= coverage.watermark(&header.resource_id)) != base {
            return Err(corrupt("physical row violates Base/Run range ownership"));
        }
    }
    Ok(())
}
