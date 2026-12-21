use super::*;
use crate::native::{Planner, bind};
use crate::{Limits, query_with_visibility};
use std::sync::atomic::AtomicUsize;

#[derive(Debug, Default)]
struct Sample {
    opens: AtomicUsize,
    wait: bool,
    stopped: AtomicBool,
}

impl VisibilitySource for Sample {
    fn visit(&self, domain: VisibilityDomain, sink: &mut IntervalSink) -> Result<()> {
        assert_eq!(domain, VisibilityDomain::Claims);
        self.opens.fetch_add(1, Ordering::Relaxed);
        if self.wait {
            for _ in 0..200 {
                if let Err(err) = sink.check_cancelled() {
                    self.stopped.store(true, Ordering::Release);
                    return Err(err);
                }
                std::thread::sleep(std::time::Duration::from_millis(5));
            }
        }
        sink.add(None, Some(0))?;
        sink.add(Some(-1), Some(4))?;
        sink.add(Some(5), None)?;
        sink.add(Some(5), Some(5))
    }
}

const SELECT: &str = "SELECT * FROM cdb_visible_counts('claims', -4, 10, 3) ORDER BY valid_time_ms";

#[tokio::test]
async fn maps_validity_to_a_single_lazy_physical_leaf() {
    let sample = Arc::new(Sample::default());
    let planner = Planner {
        source: Some(sample.clone()),
        retrieval: None,
        budget: Arc::new(crate::scan::InputBudget::new(1024)),
    };
    let ctx = crate::session(Limits::default(), Some(planner)).unwrap();
    let state = ctx.state();
    let plan = state.create_logical_plan(SELECT).await.unwrap();
    let plan = bind(plan).unwrap();
    assert!(plan.display_indent().to_string().contains("VisibleCounts "));
    let physical = state.create_physical_plan(&plan).await.unwrap();
    let text = datafusion::physical_plan::displayable(physical.as_ref())
        .indent(false)
        .to_string();
    assert!(text.contains("VisibleCountsExec "), "{text}");
    assert_eq!(sample.opens.load(Ordering::Relaxed), 0);
    let out = query_with_visibility(SELECT, vec![], Limits::default(), Some(sample.clone()))
        .await
        .unwrap();
    let array = |i| {
        out.batches[0]
            .column(i)
            .as_any()
            .downcast_ref::<Int64Array>()
            .unwrap()
            .values()
            .as_ref()
    };
    assert_eq!(array(0), &[-4, -1, 2, 5, 8]);
    assert_eq!(array(1), &[1, 2, 1, 1, 1]);
    assert_eq!(sample.opens.load(Ordering::Relaxed), 1);
}

#[tokio::test]
async fn rejects_unregistered_or_invalid_calls_before_scanning() {
    let sample = Arc::new(Sample::default());
    assert!(
        crate::query(SELECT, vec![], Limits::default())
            .await
            .is_err()
    );
    for args in [
        "'claims',1,1,1",
        "'claims',1,10,-1",
        "'claims',0,10001,1",
        "'other',1,3,1",
        "'claims',0,2,0",
        "'claims',0,2,NULL",
        "'claims',1.25,2,1",
        "'claims',1,2",
    ] {
        let sql = format!("SELECT * FROM cdb_visible_counts({args})");
        assert!(
            query_with_visibility(&sql, vec![], Limits::default(), Some(sample.clone()))
                .await
                .is_err(),
            "{args}"
        );
    }
    assert_eq!(sample.opens.load(Ordering::Relaxed), 0);
    for limits in [
        Limits {
            output_rows: 4,
            ..Default::default()
        },
        Limits {
            input_bytes: 1,
            ..Default::default()
        },
    ] {
        assert!(
            query_with_visibility(SELECT, vec![], limits, Some(sample.clone()))
                .await
                .is_err()
        );
    }
}

#[test]
fn visibility_endpoints_are_exact_across_signed_millisecond_extremes() {
    let grid = Grid::new(VisibilityDomain::Resources, i64::MIN, i64::MAX, i64::MAX).unwrap();
    assert_eq!(grid.points, 3);
    for (ms, i) in [
        (i64::MIN, 0),
        (-1, 1),
        (0, 2),
        (i64::MAX - 1, 2),
        (i64::MAX, 3),
    ] {
        assert_eq!(grid.lower_bound(ms), i);
    }
    assert!(Grid::new(VisibilityDomain::Resources, i64::MIN, i64::MAX, 1).is_err());
}

#[tokio::test]
async fn abandoning_a_stream_signals_the_blocking_worker() {
    let sample = Arc::new(Sample {
        wait: true,
        ..Default::default()
    });
    let task = tokio::spawn(query_with_visibility(
        SELECT,
        vec![],
        Limits::default(),
        Some(sample.clone()),
    ));
    let delay = std::time::Duration::from_millis(5);
    for _ in 0..100 {
        if sample.opens.load(Ordering::Relaxed) != 0 {
            break;
        }
        tokio::time::sleep(delay).await;
    }
    assert_eq!(sample.opens.load(Ordering::Relaxed), 1);
    task.abort();
    assert!(task.await.unwrap_err().is_cancelled());
    for _ in 0..100 {
        if sample.stopped.load(Ordering::Acquire) {
            return;
        }
        tokio::time::sleep(delay).await;
    }
    panic!("blocking worker did not observe cancellation");
}

#[test]
fn visibility_summary_combines_with_intervals_and_honors_cancel_and_errors() {
    use super::{Grid, IntervalSink, VisibilityDomain};
    use std::sync::atomic::AtomicBool;
    let grid = Grid::new(VisibilityDomain::Claims, -1, 2, 1).unwrap();
    let stop = Arc::new(AtomicBool::new(false));
    let mut sink = IntervalSink::new(grid, stop.clone());
    sink.add(Some(-1), Some(1)).unwrap();
    sink.add_counts(|at| Some(if at == 0 { 8 } else { 1 }))
        .unwrap();
    let batch = sink.finish().unwrap();
    let counts = batch
        .column(1)
        .as_any()
        .downcast_ref::<arrow_array::Int64Array>()
        .unwrap();
    assert_eq!(counts.values().as_ref(), &[2, 9, 1]);
    let mut sink = IntervalSink::new(grid, stop.clone());
    assert!(sink.add_counts(|_| Some(-1)).is_err());
    stop.store(true, Ordering::Release);
    assert!(sink.add_counts(|_| panic!("cancelled")).is_err());
}
