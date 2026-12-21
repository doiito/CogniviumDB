#![forbid(unsafe_code)]

use std::collections::BTreeMap;
use std::path::Path;

mod grpc_performance_live {
    pub(crate) mod metrics;
    pub(crate) mod model;
    pub(crate) mod process;
    pub(crate) mod query;
    pub(crate) mod scenario;
}

use grpc_performance_live::model::{ConsumerOutput, WorkloadSpec};
use grpc_performance_live::query::PerformanceClients;
use grpc_performance_live::scenario::Scenario;

#[cfg(all(feature = "musl-mimalloc", target_env = "musl"))]
#[global_allocator]
static PROCESS_ALLOCATOR: cognivium_process_allocator::MiMalloc =
    cognivium_process_allocator::MiMalloc;

#[derive(Debug, Clone, Copy)]
pub(crate) struct LiveError {
    class: &'static str,
    phase: Option<&'static str>,
}

impl LiveError {
    pub(crate) const fn new(class: &'static str) -> Self {
        Self { class, phase: None }
    }

    pub(crate) const fn in_phase(mut self, phase: &'static str) -> Self {
        self.phase = Some(phase);
        self
    }
}

pub(crate) type LiveResult<T> = Result<T, LiveError>;

#[tokio::main]
async fn main() {
    if cognivium_process_allocator::emit_build_info_if_requested() {
        return;
    }
    match run().await {
        Ok(output) => match serde_json::to_string(&output) {
            Ok(encoded) => println!("{encoded}"),
            Err(_) => fail(LiveError::new("output")),
        },
        Err(error) => fail(error),
    }
}

fn fail(error: LiveError) -> ! {
    match error.phase {
        Some(phase) => eprintln!(
            "GRPC PERFORMANCE LIVE FAIL: phase={phase} class={}",
            error.class
        ),
        None => eprintln!("GRPC PERFORMANCE LIVE FAIL: class={}", error.class),
    }
    std::process::exit(1)
}

async fn run() -> LiveResult<ConsumerOutput> {
    let mut arguments = std::env::args_os();
    let _program = arguments.next();
    let path = arguments
        .next()
        .filter(|_| arguments.next().is_none())
        .ok_or_else(|| LiveError::new("arguments"))?;
    let scenario = Scenario::read(Path::new(&path))?;
    let clients = PerformanceClients::connect(&scenario)
        .await
        .map_err(|error| error.in_phase("connect"))?;
    clients
        .warm_up()
        .await
        .map_err(|error| error.in_phase("warmup"))?;
    let mut workloads = BTreeMap::new();
    for specification in WorkloadSpec::all() {
        workloads.insert(
            specification.name,
            clients
                .run_workload(specification)
                .await
                .map_err(|error| error.in_phase(specification.name))?,
        );
    }
    clients
        .close()
        .await
        .map_err(|error| error.in_phase("close"))?;
    Ok(ConsumerOutput {
        schema: "cognivium.grpc-performance-consumer.v1",
        arm: scenario.arm,
        fixture_digest: scenario.fixture_digest,
        workloads,
    })
}
