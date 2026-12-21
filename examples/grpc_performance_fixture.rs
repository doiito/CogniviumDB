#![forbid(unsafe_code)]

use std::path::Path;

mod grpc_performance_fixture {
    pub(crate) mod certificates;
    pub(crate) mod data;
    pub(crate) mod filesystem;
    pub(crate) mod layout;
    pub(crate) mod manifest;
}

use grpc_performance_fixture::data::FixtureShape;
use grpc_performance_fixture::layout::Layout;
use grpc_performance_fixture::manifest::FixtureReceipt;

#[cfg(all(feature = "musl-mimalloc", target_env = "musl"))]
#[global_allocator]
static PROCESS_ALLOCATOR: cognivium_process_allocator::MiMalloc =
    cognivium_process_allocator::MiMalloc;

#[derive(Debug, Clone, Copy)]
pub(crate) struct FixtureError {
    class: &'static str,
}

impl FixtureError {
    pub(crate) const fn new(class: &'static str) -> Self {
        Self { class }
    }
}

pub(crate) type FixtureResult<T> = Result<T, FixtureError>;

fn main() {
    if cognivium_process_allocator::emit_build_info_if_requested() {
        return;
    }
    match run() {
        Ok(receipt) => match serde_json::to_string(&receipt) {
            Ok(encoded) => println!("{encoded}"),
            Err(_) => fail(FixtureError::new("output")),
        },
        Err(error) => fail(error),
    }
}

fn fail(error: FixtureError) -> ! {
    eprintln!("GRPC PERFORMANCE FIXTURE FAIL: {}", error.class);
    std::process::exit(1)
}

fn run() -> FixtureResult<FixtureReceipt> {
    let mut arguments = std::env::args_os();
    let _program = arguments.next();
    let root = arguments
        .next()
        .filter(|_| arguments.len() == 1)
        .ok_or_else(|| FixtureError::new("arguments"))?;
    let ordinal = arguments
        .next()
        .and_then(|value| value.into_string().ok())
        .and_then(|value| value.parse::<u32>().ok())
        .filter(|value| *value <= 1_000_000)
        .ok_or_else(|| FixtureError::new("ordinal"))?;
    create(Path::new(&root), ordinal, FixtureShape::production())
}

fn create(root: &Path, ordinal: u32, shape: FixtureShape) -> FixtureResult<FixtureReceipt> {
    let layout = Layout::prepare(root)?;
    grpc_performance_fixture::certificates::write_shared(&layout)?;
    let base = grpc_performance_fixture::data::seed_base(&layout, ordinal, shape)?;
    let mut arm_heads = Vec::new();
    for arm in layout.arms() {
        grpc_performance_fixture::filesystem::copy_tree(&layout.base_database(), &arm.database)?;
        arm_heads.push(grpc_performance_fixture::data::activate_arm(&arm)?);
    }
    grpc_performance_fixture::filesystem::remove_owned_tree(&layout.base_root())?;
    let arm_heads: [u64; 2] = arm_heads
        .try_into()
        .map_err(|_| FixtureError::new("fixture-arm-head"))?;
    grpc_performance_fixture::manifest::publish(&layout, ordinal, shape, base, arm_heads)
}

#[cfg(test)]
mod tests {
    use std::os::unix::fs::PermissionsExt;

    use super::*;

    #[test]
    fn small_fixture_builds_independent_arms_without_secret_output() {
        let root = tempfile::tempdir().unwrap();
        std::fs::set_permissions(root.path(), std::fs::Permissions::from_mode(0o700)).unwrap();
        let receipt = create(root.path(), 17, FixtureShape::test(8)).unwrap();
        assert_eq!(receipt.ordinal, 17);
        assert_eq!(receipt.resources, 8);
        assert_eq!(receipt.fixture_digest.len(), 64);
        assert!(root.path().join("http/database").is_dir());
        assert!(root.path().join("grpc/database").is_dir());
        assert!(root.path().join("http/security-source").is_dir());
        assert!(root.path().join("grpc/security-source").is_dir());
        assert!(!root.path().join(".fixture-build").exists());
        let manifest = std::fs::read(root.path().join("fixture-manifest.json")).unwrap();
        assert!(!manifest.windows(12).any(|window| window == b"bearer_token"));
        assert_eq!(
            std::fs::metadata(root.path().join("fixture-manifest.json"))
                .unwrap()
                .permissions()
                .mode()
                & 0o777,
            0o400
        );
    }
}
