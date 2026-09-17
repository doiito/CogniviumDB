use std::{
    collections::BTreeMap,
    io::{Cursor, Read, Write},
};

use cognivium_common::{Result, StableError};

use crate::{
    AlgorithmKey, IntegrityTreeRegistry, MINIMUM_LEAF_BYTES, TreeBuildPlan, TreeBuildWorkspace,
    TreeConfiguration, TreeExternalBuildPlan, TreeLimits, build_tree, build_tree_external,
};

#[derive(Default)]
struct MemoryWorkspace {
    levels: BTreeMap<u32, Vec<u8>>,
    write_calls: u64,
    transform_calls: u64,
    read_calls: u64,
    remove_calls: u64,
    append_to_leaf_level: bool,
    adversarial_io: bool,
    fail_remove: bool,
}

impl TreeBuildWorkspace for MemoryWorkspace {
    fn write_level(
        &mut self,
        level: u32,
        _expected_bytes: u64,
        emit: &mut dyn FnMut(&mut dyn std::io::Write) -> Result<()>,
    ) -> Result<()> {
        if self.levels.contains_key(&level) {
            return Err(test_error("duplicate scratch level"));
        }
        let mut bytes = Vec::new();
        if self.adversarial_io {
            emit(&mut AdversarialWriter::new(&mut bytes, 17))?;
        } else {
            emit(&mut bytes)?;
        }
        if self.append_to_leaf_level && level == 0 {
            bytes.push(0x5a);
        }
        self.levels.insert(level, bytes);
        self.write_calls += 1;
        Ok(())
    }

    fn transform_level(
        &mut self,
        source_level: u32,
        _source_bytes: u64,
        target_level: u32,
        _target_bytes: u64,
        transform: &mut dyn FnMut(&mut dyn std::io::Read, &mut dyn std::io::Write) -> Result<()>,
    ) -> Result<()> {
        let source = self
            .levels
            .get(&source_level)
            .ok_or_else(|| test_error("missing source scratch level"))?
            .clone();
        if self.levels.contains_key(&target_level) {
            return Err(test_error("duplicate target scratch level"));
        }
        let mut target = Vec::new();
        if self.adversarial_io {
            transform(
                &mut AdversarialReader::new(Cursor::new(source), 19),
                &mut AdversarialWriter::new(&mut target, 23),
            )?;
        } else {
            transform(&mut Cursor::new(source), &mut target)?;
        }
        self.levels.insert(target_level, target);
        self.transform_calls += 1;
        Ok(())
    }

    fn read_level(
        &mut self,
        level: u32,
        _expected_bytes: u64,
        consume: &mut dyn FnMut(&mut dyn std::io::Read) -> Result<()>,
    ) -> Result<()> {
        let bytes = self
            .levels
            .get(&level)
            .ok_or_else(|| test_error("missing scratch level"))?
            .clone();
        self.read_calls += 1;
        if self.adversarial_io {
            consume(&mut AdversarialReader::new(Cursor::new(bytes), 29))
        } else {
            consume(&mut Cursor::new(bytes))
        }
    }

    fn remove_level(&mut self, level: u32) -> Result<()> {
        if self.fail_remove {
            return Err(test_error("injected scratch removal failure"));
        }
        self.levels
            .remove(&level)
            .ok_or_else(|| test_error("missing scratch level during remove"))?;
        self.remove_calls += 1;
        Ok(())
    }
}

#[test]
fn external_builder_is_byte_identical_to_resident_for_all_tree_shapes() {
    let registry = IntegrityTreeRegistry::with_builtins();
    let leaf = MINIMUM_LEAF_BYTES as usize;
    for length in [0, 1, leaf - 1, leaf, leaf + 1, leaf * 5 + 17] {
        let payload = deterministic_bytes(length);
        let configuration = configuration();
        let resident_plan = TreeBuildPlan::new(
            length as u64,
            configuration.clone(),
            &registry,
            TreeLimits::default(),
        )
        .unwrap();
        let external_plan = TreeExternalBuildPlan::new(
            length as u64,
            configuration,
            &registry,
            TreeLimits::default(),
        )
        .unwrap();
        let mut resident_sidecar = Vec::new();
        let resident = build_tree(
            &mut Cursor::new(&payload),
            &mut resident_sidecar,
            &resident_plan,
            &registry,
        )
        .unwrap();
        let mut external_sidecar = Vec::new();
        let mut workspace = MemoryWorkspace::default();
        let external = build_tree_external(
            &mut Cursor::new(&payload),
            &mut external_sidecar,
            &mut workspace,
            &external_plan,
            &registry,
        )
        .unwrap();

        assert_eq!(external_sidecar, resident_sidecar);
        assert_eq!(external.envelope, resident.envelope);
        assert_eq!(
            external.scratch_peak_bytes,
            external_plan.scratch_peak_bytes()
        );
        assert_eq!(
            external.scratch_file_count,
            external_plan.scratch_file_count()
        );
        assert_eq!(workspace.write_calls, 1);
        assert_eq!(
            workspace.transform_calls,
            external_plan.level_counts().len() as u64 - 1
        );
        assert_eq!(
            workspace.remove_calls,
            external_plan.level_counts().len() as u64
        );
        assert!(workspace.levels.is_empty());
    }
}

#[test]
fn external_plan_is_fixed_memory_and_one_byte_short_fails() {
    let registry = IntegrityTreeRegistry::with_builtins();
    let payload_bytes = 2 * 1024 * 1024 * 1024_u64;
    let configuration = configuration();
    let external = TreeExternalBuildPlan::new(
        payload_bytes,
        configuration.clone(),
        &registry,
        TreeLimits::default(),
    )
    .unwrap();
    let resident = TreeBuildPlan::new(
        payload_bytes,
        configuration.clone(),
        &registry,
        TreeLimits::default(),
    )
    .unwrap();
    assert!(external.resident_bytes() < resident.resident_bytes());
    assert_eq!(
        external.scratch_peak_bytes(),
        external.level_scratch_bytes().iter().sum::<u64>()
    );
    let exact = TreeLimits {
        maximum_resident_bytes: external.resident_bytes(),
        ..TreeLimits::default()
    };
    TreeExternalBuildPlan::new(payload_bytes, configuration.clone(), &registry, exact).unwrap();
    let short = TreeLimits {
        maximum_resident_bytes: external.resident_bytes() - 1,
        ..TreeLimits::default()
    };
    let error =
        TreeExternalBuildPlan::new(payload_bytes, configuration, &registry, short).unwrap_err();
    assert_eq!(error.code, "INTEGRITY_TREE_LIMIT");
}

#[test]
fn external_builder_rejects_payload_and_scratch_trailing_bytes() {
    let registry = IntegrityTreeRegistry::with_builtins();
    let configuration = configuration();
    let plan = TreeExternalBuildPlan::new(
        MINIMUM_LEAF_BYTES as u64 + 1,
        configuration,
        &registry,
        TreeLimits::default(),
    )
    .unwrap();
    let payload = deterministic_bytes(MINIMUM_LEAF_BYTES as usize + 2);
    let error = build_tree_external(
        &mut Cursor::new(&payload),
        &mut Vec::new(),
        &mut MemoryWorkspace::default(),
        &plan,
        &registry,
    )
    .unwrap_err();
    assert_eq!(error.code, "INTEGRITY_TREE_CORRUPT");

    let payload = deterministic_bytes(MINIMUM_LEAF_BYTES as usize + 1);
    let mut workspace = MemoryWorkspace {
        append_to_leaf_level: true,
        ..MemoryWorkspace::default()
    };
    let error = build_tree_external(
        &mut Cursor::new(payload),
        &mut Vec::new(),
        &mut workspace,
        &plan,
        &registry,
    )
    .unwrap_err();
    assert_eq!(error.code, "INTEGRITY_TREE_CORRUPT");
}

#[test]
fn external_builder_retries_interrupted_and_short_io_at_every_stream_layer() {
    let registry = IntegrityTreeRegistry::with_builtins();
    let payload = deterministic_bytes(MINIMUM_LEAF_BYTES as usize * 3 + 11);
    let plan = TreeExternalBuildPlan::new(
        payload.len() as u64,
        configuration(),
        &registry,
        TreeLimits::default(),
    )
    .unwrap();
    let mut expected = Vec::new();
    build_tree_external(
        &mut Cursor::new(&payload),
        &mut expected,
        &mut MemoryWorkspace::default(),
        &plan,
        &registry,
    )
    .unwrap();

    let mut actual = Vec::new();
    let mut workspace = MemoryWorkspace {
        adversarial_io: true,
        ..MemoryWorkspace::default()
    };
    let mut source = AdversarialReader::new(Cursor::new(payload), 31);
    let receipt = build_tree_external(
        &mut source,
        &mut AdversarialWriter::new(&mut actual, 37),
        &mut workspace,
        &plan,
        &registry,
    )
    .unwrap();
    assert_eq!(actual, expected);
    assert_eq!(receipt.envelope.sidecar_bytes, actual.len() as u64);
    assert!(workspace.levels.is_empty());
}

#[test]
fn external_builder_never_returns_a_receipt_when_scratch_cleanup_fails() {
    let registry = IntegrityTreeRegistry::with_builtins();
    let payload = deterministic_bytes(MINIMUM_LEAF_BYTES as usize + 1);
    let plan = TreeExternalBuildPlan::new(
        payload.len() as u64,
        configuration(),
        &registry,
        TreeLimits::default(),
    )
    .unwrap();
    let mut workspace = MemoryWorkspace {
        fail_remove: true,
        ..MemoryWorkspace::default()
    };
    let error = build_tree_external(
        &mut Cursor::new(payload),
        &mut Vec::new(),
        &mut workspace,
        &plan,
        &registry,
    )
    .unwrap_err();
    assert_eq!(error.code, "TEST_WORKSPACE");
    assert!(!workspace.levels.is_empty());
}

fn configuration() -> TreeConfiguration {
    TreeConfiguration::new(
        AlgorithmKey::blake3_binary_v1(),
        MINIMUM_LEAF_BYTES,
        Vec::new(),
    )
    .unwrap()
}

fn deterministic_bytes(length: usize) -> Vec<u8> {
    (0..length)
        .map(|ordinal| (ordinal as u8).wrapping_mul(31).wrapping_add(7))
        .collect()
}

fn test_error(message: &'static str) -> StableError {
    StableError::new("TEST_WORKSPACE", message)
}

struct AdversarialReader<R> {
    inner: R,
    maximum: usize,
    interrupt_next: bool,
}

impl<R> AdversarialReader<R> {
    fn new(inner: R, maximum: usize) -> Self {
        Self {
            inner,
            maximum,
            interrupt_next: true,
        }
    }
}

impl<R: Read> Read for AdversarialReader<R> {
    fn read(&mut self, bytes: &mut [u8]) -> std::io::Result<usize> {
        if self.interrupt_next {
            self.interrupt_next = false;
            return Err(std::io::Error::from(std::io::ErrorKind::Interrupted));
        }
        let length = bytes.len().min(self.maximum);
        self.inner.read(&mut bytes[..length])
    }
}

struct AdversarialWriter<'a> {
    inner: &'a mut Vec<u8>,
    maximum: usize,
    interrupt_next: bool,
}

impl<'a> AdversarialWriter<'a> {
    fn new(inner: &'a mut Vec<u8>, maximum: usize) -> Self {
        Self {
            inner,
            maximum,
            interrupt_next: true,
        }
    }
}

impl Write for AdversarialWriter<'_> {
    fn write(&mut self, bytes: &[u8]) -> std::io::Result<usize> {
        if self.interrupt_next {
            self.interrupt_next = false;
            return Err(std::io::Error::from(std::io::ErrorKind::Interrupted));
        }
        self.inner.write(&bytes[..bytes.len().min(self.maximum)])
    }

    fn flush(&mut self) -> std::io::Result<()> {
        Ok(())
    }
}
