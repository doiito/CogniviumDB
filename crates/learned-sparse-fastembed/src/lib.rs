#![forbid(unsafe_code)]

//! Rust-only SPLADE inference adapter over a pre-verified offline model bundle.

use std::collections::BTreeSet;
use std::fs::File;
use std::io::Read;
use std::os::fd::AsRawFd;
use std::path::Path;
use std::sync::{Mutex, OnceLock};

use cognivium_common::{
    Digest, MemoryReservation, ResourceBudget, Result, SharedMemoryBudget, StableError,
};
use cognivium_index_api::sparse::{
    SparseEmbedding, SparseEmbeddingLimits, SparseEmbeddingProducer, SparseEmbeddingRequest,
    SparseEntry, SparseInferenceShape, SparseMemoryEstimate, SparseModelIdentity,
};
use cognivium_learned_sparse_model::{
    ModelFileRole, OnnxSparseContract, VerifiedSparseModelBundle,
};
use fastembed::TokenizerFiles;

pub mod bge_m3;
mod deadline_watchdog;
mod execution_metrics;
pub use deadline_watchdog::CancellationSnapshot;
use deadline_watchdog::DeadlineWatchdog;
use execution_metrics::{ExecutionActivity, ExecutionMetrics};
pub use execution_metrics::{InferenceExecutionSnapshot, InferencePhaseSnapshot};
mod privacy;
mod runtime_session;
pub use privacy::{NATIVE_TELEMETRY_OPT_OUT, require_native_privacy};
mod tensor_contract;
mod tokenizer;
use runtime_session::RuntimeSession;

mod session_pool;
use session_pool::SessionPool;
pub use session_pool::SessionPoolSnapshot;

const HASH_BUFFER_BYTES: usize = 128 * 1024;
const MAX_SESSION_POOL_SIZE: u16 = deadline_watchdog::MAX_RUNS as u16;
const MAX_SESSION_WAITERS: u32 = 4_096;
static RUNTIME_DIGEST: OnceLock<Mutex<Option<Digest>>> = OnceLock::new();

#[derive(Debug, Clone, Copy, serde::Serialize, serde::Deserialize, PartialEq, Eq)]
#[serde(deny_unknown_fields)]
pub struct FastEmbedSpladeConfig {
    pub intra_threads: u16,
    pub session_pool_size: u16,
    pub maximum_session_waiters: u32,
    pub maximum_materialized_model_bytes: u64,
    pub maximum_tokenizer_file_bytes: u64,
    pub resident_memory_reservation_bytes: u64,
}

impl Default for FastEmbedSpladeConfig {
    fn default() -> Self {
        Self {
            intra_threads: 1,
            session_pool_size: 1,
            maximum_session_waiters: 256,
            maximum_materialized_model_bytes: 2 * 1024 * 1024 * 1024,
            maximum_tokenizer_file_bytes: 32 * 1024 * 1024,
            resident_memory_reservation_bytes: 3 * 1024 * 1024 * 1024,
        }
    }
}

impl FastEmbedSpladeConfig {
    pub fn validate(self) -> Result<Self> {
        if self.intra_threads == 0
            || self.session_pool_size == 0
            || self.session_pool_size > MAX_SESSION_POOL_SIZE
            || self.maximum_session_waiters == 0
            || self.maximum_session_waiters > MAX_SESSION_WAITERS
            || self.maximum_materialized_model_bytes == 0
            || self.maximum_tokenizer_file_bytes == 0
            || self.resident_memory_reservation_bytes <= deadline_watchdog::RESERVED_BYTES as u64
        {
            return Err(adapter_error("SPLADE runtime configuration is invalid"));
        }
        Ok(self)
    }
}

pub struct FastEmbedSpladeProducer {
    identity: SparseModelIdentity,
    limits: SparseEmbeddingLimits,
    deadlines: DeadlineWatchdog<ort::session::RunOptions>,
    runtime: SessionPool<RuntimeSession>,
    execution: ExecutionMetrics,
    _resident_memory: MemoryReservation,
}

impl std::fmt::Debug for FastEmbedSpladeProducer {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        formatter
            .debug_struct("FastEmbedSpladeProducer")
            .field("identity", &self.identity)
            .field("limits", &self.limits)
            .finish_non_exhaustive()
    }
}

impl FastEmbedSpladeProducer {
    /// Creates a provider from an already verified, retained model bundle.
    /// This path never contacts a model registry or reads a process cache.
    pub fn from_verified_bundle(
        bundle: &VerifiedSparseModelBundle,
        config: FastEmbedSpladeConfig,
        memory: &SharedMemoryBudget,
        io_budget: &mut ResourceBudget,
    ) -> Result<Self> {
        let config = config.validate()?;
        ensure_runtime_initialized()?;
        let manifest = bundle.manifest();
        validate_tensor_contract(&manifest.onnx)?;
        let total = required_roles()
            .into_iter()
            .try_fold(0_u64, |total, role| {
                let bytes = bundle
                    .member_bytes(role)
                    .ok_or_else(|| adapter_error("SPLADE bundle member is missing"))?;
                total
                    .checked_add(bytes)
                    .ok_or_else(|| adapter_error("SPLADE materialized model size overflow"))
            })?;
        let pool_materialized_bytes =
            checked_pool_materialized_bytes(total, config.session_pool_size)?;
        if total > config.maximum_materialized_model_bytes {
            return Err(adapter_error(
                "SPLADE bundle exceeds the materialized model limit",
            ));
        }
        let resident_bytes = resident_model_budget(
            config.resident_memory_reservation_bytes,
            pool_materialized_bytes,
        )?;
        io_budget.ensure_io(pool_materialized_bytes)?;
        let resident_memory = memory.reserve(resident_bytes)?;
        let deadlines = DeadlineWatchdog::new(usize::from(config.session_pool_size), memory)?;

        let vocabulary = read_small(
            bundle,
            ModelFileRole::Vocabulary,
            config.maximum_tokenizer_file_bytes,
            io_budget,
        )?;
        let max_length = usize::try_from(manifest.inference_limits.maximum_tokens)
            .map_err(|_| adapter_error("SPLADE token limit exceeds this architecture"))?;
        let session_count = usize::from(config.session_pool_size);
        let mut sessions = Vec::new();
        sessions
            .try_reserve_exact(session_count)
            .map_err(|_| adapter_error("SPLADE session pool allocation failed"))?;
        for _ in 0..session_count {
            let runtime = create_runtime(bundle, config, max_length, io_budget)?;
            validate_vocabulary_mapping(
                &vocabulary,
                manifest.identity.vocabulary_size,
                runtime.tokenizer.get_vocab_size(true),
                |token| runtime.tokenizer.token_to_id(token),
            )?;
            sessions.push(runtime);
        }
        Ok(Self {
            identity: manifest.identity.clone(),
            limits: manifest.inference_limits,
            deadlines,
            runtime: SessionPool::new(
                sessions,
                usize::try_from(config.maximum_session_waiters)
                    .map_err(|_| adapter_error("SPLADE waiter limit exceeds this architecture"))?,
            )?,
            execution: ExecutionMetrics::default(),
            _resident_memory: resident_memory,
        })
    }

    pub fn pool_snapshot(&self) -> Result<SessionPoolSnapshot> {
        self.runtime.snapshot()
    }

    pub fn execution_snapshot(&self) -> InferenceExecutionSnapshot {
        InferenceExecutionSnapshot {
            cancellation: self.deadlines.snapshot(),
            ..self.execution.snapshot()
        }
    }
}

impl SparseEmbeddingProducer for FastEmbedSpladeProducer {
    fn identity(&self) -> &SparseModelIdentity {
        &self.identity
    }

    fn limits(&self) -> SparseEmbeddingLimits {
        self.limits
    }

    fn supports_document_reuse(&self) -> bool {
        true
    }

    fn estimate_memory(&self, shape: SparseInferenceShape) -> Result<SparseMemoryEstimate> {
        estimate_memory_for(&self.identity, self.limits, shape)
    }

    fn embed(
        &self,
        request: SparseEmbeddingRequest<'_>,
        budget: &mut ResourceBudget,
    ) -> Result<SparseEmbedding> {
        self.embed_batch(&[request], budget)?
            .pop()
            .ok_or_else(|| adapter_error("SPLADE inference returned no output"))
    }

    fn embed_batch(
        &self,
        requests: &[SparseEmbeddingRequest<'_>],
        budget: &mut ResourceBudget,
    ) -> Result<Vec<SparseEmbedding>> {
        budget.check_deadline()?;
        if requests.is_empty() || requests.len() > usize::from(self.limits.maximum_batch_size) {
            return Err(adapter_error("SPLADE inference batch exceeds its limit"));
        }
        let mut activity = ExecutionActivity::default();
        let result = (|| {
            let mut runtime = activity
                .admission
                .observe(|| self.runtime.acquire(budget.deadline()))?;
            runtime.get_mut().embed(
                requests,
                &self.identity,
                self.limits,
                budget,
                &mut activity,
                &self.deadlines,
            )
        })();
        self.execution.merge(&activity);
        result
    }
}

fn create_runtime(
    bundle: &VerifiedSparseModelBundle,
    config: FastEmbedSpladeConfig,
    max_length: usize,
    io_budget: &mut ResourceBudget,
) -> Result<RuntimeSession> {
    let model = bundle.read_member_accounted(
        ModelFileRole::Model,
        config.maximum_materialized_model_bytes,
        io_budget,
    )?;
    let files = TokenizerFiles {
        tokenizer_file: read_small(
            bundle,
            ModelFileRole::Tokenizer,
            config.maximum_tokenizer_file_bytes,
            io_budget,
        )?,
        config_file: read_small(
            bundle,
            ModelFileRole::ModelConfig,
            config.maximum_tokenizer_file_bytes,
            io_budget,
        )?,
        special_tokens_map_file: read_small(
            bundle,
            ModelFileRole::SpecialTokens,
            config.maximum_tokenizer_file_bytes,
            io_budget,
        )?,
        tokenizer_config_file: read_small(
            bundle,
            ModelFileRole::TokenizerConfig,
            config.maximum_tokenizer_file_bytes,
            io_budget,
        )?,
    };
    RuntimeSession::new(
        &model,
        files,
        max_length,
        config.intra_threads,
        &bundle.manifest().onnx,
        bundle.manifest().identity.vocabulary_size,
    )
}

fn resident_model_budget(total: u64, materialized: u64) -> Result<usize> {
    let model = total
        .checked_sub(deadline_watchdog::RESERVED_BYTES as u64)
        .filter(|&model| model > 0 && materialized <= model)
        .ok_or_else(|| {
            adapter_error("SPLADE model and cancellation control exceed the resident limit")
        })?;
    usize::try_from(model)
        .map_err(|_| adapter_error("SPLADE memory reservation exceeds this architecture"))
}

fn checked_pool_materialized_bytes(bytes_per_session: u64, sessions: u16) -> Result<u64> {
    bytes_per_session
        .checked_mul(u64::from(sessions))
        .ok_or_else(|| adapter_error("SPLADE session pool materialized size overflow"))
}

/// Loads a digest-pinned ONNX Runtime library through its verified file
/// descriptor. Calling this with a different runtime in the same process is
/// rejected because ONNX Runtime is process-global.
#[cfg(target_os = "linux")]
pub fn initialize_onnx_runtime(
    path: &Path,
    expected_digest: &Digest,
    maximum_bytes: u64,
    budget: &mut ResourceBudget,
) -> Result<()> {
    require_native_privacy()?;
    validate_digest(expected_digest)?;
    if !path.is_absolute() || maximum_bytes == 0 {
        return Err(adapter_error(
            "ONNX Runtime path and byte limit are invalid",
        ));
    }
    let state = RUNTIME_DIGEST.get_or_init(|| Mutex::new(None));
    let mut initialized = state
        .lock()
        .map_err(|_| StableError::new("LOCK_POISONED", "ONNX Runtime state lock poisoned"))?;
    if let Some(active) = initialized.as_ref() {
        return if active == expected_digest {
            Ok(())
        } else {
            Err(adapter_error(
                "a different ONNX Runtime is already active in this process",
            ))
        };
    }

    let descriptor = rustix::fs::openat(
        rustix::fs::CWD,
        path,
        rustix::fs::OFlags::RDONLY | rustix::fs::OFlags::CLOEXEC | rustix::fs::OFlags::NOFOLLOW,
        rustix::fs::Mode::empty(),
    )
    .map_err(map_errno)?;
    let mut file = File::from(descriptor);
    let metadata = file.metadata().map_err(map_io)?;
    if !metadata.is_file() || metadata.len() == 0 || metadata.len() > maximum_bytes {
        return Err(adapter_error("ONNX Runtime library shape is invalid"));
    }
    let actual = hash_runtime(&mut file, metadata.len(), budget)?;
    if &actual != expected_digest {
        return Err(adapter_error("ONNX Runtime library digest mismatch"));
    }
    let descriptor_path = format!("/proc/self/fd/{}", file.as_raw_fd());
    let environment = ort::init_from(descriptor_path)
        .map_err(|value| adapter_error(format!("ONNX Runtime load failed: {value}")))?
        .with_telemetry(false);
    if !environment.commit() {
        return Err(adapter_error(
            "ONNX Runtime environment was initialized outside the governed adapter",
        ));
    }
    *initialized = Some(actual);
    Ok(())
}

#[cfg(not(target_os = "linux"))]
pub fn initialize_onnx_runtime(
    _path: &Path,
    _expected_digest: &Digest,
    _maximum_bytes: u64,
    _budget: &mut ResourceBudget,
) -> Result<()> {
    Err(adapter_error(
        "governed ONNX Runtime loading is only supported on Linux",
    ))
}

fn required_roles() -> [ModelFileRole; 6] {
    [
        ModelFileRole::Model,
        ModelFileRole::Tokenizer,
        ModelFileRole::Vocabulary,
        ModelFileRole::ModelConfig,
        ModelFileRole::SpecialTokens,
        ModelFileRole::TokenizerConfig,
    ]
}

fn validate_vocabulary_mapping(
    bytes: &[u8],
    expected_size: u32,
    tokenizer_size: usize,
    mut token_to_id: impl FnMut(&str) -> Option<u32>,
) -> Result<()> {
    let text =
        std::str::from_utf8(bytes).map_err(|_| adapter_error("SPLADE vocabulary must be UTF-8"))?;
    if text.contains('\r') || text.contains('\0') {
        return Err(adapter_error(
            "SPLADE vocabulary uses a non-canonical line encoding",
        ));
    }
    let mut tokens = text.split('\n').collect::<Vec<_>>();
    if tokens.last() == Some(&"") {
        tokens.pop();
    }
    let expected = usize::try_from(expected_size)
        .map_err(|_| adapter_error("SPLADE vocabulary exceeds this architecture"))?;
    if tokens.len() != expected || tokenizer_size != expected {
        return Err(adapter_error(
            "SPLADE vocabulary size does not match the model identity and tokenizer",
        ));
    }
    let mut unique = BTreeSet::new();
    for (ordinal, token) in tokens.into_iter().enumerate() {
        if token.is_empty()
            || token.chars().any(char::is_control)
            || !unique.insert(token)
            || token_to_id(token) != u32::try_from(ordinal).ok()
        {
            return Err(adapter_error(
                "SPLADE vocabulary ordinal does not match the tokenizer",
            ));
        }
    }
    Ok(())
}

fn ensure_runtime_initialized() -> Result<()> {
    let state = RUNTIME_DIGEST.get_or_init(|| Mutex::new(None));
    let initialized = state
        .lock()
        .map_err(|_| StableError::new("LOCK_POISONED", "ONNX Runtime state lock poisoned"))?;
    if initialized.is_none() {
        return Err(adapter_error(
            "ONNX Runtime must be initialized through the governed loader first",
        ));
    }
    Ok(())
}

fn read_small(
    bundle: &VerifiedSparseModelBundle,
    role: ModelFileRole,
    maximum_bytes: u64,
    budget: &mut ResourceBudget,
) -> Result<Vec<u8>> {
    bundle.read_member_accounted(role, maximum_bytes, budget)
}

fn validate_tensor_contract(contract: &OnnxSparseContract) -> Result<()> {
    if contract.input_ids != "input_ids"
        || contract.attention_mask != "attention_mask"
        || contract
            .token_type_ids
            .as_deref()
            .is_some_and(|value| value != "token_type_ids")
        || contract.output.is_empty()
        || contract.output.len() > 128
        || contract.output.chars().any(char::is_control)
        || contract.minimum_opset == 0
        || contract.maximum_opset < contract.minimum_opset
        || contract.output_rank != 3
    {
        return Err(adapter_error(
            "SPLADE tensor contract is unsupported by this runtime adapter",
        ));
    }
    Ok(())
}

fn hash_runtime(file: &mut File, bytes: u64, budget: &mut ResourceBudget) -> Result<Digest> {
    let mut remaining = bytes;
    let mut hasher = blake3::Hasher::new();
    let mut buffer = [0_u8; HASH_BUFFER_BYTES];
    while remaining != 0 {
        budget.check_deadline()?;
        let wanted = usize::try_from(remaining.min(buffer.len() as u64))
            .map_err(|_| adapter_error("ONNX Runtime read size overflow"))?;
        let read = file.read(&mut buffer[..wanted]).map_err(map_io)?;
        if read == 0 {
            return Err(adapter_error("ONNX Runtime library is truncated"));
        }
        budget.consume_io(read as u64)?;
        hasher.update(&buffer[..read]);
        remaining -= read as u64;
    }
    let mut trailing = [0_u8; 1];
    if file.read(&mut trailing).map_err(map_io)? != 0 {
        return Err(adapter_error("ONNX Runtime library grew while reading"));
    }
    Ok(Digest::from_blake3_bytes(*hasher.finalize().as_bytes()))
}

fn estimate_memory_for(
    identity: &SparseModelIdentity,
    limits: SparseEmbeddingLimits,
    shape: SparseInferenceShape,
) -> Result<SparseMemoryEstimate> {
    if shape.batch_size == 0
        || shape.batch_size > u64::from(limits.maximum_batch_size)
        || shape.input_bytes
            > u64::from(limits.maximum_input_bytes)
                .checked_mul(shape.batch_size)
                .ok_or_else(|| adapter_error("SPLADE input size overflow"))?
        || shape.token_upper_bound
            > u64::from(limits.maximum_tokens)
                .checked_mul(shape.batch_size)
                .ok_or_else(|| adapter_error("SPLADE token size overflow"))?
    {
        return Err(adapter_error("SPLADE inference shape exceeds limits"));
    }
    let padded_tokens = shape
        .token_upper_bound
        .min(u64::from(limits.maximum_tokens))
        .checked_mul(shape.batch_size)
        .ok_or_else(|| adapter_error("SPLADE padded token size overflow"))?;
    let logits = padded_tokens
        .checked_mul(u64::from(identity.vocabulary_size))
        .and_then(|values| values.checked_mul(std::mem::size_of::<f32>() as u64))
        .ok_or_else(|| adapter_error("SPLADE logits memory overflow"))?;
    let token_tensors = padded_tokens
        .checked_mul(3)
        .and_then(|values| values.checked_mul(std::mem::size_of::<i64>() as u64))
        .ok_or_else(|| adapter_error("SPLADE token tensor memory overflow"))?;
    let mut output = cognivium_index_api::memory::MemoryEstimator::new();
    let batch_size = usize::try_from(shape.batch_size)
        .map_err(|_| adapter_error("SPLADE batch exceeds this architecture"))?;
    output.add_vec_capacity(batch_size, std::mem::size_of::<SparseEmbedding>() as u64)?;
    let mut per_embedding = cognivium_index_api::memory::MemoryEstimator::new();
    // The container above already owns the identity's inline representation.
    per_embedding.add(
        identity
            .cloned_memory_bytes()?
            .checked_sub(std::mem::size_of::<SparseModelIdentity>() as u64)
            .ok_or_else(|| adapter_error("SPLADE identity memory estimate is invalid"))?,
    )?;
    per_embedding.add_vec_capacity(
        limits.maximum_non_zero as usize,
        std::mem::size_of::<SparseEntry>() as u64,
    )?;
    output.add_product(shape.batch_size, per_embedding.bytes())?;
    let output_bytes = output.bytes();
    let batch_control_bytes = (std::mem::size_of::<&str>() + std::mem::size_of::<usize>()) as u64;
    let batch_control_bytes = batch_control_bytes
        .checked_mul(shape.batch_size)
        .ok_or_else(|| adapter_error("SPLADE batch control memory overflow"))?;
    // Conservative Rust tokenizer/Encoding, token strings, pooled vocabulary and mask
    // ownership. Native session allocations remain a separately open RSS gate.
    let preparation_bytes = padded_tokens
        .checked_mul(128)
        .and_then(|bytes| {
            shape
                .input_bytes
                .checked_mul(4)
                .and_then(|text| bytes.checked_add(text))
        })
        .and_then(|bytes| {
            u64::from(identity.vocabulary_size)
                .checked_mul(4)
                .and_then(|pool| pool.checked_mul(shape.batch_size))
                .and_then(|pool| bytes.checked_add(pool))
        })
        .ok_or_else(|| adapter_error("SPLADE preparation memory overflow"))?;
    Ok(SparseMemoryEstimate {
        transient_bytes: logits
            .checked_add(token_tensors)
            .and_then(|bytes| bytes.checked_add(preparation_bytes))
            .and_then(|bytes| bytes.checked_add(batch_control_bytes))
            .ok_or_else(|| adapter_error("SPLADE transient memory overflow"))?,
        output_bytes,
    })
}

fn validate_digest(digest: &Digest) -> Result<()> {
    if digest.algorithm != "blake3"
        || digest.value.len() != 64
        || !digest.value.bytes().all(|byte| byte.is_ascii_hexdigit())
        || digest.value.bytes().any(|byte| byte.is_ascii_uppercase())
    {
        return Err(adapter_error(
            "ONNX Runtime digest must be canonical BLAKE3 hex",
        ));
    }
    Ok(())
}

#[cfg(target_os = "linux")]
fn map_errno(value: rustix::io::Errno) -> StableError {
    map_io(std::io::Error::from_raw_os_error(value.raw_os_error()))
}

fn map_io(value: std::io::Error) -> StableError {
    StableError::new("SPARSE_RUNTIME_IO", value.to_string())
}

fn adapter_error(message: impl Into<String>) -> StableError {
    StableError::new("SPARSE_RUNTIME", message)
}

#[cfg(test)]
mod tests {
    use cognivium_index_api::FormatVersion;
    use cognivium_index_api::sparse::SparseOutputTransform;
    use cognivium_types::ProviderId;

    use super::*;

    fn identity() -> SparseModelIdentity {
        SparseModelIdentity {
            provider_id: ProviderId::parse("builtin.sparse.splade").unwrap(),
            format: FormatVersion { major: 1, minor: 0 },
            revision: "fixture".into(),
            model_digest: Digest::blake3(b"model"),
            tokenizer_digest: Digest::blake3(b"tokenizer"),
            vocabulary_digest: Digest::blake3(b"vocab"),
            pipeline_digest: Digest::blake3(b"fixture-pipeline"),
            vocabulary_size: 30_522,
            output_transform: SparseOutputTransform::SpladeMaxLog1pRelu,
        }
    }

    #[test]
    fn config_and_tensor_contract_fail_closed() {
        for invalid in [
            FastEmbedSpladeConfig {
                intra_threads: 0,
                ..FastEmbedSpladeConfig::default()
            },
            FastEmbedSpladeConfig {
                session_pool_size: 0,
                ..FastEmbedSpladeConfig::default()
            },
            FastEmbedSpladeConfig {
                session_pool_size: MAX_SESSION_POOL_SIZE + 1,
                ..FastEmbedSpladeConfig::default()
            },
            FastEmbedSpladeConfig {
                maximum_session_waiters: 0,
                ..FastEmbedSpladeConfig::default()
            },
            FastEmbedSpladeConfig {
                maximum_session_waiters: MAX_SESSION_WAITERS + 1,
                ..FastEmbedSpladeConfig::default()
            },
        ] {
            assert!(invalid.validate().is_err());
        }
        let mut contract = OnnxSparseContract {
            input_ids: "input_ids".into(),
            attention_mask: "attention_mask".into(),
            token_type_ids: Some("token_type_ids".into()),
            output: "last_hidden_state".into(),
            output_rank: 3,
            minimum_opset: 14,
            maximum_opset: 18,
        };
        validate_tensor_contract(&contract).unwrap();
        contract.output = "".into();
        assert!(validate_tensor_contract(&contract).is_err());
        assert_eq!(checked_pool_materialized_bytes(17, 3).unwrap(), 51);
        assert!(checked_pool_materialized_bytes(u64::MAX, 2).is_err());
    }

    #[test]
    fn resident_envelope_includes_model_and_cancellation_at_exact_parent_boundary() {
        const MODEL: usize = 1024;
        let total = MODEL + deadline_watchdog::RESERVED_BYTES;
        let bytes = resident_model_budget(total as u64, MODEL as u64).unwrap();
        assert_eq!(bytes, MODEL);
        let parent = SharedMemoryBudget::new(total);
        let child = parent.child(total);
        let model = child.reserve(bytes).unwrap();
        let watch = DeadlineWatchdog::<ort::session::RunOptions>::new(1, &child).unwrap();
        assert_eq!(parent.usage().used, total);
        assert_eq!(child.usage().used, total);
        drop(watch);
        assert_eq!(parent.usage().used, MODEL);
        drop(model);
        assert_eq!(parent.usage().used, 0);
        assert_eq!(child.usage().used, 0);
        let short = SharedMemoryBudget::new(total - 1);
        let model = short.reserve(bytes).unwrap();
        assert!(DeadlineWatchdog::<ort::session::RunOptions>::new(1, &short).is_err());
        drop(model);
        assert_eq!(short.usage().used, 0);
    }

    #[test]
    fn resident_split_rejects_underflow_and_materialized_pool_overflow() {
        let overhead = deadline_watchdog::RESERVED_BYTES as u64;
        for total in [0, overhead - 1, overhead] {
            assert!(resident_model_budget(total, 1).is_err());
            assert!(
                FastEmbedSpladeConfig {
                    resident_memory_reservation_bytes: total,
                    ..Default::default()
                }
                .validate()
                .is_err()
            );
        }
        assert!(resident_model_budget(overhead + 1024, 1025).is_err());
        assert!(resident_model_budget(overhead + 1024, u64::MAX).is_err());
        assert_eq!(resident_model_budget(overhead + 1, 1).unwrap(), 1);
    }

    #[test]
    fn vocabulary_is_utf8_unique_and_ordinal_bound() {
        let vocabulary = b"zero\none\ntwo\n";
        validate_vocabulary_mapping(vocabulary, 3, 3, |token| match token {
            "zero" => Some(0),
            "one" => Some(1),
            "two" => Some(2),
            _ => None,
        })
        .unwrap();
        assert!(validate_vocabulary_mapping(b"zero\nzero\n", 2, 2, |_| Some(0)).is_err());
        assert!(
            validate_vocabulary_mapping(vocabulary, 3, 3, |token| match token {
                "zero" => Some(1),
                "one" => Some(0),
                "two" => Some(2),
                _ => None,
            })
            .is_err()
        );
        assert!(validate_vocabulary_mapping(b"zero\r\none\n", 2, 2, |_| Some(0)).is_err());
    }

    #[test]
    fn inference_memory_formula_is_checked_and_shape_based() {
        let limits = SparseEmbeddingLimits {
            maximum_input_bytes: 4096,
            maximum_tokens: 512,
            maximum_batch_size: 8,
            maximum_non_zero: 2048,
        };
        let estimate = estimate_memory_for(
            &identity(),
            limits,
            SparseInferenceShape {
                input_bytes: 100,
                token_upper_bound: 512,
                batch_size: 1,
            },
        )
        .unwrap();
        assert_eq!(
            estimate.transient_bytes,
            62_521_344
                + 512 * 128
                + 100 * 4
                + 30_522 * 4
                + (size_of::<&str>() + size_of::<usize>()) as u64
        );
        let allocation = cognivium_index_api::memory::ALLOCATION_OVERHEAD_V1;
        let model = identity();
        let identity_heap = model.provider_id.as_str().len() as u64
            + model.revision.len() as u64
            + 4 * (6 + 64)
            + 10 * allocation;
        assert_eq!(
            estimate.output_bytes,
            16_384 + size_of::<SparseEmbedding>() as u64 + identity_heap + 2 * allocation
        );
        let full_batch = estimate_memory_for(
            &identity(),
            limits,
            SparseInferenceShape {
                input_bytes: 800,
                token_upper_bound: 4_096,
                batch_size: 8,
            },
        )
        .unwrap();
        assert_eq!(full_batch.transient_bytes, estimate.transient_bytes * 8);
        assert_eq!(
            full_batch.output_bytes,
            estimate.output_bytes * 8 - 7 * allocation
        );
        let mut large = model.clone();
        large.provider_id = cognivium_types::ProviderId::parse("p".repeat(4_096)).unwrap();
        large.revision = "r".repeat(256);
        let maximum = estimate_memory_for(
            &large,
            limits,
            SparseInferenceShape {
                input_bytes: 800,
                token_upper_bound: 4_096,
                batch_size: 8,
            },
        )
        .unwrap();
        assert_eq!(maximum.transient_bytes, full_batch.transient_bytes);
        assert_eq!(
            maximum.output_bytes - full_batch.output_bytes,
            8 * (large.cloned_memory_bytes().unwrap() - model.cloned_memory_bytes().unwrap())
        );
        assert!(
            estimate_memory_for(
                &identity(),
                limits,
                SparseInferenceShape {
                    input_bytes: 100,
                    token_upper_bound: 513,
                    batch_size: 1,
                },
            )
            .is_err()
        );
        assert!(
            estimate_memory_for(
                &identity(),
                limits,
                SparseInferenceShape {
                    input_bytes: 900,
                    token_upper_bound: 4_608,
                    batch_size: 9,
                },
            )
            .is_err()
        );
    }
}
