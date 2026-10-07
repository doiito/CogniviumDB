use std::sync::Arc;

use cognivium_common::{ResourceBudget, Result};
use cognivium_index_api::sparse::{
    SparseEmbedding, SparseEmbeddingLimits, SparseEmbeddingRequest, SparseInferenceUsage,
    SparseModelIdentity,
};
use cognivium_learned_sparse_model::{
    OnnxSparseContract, SpladePostprocessPlan, splade_max_log1p_relu,
};
use fastembed::TokenizerFiles;
use ort::session::{RunOptions, Session, builder::GraphOptimizationLevel};
use ort::value::Tensor;
use tokenizers::Tokenizer;

use crate::deadline_watchdog::{Cancellation, DeadlineWatchdog};
use crate::execution_metrics::ExecutionActivity;
use crate::{adapter_error, tensor_contract};

impl Cancellation for RunOptions {
    fn cancel(&self) -> Result<()> {
        self.terminate()
            .map_err(|_| adapter_error("SPLADE native cancellation failed"))
    }
}

pub(crate) struct RuntimeSession {
    pub(crate) tokenizer: Tokenizer,
    session: Session,
    contract: OnnxSparseContract,
}

impl RuntimeSession {
    pub(crate) fn new(
        model: &[u8],
        files: TokenizerFiles,
        maximum_tokens: usize,
        threads: u16,
        contract: &OnnxSparseContract,
        vocabulary: u32,
    ) -> Result<Self> {
        let tokenizer = crate::tokenizer::load(files, maximum_tokens)?;
        let mut builder = Session::builder()
            .map_err(|_| adapter_error("SPLADE native session initialization failed"))?
            .with_intra_threads(usize::from(threads))
            .map_err(|_| adapter_error("SPLADE native session initialization failed"))?
            .with_optimization_level(GraphOptimizationLevel::Level3)
            .map_err(|_| adapter_error("SPLADE native session initialization failed"))?;
        let session = builder
            .commit_from_memory(model)
            .map_err(|_| adapter_error("SPLADE native session initialization failed"))?;
        tensor_contract::validate(
            contract,
            vocabulary,
            session
                .inputs()
                .iter()
                .map(|value| (value.name(), value.dtype())),
            session
                .outputs()
                .iter()
                .map(|value| (value.name(), value.dtype())),
            session.opset_for_domain(""),
        )?;
        Ok(Self {
            tokenizer,
            session,
            contract: contract.clone(),
        })
    }

    pub(crate) fn embed(
        &mut self,
        requests: &[SparseEmbeddingRequest<'_>],
        identity: &SparseModelIdentity,
        limits: SparseEmbeddingLimits,
        budget: &mut ResourceBudget,
        activity: &mut ExecutionActivity,
        deadlines: &DeadlineWatchdog<RunOptions>,
    ) -> Result<Vec<SparseEmbedding>> {
        let native = |_| adapter_error("SPLADE native tensor operation failed");
        let (encoded, tokens, inputs, options) = activity.preparation.observe(|| {
            if requests
                .iter()
                .any(|request| request.text.len() > limits.maximum_input_bytes as usize)
            {
                return Err(adapter_error("SPLADE input exceeds its byte limit"));
            }
            activity.input_records = requests.len() as u64;
            budget.check_deadline()?;
            let texts = requests
                .iter()
                .map(|request| request.text)
                .collect::<Vec<_>>();
            let encoded = self
                .tokenizer
                .encode_batch(texts, true)
                .map_err(|_| adapter_error("SPLADE tokenization failed"))?;
            let tokens = encoded
                .first()
                .ok_or_else(|| adapter_error("SPLADE tokenizer returned no rows"))?
                .len();
            if tokens == 0
                || tokens > limits.maximum_tokens as usize
                || encoded.len() != requests.len()
                || encoded.iter().any(|row| {
                    row.len() != tokens
                        || row.get_attention_mask().len() != tokens
                        || row.get_type_ids().len() != tokens
                })
            {
                return Err(adapter_error(
                    "SPLADE tokenizer returned an invalid batch shape",
                ));
            }
            activity.padded_tokens = (tokens as u64).saturating_mul(encoded.len() as u64);
            activity.active_tokens = encoded
                .iter()
                .flat_map(|row| row.get_attention_mask())
                .fold(0_u64, |total, mask| total.saturating_add(u64::from(*mask == 1)));
            let shape = [requests.len(), tokens];
            let ids = encoded
                .iter()
                .flat_map(|row| row.get_ids().iter().map(|&v| i64::from(v)))
                .collect::<Vec<_>>();
            let masks = encoded
                .iter()
                .flat_map(|row| row.get_attention_mask().iter().map(|&v| i64::from(v)))
                .collect::<Vec<_>>();
            let mut inputs = ort::inputs! {
                self.contract.input_ids.as_str() => Tensor::from_array((shape, ids)).map_err(native)?,
                self.contract.attention_mask.as_str() => Tensor::from_array((shape, masks)).map_err(native)?,
            };
            if let Some(name) = &self.contract.token_type_ids {
                let types = encoded
                    .iter()
                    .flat_map(|row| row.get_type_ids().iter().map(|&v| i64::from(v)))
                    .collect::<Vec<_>>();
                inputs.push((
                    name.as_str().into(),
                    Tensor::from_array((shape, types)).map_err(native)?.into(),
                ));
            }
            budget.check_deadline()?;
            let options = Arc::new(RunOptions::new().map_err(native)?);
            Ok((encoded, tokens, inputs, options))
        })?;
        let outputs = activity.forward.observe(|| {
            let registration = deadlines.register(budget.deadline(), Arc::clone(&options))?;
            let outputs = self.session.run_with_options(inputs, &options);
            drop(registration);
            // A native cancellation is still the caller's original deadline,
            // not an opaque provider error. The session lease remains owned
            // until Run actually returns; a signal alone never returns it.
            budget.check_deadline()?;
            deadlines.check_health()?;
            outputs.map_err(native)
        })?;
        activity.postprocess.observe(|| {
            // Own outputs inside the timed scope, including cleanup on errors.
            let outputs = outputs;
            let output = outputs
                .get(&self.contract.output)
                .ok_or_else(|| adapter_error("SPLADE declared output is missing"))?;
            let (actual_shape, logits) = output.try_extract_tensor::<f32>().map_err(native)?;
            let vocabulary = identity.vocabulary_size as usize;
            let stride = tokens
                .checked_mul(vocabulary)
                .ok_or_else(|| adapter_error("SPLADE output shape overflow"))?;
            let expected_len = stride
                .checked_mul(requests.len())
                .ok_or_else(|| adapter_error("SPLADE output shape overflow"))?;
            if actual_shape.as_ref()
                != [
                    requests.len() as i64,
                    tokens as i64,
                    i64::from(identity.vocabulary_size),
                ]
                || logits.len() != expected_len
            {
                return Err(adapter_error(
                    "SPLADE native output shape does not match the request",
                ));
            }
            let plan = SpladePostprocessPlan {
                token_count: tokens as u32,
                vocabulary_size: identity.vocabulary_size,
                maximum_non_zero: limits.maximum_non_zero,
            };
            let mut embeddings = Vec::with_capacity(requests.len());
            for (index, (request, row)) in requests.iter().zip(&encoded).enumerate() {
                let mask = row
                    .get_attention_mask()
                    .iter()
                    .map(|&mask| {
                        u8::try_from(mask)
                            .map_err(|_| adapter_error("SPLADE tokenizer mask is invalid"))
                    })
                    .collect::<Result<Vec<_>>>()?;
                let entries = splade_max_log1p_relu(
                    &logits[index * stride..(index + 1) * stride],
                    &mask,
                    plan,
                    budget,
                )?;
                let embedding = SparseEmbedding {
                    identity: identity.clone(),
                    usage: SparseInferenceUsage {
                        input_bytes: request.text.len() as u64,
                        token_count: mask.iter().map(|&v| u32::from(v)).sum(),
                        output_non_zero: entries.len() as u32,
                    },
                    entries,
                };
                embedding.validate(identity, limits)?;
                embeddings.push(embedding);
            }
            Ok(embeddings)
        })
    }
}
