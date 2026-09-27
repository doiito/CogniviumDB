use std::io::Write;
use std::sync::Arc;

use cognivium_common::{Digest, Result, StableError};
use cognivium_index_api::memory::{IndexMemoryEstimate, checked_add};
use cognivium_index_api::quantization::{VectorQuantizationSpec, VectorQuantizerIdentity};
use cognivium_index_api::segmented_quantization::{
    FixedWidthVectorCodeShape, SegmentedQuantizationModelShape, SegmentedVectorQuantizer,
};
use cognivium_index_api::{ArtifactBuildWorkspace, ArtifactFile, ArtifactFileEmitter};

pub const PARTITION_QUANTIZATION_MODEL_FILE_NAME: &str = "vector.quantization-model.bin";
pub const MAX_PARTITION_QUANTIZATION_MODEL_BYTES: u64 = 16 * 1024 * 1024;
const READBACK_BUFFER_BYTES: usize = 64 * 1024;

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct PartitionQuantizationModelFilePlan {
    pub identity: VectorQuantizerIdentity,
    pub spec: VectorQuantizationSpec,
    pub shape: SegmentedQuantizationModelShape,
    pub code_shape: FixedWidthVectorCodeShape,
    pub file: ArtifactFile,
    pub maximum_model_resident_bytes: u64,
    pub memory: IndexMemoryEstimate,
}

impl PartitionQuantizationModelFilePlan {
    pub fn validate(&self) -> Result<()> {
        self.identity.validate()?;
        self.spec.validate()?;
        self.shape.clone().validate(self.spec)?;
        self.code_shape.clone().validate(self.spec)?;
        self.memory.validate()?;
        let retained = checked_add(self.file.bytes, self.maximum_model_resident_bytes)?;
        if self.file.bytes == 0
            || self.file.bytes > MAX_PARTITION_QUANTIZATION_MODEL_BYTES
            || self.file.bytes != self.shape.artifact_bytes
            || self.file.digest != self.shape.model_digest
            || self.code_shape.model_digest != self.shape.model_digest
            || self.maximum_model_resident_bytes == 0
            || self.memory
                != IndexMemoryEstimate::new(
                    checked_add(retained, READBACK_BUFFER_BYTES as u64)?,
                    retained,
                )?
        {
            return Err(contract(
                "partition quantization model plan is not canonical",
            ));
        }
        Ok(())
    }
}

#[derive(Debug)]
pub struct PartitionQuantizationModelFileEmitter {
    artifact: Arc<Vec<u8>>,
    plan: PartitionQuantizationModelFilePlan,
    consumed: bool,
}

impl PartitionQuantizationModelFileEmitter {
    pub fn new(
        quantizer: &dyn SegmentedVectorQuantizer,
        spec: VectorQuantizationSpec,
        artifact: Arc<Vec<u8>>,
        maximum_model_resident_bytes: u64,
    ) -> Result<Self> {
        quantizer.identity().validate()?;
        quantizer.capabilities().validate()?;
        quantizer.validate(spec)?;
        if !quantizer.capabilities().portable_artifact {
            return Err(contract(
                "partition quantization model must have a portable artifact",
            ));
        }
        let shape = quantizer.inspect_model(spec, artifact.as_slice())?;
        let declared = quantizer.open_model_memory(spec, artifact.as_slice())?;
        if declared.peak_bytes > maximum_model_resident_bytes {
            return Err(limit(
                "partition quantization model declared open memory exceeds its limit",
            ));
        }
        let model = quantizer.open_model(spec, artifact.as_slice())?;
        model.verify()?;
        let actual_resident = model.resident_memory_bytes()?;
        let codes = model
            .fixed_width_codes()
            .ok_or_else(|| contract("partition quantization model has no fixed-width code port"))?;
        let code_shape = codes.code_shape()?.validate(spec)?;
        if actual_resident > maximum_model_resident_bytes
            || model.identity() != quantizer.identity()
            || model.spec() != spec
            || model.shape() != &shape
            || code_shape.model_digest != shape.model_digest
        {
            return Err(contract(
                "partition quantization model open identity or memory is invalid",
            ));
        }
        drop(model);
        let file = ArtifactFile {
            bytes: artifact.len() as u64,
            digest: Digest::blake3(artifact.as_slice()),
        };
        let retained = checked_add(file.bytes, maximum_model_resident_bytes)?;
        let plan = PartitionQuantizationModelFilePlan {
            identity: quantizer.identity().clone(),
            spec,
            shape,
            code_shape,
            file,
            maximum_model_resident_bytes,
            memory: IndexMemoryEstimate::new(
                checked_add(retained, READBACK_BUFFER_BYTES as u64)?,
                retained,
            )?,
        };
        plan.validate()?;
        Ok(Self {
            artifact,
            plan,
            consumed: false,
        })
    }

    pub fn plan(&self) -> PartitionQuantizationModelFilePlan {
        self.plan.clone()
    }
}

impl ArtifactFileEmitter for PartitionQuantizationModelFileEmitter {
    fn maximum_bytes(&self) -> u64 {
        self.plan.file.bytes
    }

    fn emit(&mut self, output: &mut dyn Write) -> Result<()> {
        if self.consumed {
            return Err(contract(
                "partition quantization model emitter cannot be consumed twice",
            ));
        }
        self.consumed = true;
        output
            .write_all(self.artifact.as_slice())
            .map_err(stream_io)
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct PartitionQuantizationModelFinalReceipt {
    pub file: ArtifactFile,
    pub checked_bytes: u64,
}

pub fn write_partition_quantization_model_final(
    workspace: &mut dyn ArtifactBuildWorkspace,
    name: &str,
    emitter: &mut PartitionQuantizationModelFileEmitter,
) -> Result<PartitionQuantizationModelFinalReceipt> {
    validate_name(name)?;
    emitter.plan.validate()?;
    let file = workspace.write_final(name, emitter)?;
    if file != emitter.plan.file {
        return Err(corrupt(
            "partition quantization model final metadata changed during write",
        ));
    }
    let reopened = workspace.open_final(name)?;
    if reopened.metadata != file || reopened.source.len() != file.bytes {
        return Err(corrupt(
            "partition quantization model final metadata changed after reopen",
        ));
    }
    let mut buffer = vec![0_u8; READBACK_BUFFER_BYTES];
    let mut offset = 0_u64;
    let mut hasher = blake3::Hasher::new();
    while offset < file.bytes {
        let count = usize::try_from((file.bytes - offset).min(buffer.len() as u64))
            .map_err(|_| limit("partition quantization model readback exceeds address space"))?;
        reopened
            .source
            .read_exact_at(offset, &mut buffer[..count])
            .map_err(source_io)?;
        hasher.update(&buffer[..count]);
        offset = offset
            .checked_add(count as u64)
            .ok_or_else(|| limit("partition quantization model readback offset overflows"))?;
    }
    if Digest::from_blake3_bytes(*hasher.finalize().as_bytes()) != file.digest {
        return Err(corrupt(
            "partition quantization model final digest changed after reopen",
        ));
    }
    Ok(PartitionQuantizationModelFinalReceipt {
        file,
        checked_bytes: offset,
    })
}

fn validate_name(name: &str) -> Result<()> {
    if name.is_empty() || name.len() > 255 || name.contains('/') || name.contains('\\') {
        return Err(contract(
            "partition quantization model final file name is invalid",
        ));
    }
    Ok(())
}

fn contract(message: impl Into<String>) -> StableError {
    StableError::new(
        "PAGED_VECTOR_PARTITION_QUANTIZATION_MODEL_CONTRACT",
        message,
    )
}

fn corrupt(message: impl Into<String>) -> StableError {
    StableError::new("PAGED_VECTOR_PARTITION_QUANTIZATION_MODEL_CORRUPT", message)
}

fn limit(message: impl Into<String>) -> StableError {
    StableError::new("PAGED_VECTOR_PARTITION_QUANTIZATION_MODEL_LIMIT", message)
}

fn stream_io(error: std::io::Error) -> StableError {
    StableError::new(
        "PAGED_VECTOR_PARTITION_QUANTIZATION_MODEL_STREAM_IO",
        error.to_string(),
    )
}

fn source_io(error: std::io::Error) -> StableError {
    StableError::new(
        "PAGED_VECTOR_PARTITION_QUANTIZATION_MODEL_SOURCE_IO",
        error.to_string(),
    )
}
