use cognivium_common::{Digest, Result, StableError};

use crate::generation_manifest::validate_digest;

use super::{
    GENERATION_REPAIR_EXECUTION_PLAN_VERSION, GenerationRepairExecutionEnvironment,
    GenerationRepairExecutionLimits,
    repair_semantic::{
        GenerationRepairSemanticLimits, GenerationRepairSemanticProfile,
        MAXIMUM_SEMANTIC_IDENTITY_BYTES,
    },
};

pub(super) const REPAIR_WORKSPACE_CONTRACT_BYTES: usize = 768;
const HASH_OFFSET: usize = REPAIR_WORKSPACE_CONTRACT_BYTES - 32;
const FORMAT_VERSION: u16 = 3;
const MAGIC: &[u8] = b"COGNIVIUM-REPAIR-WORKSPACE";

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(super) struct RepairWorkspaceContractResources {
    pub(super) resident_bytes: u64,
    pub(super) capacity_bytes: u64,
    pub(super) plan_document_bytes: u64,
    pub(super) manifest_document_bytes: u64,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub(super) struct RepairWorkspaceContractIdentity {
    pub(super) basis_generation_digest: Digest,
    pub(super) logical_plan_digest: Digest,
    pub(super) source_generation_digest: Digest,
    pub(super) execution_digest: Digest,
    pub(super) semantic_profile: GenerationRepairSemanticProfile,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub(super) struct RepairWorkspaceContract {
    pub(super) basis_generation_digest: Digest,
    pub(super) logical_plan_digest: Digest,
    pub(super) source_generation_digest: Digest,
    pub(super) execution_digest: Digest,
    pub(super) semantic_profile: GenerationRepairSemanticProfile,
    pub(super) limits: GenerationRepairExecutionLimits,
    pub(super) environment: GenerationRepairExecutionEnvironment,
    pub(super) resident_bytes: u64,
    pub(super) capacity_bytes: u64,
    pub(super) plan_document_bytes: u64,
    pub(super) manifest_document_bytes: u64,
}

impl RepairWorkspaceContract {
    pub(super) fn new(
        identity: RepairWorkspaceContractIdentity,
        limits: GenerationRepairExecutionLimits,
        environment: GenerationRepairExecutionEnvironment,
        resources: RepairWorkspaceContractResources,
    ) -> Result<Self> {
        let contract = Self {
            basis_generation_digest: identity.basis_generation_digest,
            logical_plan_digest: identity.logical_plan_digest,
            source_generation_digest: identity.source_generation_digest,
            execution_digest: identity.execution_digest,
            semantic_profile: identity.semantic_profile,
            limits,
            environment,
            resident_bytes: resources.resident_bytes,
            capacity_bytes: resources.capacity_bytes,
            plan_document_bytes: resources.plan_document_bytes,
            manifest_document_bytes: resources.manifest_document_bytes,
        };
        contract.validate()?;
        Ok(contract)
    }

    pub(super) fn encode(&self) -> Result<[u8; REPAIR_WORKSPACE_CONTRACT_BYTES]> {
        self.validate()?;
        let mut bytes = [0_u8; REPAIR_WORKSPACE_CONTRACT_BYTES];
        bytes[..MAGIC.len()].copy_from_slice(MAGIC);
        let mut offset = 32;
        write_u16(&mut bytes, &mut offset, FORMAT_VERSION)?;
        write_u16(
            &mut bytes,
            &mut offset,
            GENERATION_REPAIR_EXECUTION_PLAN_VERSION,
        )?;
        offset = offset
            .checked_add(4)
            .ok_or_else(|| invalid("repair contract reserved offset overflows"))?;
        for digest in [
            &self.basis_generation_digest,
            &self.logical_plan_digest,
            &self.source_generation_digest,
            &self.execution_digest,
        ] {
            write_digest(&mut bytes, &mut offset, digest)?;
        }
        write_digest(
            &mut bytes,
            &mut offset,
            &self.semantic_profile.profile_digest,
        )?;
        write_semantic_identity(&mut bytes, &mut offset, &self.semantic_profile.profile_id)?;
        for value in encode_semantic_limits(self.semantic_profile.limits) {
            write_u64(&mut bytes, &mut offset, value)?;
        }
        for value in encode_limits(self.limits)? {
            write_u64(&mut bytes, &mut offset, value)?;
        }
        for value in encode_environment(self.environment) {
            write_u64(&mut bytes, &mut offset, value)?;
        }
        for value in [
            self.resident_bytes,
            self.capacity_bytes,
            self.plan_document_bytes,
            self.manifest_document_bytes,
        ] {
            write_u64(&mut bytes, &mut offset, value)?;
        }
        if offset > HASH_OFFSET {
            return Err(invalid("repair contract fields exceed the fixed envelope"));
        }
        let digest = contract_digest(&bytes[..HASH_OFFSET]);
        bytes[HASH_OFFSET..].copy_from_slice(&digest);
        Ok(bytes)
    }

    pub(super) fn decode(bytes: &[u8; REPAIR_WORKSPACE_CONTRACT_BYTES]) -> Result<Self> {
        if bytes[..MAGIC.len()] != *MAGIC || bytes[MAGIC.len()..32].iter().any(|byte| *byte != 0) {
            return Err(invalid("repair workspace contract magic is invalid"));
        }
        let expected = contract_digest(&bytes[..HASH_OFFSET]);
        if bytes[HASH_OFFSET..] != expected {
            return Err(invalid("repair workspace contract digest differs"));
        }
        let mut offset = 32;
        let format_version = read_u16(bytes, &mut offset)?;
        let execution_version = read_u16(bytes, &mut offset)?;
        if format_version != FORMAT_VERSION
            || execution_version != GENERATION_REPAIR_EXECUTION_PLAN_VERSION
            || bytes[offset..offset + 4].iter().any(|byte| *byte != 0)
        {
            return Err(invalid("repair workspace contract version is invalid"));
        }
        offset += 4;
        let basis_generation_digest = read_digest(bytes, &mut offset)?;
        let logical_plan_digest = read_digest(bytes, &mut offset)?;
        let source_generation_digest = read_digest(bytes, &mut offset)?;
        let execution_digest = read_digest(bytes, &mut offset)?;
        let semantic_profile_digest = read_digest(bytes, &mut offset)?;
        let semantic_profile_id = read_semantic_identity(bytes, &mut offset)?;
        let mut semantic_limit_values = [0_u64; 5];
        for value in &mut semantic_limit_values {
            *value = read_u64(bytes, &mut offset)?;
        }
        let semantic_profile = GenerationRepairSemanticProfile {
            format_version: super::GENERATION_REPAIR_SEMANTIC_VERSION,
            profile_id: semantic_profile_id,
            limits: decode_semantic_limits(semantic_limit_values)?,
            profile_digest: semantic_profile_digest,
        };
        let mut limit_values = [0_u64; 12];
        for value in &mut limit_values {
            *value = read_u64(bytes, &mut offset)?;
        }
        let limits = decode_limits(limit_values)?;
        let environment = GenerationRepairExecutionEnvironment {
            allocation_unit_bytes: read_u64(bytes, &mut offset)?,
            maximum_manifest_bytes: read_u64(bytes, &mut offset)?,
            maximum_control_bytes: read_u64(bytes, &mut offset)?,
            maximum_io_request_bytes: read_u64(bytes, &mut offset)?,
        }
        .validate()
        .map_err(map_invalid)?;
        let resident_bytes = read_u64(bytes, &mut offset)?;
        let capacity_bytes = read_u64(bytes, &mut offset)?;
        let plan_document_bytes = read_u64(bytes, &mut offset)?;
        let manifest_document_bytes = read_u64(bytes, &mut offset)?;
        if bytes[offset..HASH_OFFSET].iter().any(|byte| *byte != 0) {
            return Err(invalid(
                "repair workspace contract reserved bytes are nonzero",
            ));
        }
        Self::new(
            RepairWorkspaceContractIdentity {
                basis_generation_digest,
                logical_plan_digest,
                source_generation_digest,
                execution_digest,
                semantic_profile,
            },
            limits,
            environment,
            RepairWorkspaceContractResources {
                resident_bytes,
                capacity_bytes,
                plan_document_bytes,
                manifest_document_bytes,
            },
        )
    }

    fn validate(&self) -> Result<()> {
        for (digest, label) in [
            (&self.basis_generation_digest, "repair contract basis"),
            (&self.logical_plan_digest, "repair contract logical plan"),
            (&self.source_generation_digest, "repair contract source"),
            (&self.execution_digest, "repair contract execution"),
        ] {
            validate_digest(digest, label).map_err(map_invalid)?;
            if digest.algorithm != "blake3" || digest.value.len() != 64 {
                return Err(invalid("repair contract digest is not canonical BLAKE3"));
            }
        }
        self.limits.validate().map_err(map_invalid)?;
        self.environment.validate().map_err(map_invalid)?;
        self.semantic_profile.validate().map_err(map_invalid)?;
        encode_limits(self.limits)?;
        let resident_bytes = usize::try_from(self.resident_bytes)
            .map_err(|_| limit("repair contract resident bytes exceed address space"))?;
        if resident_bytes < REPAIR_WORKSPACE_CONTRACT_BYTES
            || resident_bytes > self.limits.maximum_resident_bytes
            || self.capacity_bytes == 0
            || self.capacity_bytes > self.limits.maximum_capacity_bytes
            || self.plan_document_bytes == 0
            || self.plan_document_bytes > self.limits.maximum_plan_bytes
            || self.manifest_document_bytes == 0
            || self.manifest_document_bytes > self.environment.maximum_manifest_bytes
        {
            return Err(invalid("repair workspace contract aggregates are invalid"));
        }
        Ok(())
    }

    pub(super) fn resident_bytes(&self) -> Result<usize> {
        usize::try_from(self.resident_bytes)
            .map_err(|_| limit("repair contract resident bytes exceed address space"))
    }
}

fn encode_limits(limits: GenerationRepairExecutionLimits) -> Result<[u64; 12]> {
    Ok([
        u64::try_from(limits.transfer_buffer_bytes)
            .map_err(|_| limit("repair transfer buffer exceeds u64"))?,
        u64::try_from(limits.tree_page_bytes)
            .map_err(|_| limit("repair tree page bytes exceed u64"))?,
        u64::try_from(limits.tree_cache_slots)
            .map_err(|_| limit("repair tree cache slots exceed u64"))?,
        limits.maximum_plan_bytes,
        limits.maximum_ledger_slot_bytes,
        u64::try_from(limits.maximum_resident_bytes)
            .map_err(|_| limit("repair resident bytes exceed u64"))?,
        limits.maximum_capacity_bytes,
        limits.maximum_device_read_bytes,
        limits.maximum_device_write_bytes,
        limits.maximum_device_total_bytes,
        limits.maximum_metadata_operations,
        limits.deadline_millis,
    ])
}

fn decode_limits(values: [u64; 12]) -> Result<GenerationRepairExecutionLimits> {
    GenerationRepairExecutionLimits {
        transfer_buffer_bytes: usize::try_from(values[0])
            .map_err(|_| limit("repair transfer buffer exceeds address space"))?,
        tree_page_bytes: usize::try_from(values[1])
            .map_err(|_| limit("repair tree page bytes exceed address space"))?,
        tree_cache_slots: usize::try_from(values[2])
            .map_err(|_| limit("repair tree cache slots exceed address space"))?,
        maximum_plan_bytes: values[3],
        maximum_ledger_slot_bytes: values[4],
        maximum_resident_bytes: usize::try_from(values[5])
            .map_err(|_| limit("repair resident bytes exceed address space"))?,
        maximum_capacity_bytes: values[6],
        maximum_device_read_bytes: values[7],
        maximum_device_write_bytes: values[8],
        maximum_device_total_bytes: values[9],
        maximum_metadata_operations: values[10],
        deadline_millis: values[11],
    }
    .validate()
    .map_err(map_invalid)
}

fn encode_environment(environment: GenerationRepairExecutionEnvironment) -> [u64; 4] {
    [
        environment.allocation_unit_bytes,
        environment.maximum_manifest_bytes,
        environment.maximum_control_bytes,
        environment.maximum_io_request_bytes,
    ]
}

fn encode_semantic_limits(limits: GenerationRepairSemanticLimits) -> [u64; 5] {
    [
        limits.maximum_resident_bytes,
        limits.maximum_logical_read_bytes,
        limits.maximum_backend_read_bytes,
        limits.maximum_metadata_operations,
        limits.maximum_elapsed_micros,
    ]
}

fn decode_semantic_limits(values: [u64; 5]) -> Result<GenerationRepairSemanticLimits> {
    GenerationRepairSemanticLimits {
        maximum_resident_bytes: values[0],
        maximum_logical_read_bytes: values[1],
        maximum_backend_read_bytes: values[2],
        maximum_metadata_operations: values[3],
        maximum_elapsed_micros: values[4],
    }
    .validate()
    .map_err(map_invalid)
}

fn write_semantic_identity(
    target: &mut [u8; REPAIR_WORKSPACE_CONTRACT_BYTES],
    offset: &mut usize,
    value: &str,
) -> Result<()> {
    let length = u16::try_from(value.len())
        .map_err(|_| limit("repair semantic profile identity exceeds u16"))?;
    write_u16(target, offset, length)?;
    let mut encoded = [0_u8; MAXIMUM_SEMANTIC_IDENTITY_BYTES];
    encoded
        .get_mut(..value.len())
        .ok_or_else(|| limit("repair semantic profile identity exceeds contract"))?
        .copy_from_slice(value.as_bytes());
    write_fixed(target, offset, &encoded)
}

fn read_semantic_identity(
    source: &[u8; REPAIR_WORKSPACE_CONTRACT_BYTES],
    offset: &mut usize,
) -> Result<String> {
    let length = usize::from(read_u16(source, offset)?);
    let encoded: [u8; MAXIMUM_SEMANTIC_IDENTITY_BYTES] = read_fixed(source, offset)?;
    if length == 0 || length > encoded.len() || encoded[length..].iter().any(|byte| *byte != 0) {
        return Err(invalid("repair semantic profile identity is invalid"));
    }
    std::str::from_utf8(&encoded[..length])
        .map(str::to_owned)
        .map_err(|_| invalid("repair semantic profile identity is not UTF-8"))
}

fn write_digest(
    target: &mut [u8; REPAIR_WORKSPACE_CONTRACT_BYTES],
    offset: &mut usize,
    digest: &Digest,
) -> Result<()> {
    let decoded = decode_hex(&digest.value)?;
    let end = offset
        .checked_add(decoded.len())
        .ok_or_else(|| invalid("repair contract digest offset overflows"))?;
    target
        .get_mut(*offset..end)
        .ok_or_else(|| invalid("repair contract digest exceeds envelope"))?
        .copy_from_slice(&decoded);
    *offset = end;
    Ok(())
}

fn read_digest(
    source: &[u8; REPAIR_WORKSPACE_CONTRACT_BYTES],
    offset: &mut usize,
) -> Result<Digest> {
    let end = offset
        .checked_add(32)
        .ok_or_else(|| invalid("repair contract digest offset overflows"))?;
    let raw: [u8; 32] = source
        .get(*offset..end)
        .ok_or_else(|| invalid("repair contract digest is truncated"))?
        .try_into()
        .map_err(|_| invalid("repair contract digest length is invalid"))?;
    *offset = end;
    Ok(Digest::from_blake3_bytes(raw))
}

fn write_u16(
    target: &mut [u8; REPAIR_WORKSPACE_CONTRACT_BYTES],
    offset: &mut usize,
    value: u16,
) -> Result<()> {
    write_fixed(target, offset, &value.to_be_bytes())
}

fn write_u64(
    target: &mut [u8; REPAIR_WORKSPACE_CONTRACT_BYTES],
    offset: &mut usize,
    value: u64,
) -> Result<()> {
    write_fixed(target, offset, &value.to_be_bytes())
}

fn write_fixed(
    target: &mut [u8; REPAIR_WORKSPACE_CONTRACT_BYTES],
    offset: &mut usize,
    value: &[u8],
) -> Result<()> {
    let end = offset
        .checked_add(value.len())
        .ok_or_else(|| invalid("repair contract field offset overflows"))?;
    target
        .get_mut(*offset..end)
        .ok_or_else(|| invalid("repair contract field exceeds envelope"))?
        .copy_from_slice(value);
    *offset = end;
    Ok(())
}

fn read_u16(source: &[u8; REPAIR_WORKSPACE_CONTRACT_BYTES], offset: &mut usize) -> Result<u16> {
    Ok(u16::from_be_bytes(read_fixed(source, offset)?))
}

fn read_u64(source: &[u8; REPAIR_WORKSPACE_CONTRACT_BYTES], offset: &mut usize) -> Result<u64> {
    Ok(u64::from_be_bytes(read_fixed(source, offset)?))
}

fn read_fixed<const N: usize>(
    source: &[u8; REPAIR_WORKSPACE_CONTRACT_BYTES],
    offset: &mut usize,
) -> Result<[u8; N]> {
    let end = offset
        .checked_add(N)
        .ok_or_else(|| invalid("repair contract field offset overflows"))?;
    let value = source
        .get(*offset..end)
        .ok_or_else(|| invalid("repair contract field is truncated"))?
        .try_into()
        .map_err(|_| invalid("repair contract field length is invalid"))?;
    *offset = end;
    Ok(value)
}

fn decode_hex(value: &str) -> Result<[u8; 32]> {
    if value.len() != 64 {
        return Err(invalid("repair contract digest hex length is invalid"));
    }
    let mut decoded = [0_u8; 32];
    for (index, output) in decoded.iter_mut().enumerate() {
        let high = hex_nibble(value.as_bytes()[index * 2])?;
        let low = hex_nibble(value.as_bytes()[index * 2 + 1])?;
        *output = (high << 4) | low;
    }
    Ok(decoded)
}

fn hex_nibble(value: u8) -> Result<u8> {
    match value {
        b'0'..=b'9' => Ok(value - b'0'),
        b'a'..=b'f' => Ok(value - b'a' + 10),
        _ => Err(invalid("repair contract digest hex is invalid")),
    }
}

fn contract_digest(bytes: &[u8]) -> [u8; 32] {
    let mut hasher = blake3::Hasher::new();
    hasher.update(b"cognivium-repair-workspace-contract-v3\0");
    hasher.update(bytes);
    *hasher.finalize().as_bytes()
}

fn map_invalid(value: StableError) -> StableError {
    invalid(format!(
        "repair workspace contract input is invalid: {value}"
    ))
}

fn invalid(message: impl Into<String>) -> StableError {
    StableError::new("REPLICA_REPAIR_CONTRACT_INVALID", message)
}

fn limit(message: impl Into<String>) -> StableError {
    StableError::new("REPLICA_REPAIR_CONTRACT_LIMIT", message)
}

#[cfg(test)]
mod tests {
    use super::*;

    fn contract() -> RepairWorkspaceContract {
        RepairWorkspaceContract::new(
            RepairWorkspaceContractIdentity {
                basis_generation_digest: Digest::blake3(b"basis"),
                logical_plan_digest: Digest::blake3(b"logical"),
                source_generation_digest: Digest::blake3(b"source"),
                execution_digest: Digest::blake3(b"execution"),
                semantic_profile: GenerationRepairSemanticProfile::new(
                    "test-engine-v2",
                    GenerationRepairSemanticLimits {
                        maximum_resident_bytes: 4096,
                        maximum_logical_read_bytes: 8192,
                        maximum_backend_read_bytes: 16_384,
                        maximum_metadata_operations: 32,
                        maximum_elapsed_micros: 1_000,
                    },
                )
                .unwrap(),
            },
            GenerationRepairExecutionLimits::default(),
            GenerationRepairExecutionEnvironment {
                allocation_unit_bytes: 4096,
                maximum_manifest_bytes: 8 * 1024 * 1024,
                maximum_control_bytes: 64 * 1024,
                maximum_io_request_bytes: 8 * 1024 * 1024,
            },
            RepairWorkspaceContractResources {
                resident_bytes: 3 * 1024 * 1024,
                capacity_bytes: 64 * 1024 * 1024,
                plan_document_bytes: 64 * 1024,
                manifest_document_bytes: 128 * 1024,
            },
        )
        .unwrap()
    }

    #[test]
    fn fixed_contract_round_trips_and_binds_every_byte() {
        let expected = contract();
        let bytes = expected.encode().unwrap();
        assert_eq!(bytes.len(), REPAIR_WORKSPACE_CONTRACT_BYTES);
        assert_eq!(RepairWorkspaceContract::decode(&bytes).unwrap(), expected);
        for index in [0, 31, 32, 35, 40, 167, 291, 479, 735, 767] {
            let mut damaged = bytes;
            damaged[index] ^= 1;
            assert!(RepairWorkspaceContract::decode(&damaged).is_err());
        }
    }

    #[test]
    fn fixed_contract_has_an_architecture_stable_digest() {
        let bytes = contract().encode().unwrap();
        assert_eq!(
            Digest::blake3(&bytes).value,
            "ab21937eb417185a78ee32253854c54eafba6eb3e09a8e4adf9bf0013942787e"
        );
    }
}
