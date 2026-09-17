use clap::{Args, ValueEnum};
use cognivium_integrity_tree::{AlgorithmKey, TreeConfiguration, TreeLimits};
use cognivium_replication_local::GenerationIntegrityPolicy;
use cogniviumdb::{DatabaseConfig, ReplicationGenerationConfig, ReplicationGenerationFormat};

#[derive(Debug, Clone, Copy, PartialEq, Eq, ValueEnum)]
pub(crate) enum GenerationFormatOption {
    V1,
    FlatV2,
    MerkleV1,
}

#[derive(Debug, Clone, Args)]
pub(crate) struct GenerationOptions {
    /// Immutable replica generation format. V2 is opt-in until platform gates pass.
    #[arg(
        long = "generation-format",
        env = "COGNIVIUM_GENERATION_FORMAT",
        value_enum,
        default_value = "v1"
    )]
    pub(crate) format: GenerationFormatOption,
    /// Parent-accounted hard memory limit for generation integrity work.
    #[arg(
        long = "generation-memory-bytes",
        env = "COGNIVIUM_GENERATION_MEMORY_BYTES",
        default_value_t = 128_usize * 1024 * 1024
    )]
    pub(crate) memory_bytes: usize,
    /// Merkle leaf size; must be a supported power of two.
    #[arg(
        long = "generation-merkle-leaf-bytes",
        env = "COGNIVIUM_GENERATION_MERKLE_LEAF_BYTES",
        default_value_t = 1024_u32 * 1024
    )]
    pub(crate) merkle_leaf_bytes: u32,
    /// Minimum payload length selected for Merkle protection.
    #[arg(
        long = "generation-merkle-minimum-payload-bytes",
        env = "COGNIVIUM_GENERATION_MERKLE_MINIMUM_PAYLOAD_BYTES",
        default_value_t = 8_u64 * 1024 * 1024
    )]
    pub(crate) merkle_minimum_payload_bytes: u64,
    /// Maximum sum of sidecars admitted for one generation build.
    #[arg(
        long = "generation-merkle-total-sidecar-bytes",
        env = "COGNIVIUM_GENERATION_MERKLE_TOTAL_SIDECAR_BYTES",
        default_value_t = 64_u64 * 1024 * 1024
    )]
    pub(crate) merkle_total_sidecar_bytes: u64,
    /// Maximum payload bytes accepted by one integrity tree.
    #[arg(
        long = "generation-tree-maximum-payload-bytes",
        env = "COGNIVIUM_GENERATION_TREE_MAXIMUM_PAYLOAD_BYTES",
        default_value_t = 256_u64 * 1024 * 1024 * 1024 * 1024
    )]
    pub(crate) tree_maximum_payload_bytes: u64,
    /// Maximum sidecar bytes accepted for one integrity tree.
    #[arg(
        long = "generation-tree-maximum-sidecar-bytes",
        env = "COGNIVIUM_GENERATION_TREE_MAXIMUM_SIDECAR_BYTES",
        default_value_t = 64_u64 * 1024 * 1024
    )]
    pub(crate) tree_maximum_sidecar_bytes: u64,
    /// Maximum resident bytes accepted by one integrity-tree plan.
    #[arg(
        long = "generation-tree-maximum-resident-bytes",
        env = "COGNIVIUM_GENERATION_TREE_MAXIMUM_RESIDENT_BYTES",
        default_value_t = 128_usize * 1024 * 1024
    )]
    pub(crate) tree_maximum_resident_bytes: usize,
}

impl GenerationOptions {
    pub(crate) fn apply(&self, config: &mut DatabaseConfig) {
        let format = match self.format {
            GenerationFormatOption::V1 => ReplicationGenerationFormat::V1,
            GenerationFormatOption::FlatV2 => {
                ReplicationGenerationFormat::V2(GenerationIntegrityPolicy::flat_v2())
            }
            GenerationFormatOption::MerkleV1 => {
                ReplicationGenerationFormat::V2(GenerationIntegrityPolicy::MerkleV1 {
                    configuration: TreeConfiguration {
                        algorithm: AlgorithmKey::blake3_binary_v1(),
                        leaf_bytes: self.merkle_leaf_bytes,
                        algorithm_config: Vec::new(),
                    },
                    minimum_payload_bytes: self.merkle_minimum_payload_bytes,
                    maximum_total_sidecar_bytes: self.merkle_total_sidecar_bytes,
                })
            }
        };
        config.replication_generation = ReplicationGenerationConfig {
            format,
            memory_hard_bytes: self.memory_bytes,
            tree_limits: TreeLimits {
                maximum_payload_bytes: self.tree_maximum_payload_bytes,
                maximum_sidecar_bytes: self.tree_maximum_sidecar_bytes,
                maximum_resident_bytes: self.tree_maximum_resident_bytes,
            },
        };
    }
}
