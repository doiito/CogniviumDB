use std::ptr;

pub type CogniviumHandle = u64;

pub const ABI_MAJOR: u32 = 1;
pub const ABI_MINOR: u32 = 9;
pub const ABI_VERSION: u32 = (ABI_MAJOR << 16) | ABI_MINOR;
pub const MAX_OPEN_CONFIG_BYTES: usize = 64 * 1024;
pub const MAX_EXECUTE_BYTES: usize = 16 * 1024 * 1024;
pub const MAX_RESULT_BYTES: usize = 64 * 1024 * 1024;
pub const MAX_INFLIGHT_INPUT_BYTES: usize = 256 * 1024 * 1024;
pub const MAX_RETAINED_OUTPUT_BYTES: usize = 512 * 1024 * 1024;
pub const MAX_DATABASE_HANDLES: usize = 4_096;
pub const MAX_RETAINED_OUTPUT_BUFFERS: usize = 65_536;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
#[repr(u32)]
pub enum Status {
    Ok = 0,
    InvalidArgument = 1,
    InvalidHandle = 2,
    InvalidOperation = 3,
    DatabaseError = 4,
    InvalidBuffer = 5,
    InternalError = 6,
    ResourceExhausted = 7,
    Panic = 255,
}

impl Status {
    pub const fn code(self) -> u32 {
        self as u32
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
#[repr(u32)]
pub enum Operation {
    Query = 1,
    Ingest = 2,
    GraphRag = 3,
    VerifyAnswer = 4,
    UpsertResource = 5,
    GetResource = 6,
    DeleteResource = 7,
    SearchResources = 8,
    UpsertMemory = 9,
    ListMemories = 10,
    DeleteMemory = 11,
    Outbox = 12,
    AckOutbox = 13,
    SearchMemories = 14,
    ReapExpiredMemories = 15,
    ReapRetainedArtifacts = 16,
    GetDeletionRecord = 17,
    EstablishDeletionHold = 18,
    ReleaseDeletionHold = 19,
    RecordMemoryFeedback = 20,
    RecordReviewedMemoryFeedback = 21,
    SearchMemoryFeedback = 22,
    GetMemoryFeedback = 23,
    ConsolidateMemory = 24,
    GetMemoryConsolidation = 25,
    AdjudicateMemoryFeedback = 26,
    GetMemoryFeedbackAdjudication = 27,
    SearchMemoryFeedbackAdjudications = 28,
}

impl TryFrom<u32> for Operation {
    type Error = ();

    fn try_from(value: u32) -> Result<Self, Self::Error> {
        match value {
            1 => Ok(Self::Query),
            2 => Ok(Self::Ingest),
            3 => Ok(Self::GraphRag),
            4 => Ok(Self::VerifyAnswer),
            5 => Ok(Self::UpsertResource),
            6 => Ok(Self::GetResource),
            7 => Ok(Self::DeleteResource),
            8 => Ok(Self::SearchResources),
            9 => Ok(Self::UpsertMemory),
            10 => Ok(Self::ListMemories),
            11 => Ok(Self::DeleteMemory),
            12 => Ok(Self::Outbox),
            13 => Ok(Self::AckOutbox),
            14 => Ok(Self::SearchMemories),
            15 => Ok(Self::ReapExpiredMemories),
            16 => Ok(Self::ReapRetainedArtifacts),
            17 => Ok(Self::GetDeletionRecord),
            18 => Ok(Self::EstablishDeletionHold),
            19 => Ok(Self::ReleaseDeletionHold),
            20 => Ok(Self::RecordMemoryFeedback),
            21 => Ok(Self::RecordReviewedMemoryFeedback),
            22 => Ok(Self::SearchMemoryFeedback),
            23 => Ok(Self::GetMemoryFeedback),
            24 => Ok(Self::ConsolidateMemory),
            25 => Ok(Self::GetMemoryConsolidation),
            26 => Ok(Self::AdjudicateMemoryFeedback),
            27 => Ok(Self::GetMemoryFeedbackAdjudication),
            28 => Ok(Self::SearchMemoryFeedbackAdjudications),
            _ => Err(()),
        }
    }
}

#[derive(Debug, Clone, Copy)]
#[repr(C)]
pub struct CogniviumBuffer {
    pub data: *const u8,
    pub len: usize,
    pub allocation_id: u64,
}

impl CogniviumBuffer {
    pub const fn empty() -> Self {
        Self {
            data: ptr::null(),
            len: 0,
            allocation_id: 0,
        }
    }
}

impl Default for CogniviumBuffer {
    fn default() -> Self {
        Self::empty()
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn committed_manifest_matches_rust_constants() {
        let manifest: serde_json::Value =
            serde_json::from_str(include_str!("../../../sdk/contract/c-abi-v1.json")).unwrap();
        assert_eq!(manifest["version_encoding"], ABI_VERSION);
        let operations = &manifest["operations"];
        assert_eq!(
            manifest["statuses"]["resource_exhausted"],
            Status::ResourceExhausted as u32
        );
        assert_eq!(manifest["limits"]["execute_input_bytes"], MAX_EXECUTE_BYTES);
        assert_eq!(manifest["limits"]["execute_result_bytes"], MAX_RESULT_BYTES);
        assert_eq!(manifest["limits"]["database_handles"], MAX_DATABASE_HANDLES);
        assert_eq!(
            manifest["limits"]["retained_output_buffers"],
            MAX_RETAINED_OUTPUT_BUFFERS
        );
        assert_eq!(operations["query"], Operation::Query as u32);
        assert_eq!(operations["ingest"], Operation::Ingest as u32);
        assert_eq!(operations["graph_rag"], Operation::GraphRag as u32);
        assert_eq!(operations["verify_answer"], Operation::VerifyAnswer as u32);
        assert_eq!(
            operations["upsert_resource"],
            Operation::UpsertResource as u32
        );
        assert_eq!(operations["get_resource"], Operation::GetResource as u32);
        assert_eq!(
            operations["delete_resource"],
            Operation::DeleteResource as u32
        );
        assert_eq!(
            operations["search_resources"],
            Operation::SearchResources as u32
        );
        assert_eq!(operations["upsert_memory"], Operation::UpsertMemory as u32);
        assert_eq!(operations["list_memories"], Operation::ListMemories as u32);
        assert_eq!(operations["delete_memory"], Operation::DeleteMemory as u32);
        assert_eq!(operations["outbox"], Operation::Outbox as u32);
        assert_eq!(operations["ack_outbox"], Operation::AckOutbox as u32);
        assert_eq!(
            operations["search_memories"],
            Operation::SearchMemories as u32
        );
        assert_eq!(
            operations["reap_expired_memories"],
            Operation::ReapExpiredMemories as u32
        );
        assert_eq!(
            operations["reap_retained_artifacts"],
            Operation::ReapRetainedArtifacts as u32
        );
        assert_eq!(
            operations["get_deletion_record"],
            Operation::GetDeletionRecord as u32
        );
        assert_eq!(
            operations["establish_deletion_hold"],
            Operation::EstablishDeletionHold as u32
        );
        assert_eq!(
            operations["release_deletion_hold"],
            Operation::ReleaseDeletionHold as u32
        );
        assert_eq!(
            operations["record_memory_feedback"],
            Operation::RecordMemoryFeedback as u32
        );
        assert_eq!(
            operations["record_reviewed_memory_feedback"],
            Operation::RecordReviewedMemoryFeedback as u32
        );
        assert_eq!(
            operations["search_memory_feedback"],
            Operation::SearchMemoryFeedback as u32
        );
        assert_eq!(
            operations["get_memory_feedback"],
            Operation::GetMemoryFeedback as u32
        );
        assert_eq!(
            operations["consolidate_memory"],
            Operation::ConsolidateMemory as u32
        );
        assert_eq!(
            operations["get_memory_consolidation"],
            Operation::GetMemoryConsolidation as u32
        );
        assert_eq!(
            operations["adjudicate_memory_feedback"],
            Operation::AdjudicateMemoryFeedback as u32
        );
        assert_eq!(
            operations["get_memory_feedback_adjudication"],
            Operation::GetMemoryFeedbackAdjudication as u32
        );
        assert_eq!(
            operations["search_memory_feedback_adjudications"],
            Operation::SearchMemoryFeedbackAdjudications as u32
        );
    }
}
