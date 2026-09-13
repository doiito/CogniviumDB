use super::*;

#[derive(Debug, Default)]
pub(crate) struct KnowledgeState {
    pub observations: HashMap<String, Observation>,
    pub claims: HashMap<String, Claim>,
    pub claim_versions: Vec<Claim>,
    pub evidence: HashMap<String, Evidence>,
    pub idempotency: HashMap<(String, String), IngestResponse>,
    pub management_idempotency: HashMap<(String, String), ManagementResponse>,
}
