use super::*;

/// Retains the exact governed query authority for a streaming page session.
pub(crate) struct AuthorizedQueryPageWitness {
    witness: Arc<Witness>,
}

impl AuthorizedQueryPageWitness {
    pub(crate) fn verify(&self, database: &Database) -> Result<()> {
        scoped(&self.witness.io, || self.witness.verify(database))
    }
}

impl SecurityQueryContext {
    pub(crate) fn capture_query_page_witness(&self) -> AuthorizedQueryPageWitness {
        AuthorizedQueryPageWitness {
            witness: Arc::clone(&self.witness),
        }
    }
}

/// An owned query result whose rows remain usable only while the original
/// identity, policy, security floor, source and database witness remain live.
#[must_use]
pub struct AuthorizedQueryResponse {
    pub(super) response: QueryResponse,
    pub(super) witness: Arc<Witness>,
}

impl AuthorizedQueryResponse {
    pub fn value<'a>(&'a self, database: &Database) -> Result<&'a QueryResponse> {
        scoped(&self.witness.io, || self.witness.verify(database))?;
        Ok(&self.response)
    }
}

impl std::fmt::Debug for AuthorizedQueryResponse {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        formatter
            .debug_struct("AuthorizedQueryResponse")
            .finish_non_exhaustive()
    }
}
