//! Private capabilities introduced by the host and lowered after SQL validation.
pub(super) mod optimize;
mod physical;
pub(crate) use physical::NativeExec;
mod planning;
mod retrieval;
mod temporal;

use crate::{DataFusionError, Result};
use arrow_schema::SchemaRef;
pub(super) use planning::{Planner, bind, retrieval_view};
pub(super) use retrieval::Retrieval;
pub use retrieval::{RankedHits, RetrievalSource};
use temporal::{Grid, schema};
pub use temporal::{IntervalSink, VisibilityDomain, VisibilitySource};

#[derive(Debug, Copy, Clone, Hash, PartialEq, Eq, PartialOrd, Ord)]
enum Operation {
    VisibleCounts(Grid),
    Cardinality(Grid),
    Retrieve(View, Option<usize>),
}

#[derive(Debug, Copy, Clone, Hash, PartialEq, Eq, PartialOrd, Ord)]
pub(super) enum View {
    Hits,
    Evidence,
}

impl View {
    const BOTH: [Self; 2] = [Self::Hits, Self::Evidence];

    pub(super) fn table(self) -> &'static str {
        match self {
            Self::Hits => "retrieval_hits",
            Self::Evidence => "claim_evidence",
        }
    }
    pub(super) fn key(self) -> &'static str {
        match self {
            Self::Hits => "id",
            Self::Evidence => "claim_id",
        }
    }
}

impl Operation {
    fn name(self) -> &'static str {
        match self {
            Self::Cardinality(_) => "VisibleCardinality",
            Self::VisibleCounts(_) => "VisibleCounts",
            Self::Retrieve(View::Hits, _) => "RetrievalHits",
            Self::Retrieve(View::Evidence, _) => "ClaimEvidence",
        }
    }

    fn describe(self, f: &mut std::fmt::Formatter<'_>, suffix: &str) -> std::fmt::Result {
        write!(f, "{}{suffix}", self.name())?;
        if let Self::Retrieve(_, Some(n)) = self {
            write!(f, " prefix={n}")?;
        }
        if let Self::VisibleCounts(grid) | Self::Cardinality(grid) = self {
            write!(f, " domain={:?} points={}", grid.domain, grid.points)?;
        }
        Ok(())
    }
}
