//! Original record and optional authoritative predecessor ownership.
use super::*;
use cognivium_common::MemoryReservation;

pub(in crate::engine) struct KnowledgeRecordOwnership {
    predecessor: Option<OwnedPredecessor>,
    _planning: MemoryReservation,
}

struct OwnedPredecessor {
    observation: Observation,
    _decoder: MemoryReservation,
}

impl KnowledgeRecordOwnership {
    pub(super) fn ingest(planning: MemoryReservation) -> Self {
        Self {
            predecessor: None,
            _planning: planning,
        }
    }

    pub(super) fn promotion(
        observation: Observation,
        decoder: MemoryReservation,
        planning: MemoryReservation,
    ) -> Self {
        Self {
            predecessor: Some(OwnedPredecessor {
                observation,
                _decoder: decoder,
            }),
            _planning: planning,
        }
    }

    pub(in crate::engine) fn predecessor(&self) -> Option<&Observation> {
        self.predecessor.as_ref().map(|value| &value.observation)
    }

    #[cfg(test)]
    pub(super) fn bytes(&self) -> usize {
        self._planning.bytes()
            + self
                .predecessor
                .as_ref()
                .map_or(0, |value| value._decoder.bytes())
    }
}
