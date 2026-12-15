//! Append-only compatibility view. Each log establishes order from the actual
//! embedded event sequences, including during replay of older record formats.
use super::{AuditEvent, OutboxEvent};
use std::ops::Deref;

pub(crate) trait Sequenced {
    fn sequence(&self) -> u64;
}

impl Sequenced for AuditEvent {
    fn sequence(&self) -> u64 {
        self.commit_seq
    }
}

impl Sequenced for OutboxEvent {
    fn sequence(&self) -> u64 {
        self.commit_seq
    }
}

#[derive(Debug)]
#[cfg_attr(test, derive(serde::Serialize), serde(transparent))]
pub(crate) struct DeliveryLog<T> {
    events: Vec<T>,
    #[cfg_attr(test, serde(skip))]
    ordered: bool,
}

impl<T> Default for DeliveryLog<T> {
    fn default() -> Self {
        Self {
            events: Vec::new(),
            ordered: true,
        }
    }
}

impl<T> Deref for DeliveryLog<T> {
    type Target = [T];

    fn deref(&self) -> &Self::Target {
        &self.events
    }
}

impl<T: Sequenced> DeliveryLog<T> {
    pub(super) fn push(&mut self, event: T) {
        if self.ordered
            && let Some(last) = self.events.last()
        {
            self.ordered = last.sequence() <= event.sequence();
        }
        self.events.push(event);
    }

    pub(super) fn is_ordered(&self) -> bool {
        self.ordered
    }

    /// Return a superset of events after the cursor. Callers retain their
    /// original tenant, sequence and group checks even on the fallback path.
    pub(super) fn candidate_suffix(&self, after: u64) -> &[T] {
        if !self.ordered || self.events.is_empty() || self.events[0].sequence() > after {
            return &self.events;
        }
        if self.events[self.events.len() - 1].sequence() <= after {
            return &[];
        }
        let start = self
            .events
            .partition_point(|event| event.sequence() <= after);
        &self.events[start..]
    }
}

#[cfg(test)]
mod tests;
