//! Private in-memory proof of the original promotion predecessor comparison.
//! Not a persistent format or a replacement for identity/status validation.
use cognivium_common::{Deadline, SharedMemoryBudget};
use serde_json::Value;

use crate::error::{Error, Result};
use crate::model::{
    ArtifactEvidenceRef, EvidenceInput, GateViolation, Observation, ObservationInput, TypedValue,
};

mod json_number;
mod workspace;
use workspace::Workspace;

#[derive(Debug, Clone, Copy)]
pub(in crate::engine) struct PromotionEquality {
    digest: [u8; 32],
    reflexive: bool,
}

impl PromotionEquality {
    pub(in crate::engine) fn capture(
        observation: &Observation,
        memory: &SharedMemoryBudget,
        deadline: Option<Deadline>,
    ) -> Result<Self> {
        check(deadline)?;
        let _fixed = memory
            .reserve(std::mem::size_of::<Encoder<'_>>() + json_number::FIXED_WORKSPACE)
            .map_err(|_| memory_error())?;
        let mut encoder = Encoder {
            hash: blake3::Hasher::new_derive_key("CogniviumDB/private/promotion-equality/v1"),
            stack: Workspace::new(),
            memory,
            deadline,
            reflexive: true,
            lexical_json_numbers: json_number::uses_lexical_equality(),
        };
        // Explicitly name excluded fields so model additions cannot be missed.
        let Observation {
            id: _,
            tenant_id: _,
            idempotency_key: _,
            status: _,
            input,
            violations,
            created_at,
            commit_seq: _,
            artifact_ref,
            quarantine: _,
        } = observation;
        encoder.input(input)?;
        encoder.length(violations.len())?;
        for violation in violations {
            let GateViolation {
                rule_id,
                rule_version,
                reason_code,
                message,
            } = violation;
            encoder.text(1, rule_id)?;
            encoder.hash.update(&rule_version.to_le_bytes());
            encoder.text(2, reason_code)?;
            encoder.text(3, message)?;
        }
        encoder.hash.update(&created_at.to_le_bytes());
        encoder.tag(u8::from(artifact_ref.is_some()));
        if let Some(ArtifactEvidenceRef {
            artifact_id,
            artifact_version,
            artifact_system_from,
        }) = artifact_ref
        {
            encoder.text(4, artifact_id)?;
            encoder.hash.update(&artifact_version.to_le_bytes());
            encoder.hash.update(&artifact_system_from.to_le_bytes());
        }
        check(deadline)?;
        Ok(Self {
            digest: *encoder.hash.finalize().as_bytes(),
            reflexive: encoder.reflexive,
        })
    }

    pub(in crate::engine) fn agrees(self, other: Self) -> bool {
        self.reflexive && other.reflexive && self.digest == other.digest
    }
}

enum Frame<'a> {
    Value(&'a Value),
    Key(&'a str),
}

struct Encoder<'a> {
    hash: blake3::Hasher,
    stack: Workspace<Frame<'a>>,
    memory: &'a SharedMemoryBudget,
    deadline: Option<Deadline>,
    reflexive: bool,
    lexical_json_numbers: bool,
}

impl<'a> Encoder<'a> {
    fn tag(&mut self, tag: u8) {
        self.hash.update(&[tag]);
    }

    fn length(&mut self, length: usize) -> Result<()> {
        self.hash
            .update(&u64::try_from(length).map_err(|_| overflow())?.to_le_bytes());
        Ok(())
    }

    fn text(&mut self, tag: u8, value: &str) -> Result<()> {
        self.tag(tag);
        self.length(value.len())?;
        for chunk in value.as_bytes().chunks(64 * 1024) {
            check(self.deadline)?;
            self.hash.update(chunk);
        }
        check(self.deadline)
    }

    fn float32(&mut self, value: f32) -> Result<()> {
        check(self.deadline)?;
        self.reflexive &= !value.is_nan();
        self.hash
            .update(&(if value == 0.0 { 0 } else { value.to_bits() }).to_le_bytes());
        Ok(())
    }

    fn float64(&mut self, value: f64) -> Result<()> {
        check(self.deadline)?;
        self.reflexive &= !value.is_nan();
        self.hash
            .update(&(if value == 0.0 { 0 } else { value.to_bits() }).to_le_bytes());
        Ok(())
    }

    fn input(&mut self, input: &'a ObservationInput) -> Result<()> {
        let ObservationInput {
            subject,
            predicate,
            object,
            valid_from,
            valid_to,
            confidence,
            evidence,
            text,
            embedding,
            context_hash,
            attributes,
        } = input;
        self.text(10, subject)?;
        self.text(11, predicate)?;
        match object {
            TypedValue::String(value) => self.text(12, value)?,
            TypedValue::Resource(value) => self.text(13, value)?,
            TypedValue::Integer(value) => {
                self.tag(14);
                self.hash.update(&value.to_le_bytes());
            }
            TypedValue::Float(value) => {
                self.tag(15);
                self.float64(*value)?;
            }
            TypedValue::Boolean(value) => {
                self.tag(16);
                self.tag(u8::from(*value));
            }
            TypedValue::Json(value) => {
                self.tag(17);
                self.json(value)?;
            }
        }
        self.hash.update(&valid_from.to_le_bytes());
        self.tag(u8::from(valid_to.is_some()));
        if let Some(value) = valid_to {
            self.hash.update(&value.to_le_bytes());
        }
        self.float32(*confidence)?;
        let EvidenceInput {
            artifact_id,
            artifact_uri,
            content_hash,
            locator,
            trust,
        } = evidence;
        self.optional_text(18, artifact_id.as_deref())?;
        self.text(19, artifact_uri)?;
        self.text(20, content_hash)?;
        self.text(21, locator)?;
        self.float32(*trust)?;
        self.text(22, text)?;
        self.length(embedding.len())?;
        for value in embedding {
            self.float32(*value)?;
        }
        self.optional_text(23, context_hash.as_deref())?;
        self.length(attributes.len())?;
        for (key, value) in attributes {
            self.text(24, key)?;
            self.json(value)?;
        }
        Ok(())
    }

    fn optional_text(&mut self, tag: u8, value: Option<&str>) -> Result<()> {
        self.tag(tag);
        self.tag(u8::from(value.is_some()));
        if let Some(value) = value {
            self.text(25, value)?;
        }
        Ok(())
    }

    fn push(&mut self, frame: Frame<'a>) -> Result<()> {
        check(self.deadline)?;
        self.stack.push(frame, self.memory)
    }

    fn json(&mut self, value: &'a Value) -> Result<()> {
        self.push(Frame::Value(value))?;
        while let Some(frame) = self.stack.pop() {
            check(self.deadline)?;
            match frame {
                Frame::Key(key) => self.text(30, key)?,
                Frame::Value(Value::Null) => self.tag(31),
                Frame::Value(Value::Bool(value)) => {
                    self.tag(32);
                    self.tag(u8::from(*value));
                }
                Frame::Value(Value::String(value)) => self.text(33, value)?,
                Frame::Value(Value::Number(value)) => {
                    if self.lexical_json_numbers {
                        self.tag(39);
                        json_number::encode_lexical(&mut self.hash, value, self.deadline)?;
                    } else if let Some(value) = value.as_u64() {
                        self.tag(34);
                        self.hash.update(&value.to_le_bytes());
                    } else if let Some(value) = value.as_i64() {
                        self.tag(35);
                        self.hash.update(&value.to_le_bytes());
                    } else if let Some(value) = value.as_f64() {
                        self.tag(36);
                        self.float64(value)?;
                    } else {
                        return Err(Error::Corruption {
                            offset: 0,
                            reason: "unsupported JSON number equality representation".into(),
                        });
                    }
                }
                Frame::Value(Value::Array(values)) => {
                    self.tag(37);
                    self.length(values.len())?;
                    self.stack.reserve(values.len(), self.memory)?;
                    for value in values.iter().rev() {
                        self.push(Frame::Value(value))?;
                    }
                }
                Frame::Value(Value::Object(values)) => {
                    self.object(values.iter().map(|(key, value)| (key.as_str(), value)))?;
                }
            }
        }
        Ok(())
    }

    fn object(
        &mut self,
        values: impl Clone + DoubleEndedIterator<Item = (&'a str, &'a Value)> + ExactSizeIterator,
    ) -> Result<()> {
        self.tag(38);
        self.length(values.len())?;
        let entries = values.len().checked_mul(2).ok_or_else(overflow)?;
        self.stack.reserve(entries, self.memory)?;
        let mut previous = None;
        let mut sorted = true;
        for (key, _) in values.clone() {
            check(self.deadline)?;
            if previous.is_some_and(|prior| prior > key) {
                sorted = false;
                break;
            }
            previous = Some(key);
        }
        if sorted {
            for (key, value) in values.rev() {
                self.push(Frame::Value(value))?;
                self.push(Frame::Key(key))?;
            }
        } else {
            let mut ordered = Workspace::new();
            ordered.reserve(values.len(), self.memory)?;
            for (key, value) in values {
                check(self.deadline)?;
                ordered.push((key, value), self.memory)?;
            }
            ordered.as_mut_slice().sort_unstable_by(|a, b| a.0.cmp(b.0));
            check(self.deadline)?;
            for &(key, value) in ordered.iter().rev() {
                self.push(Frame::Value(value))?;
                self.push(Frame::Key(key))?;
            }
        }
        Ok(())
    }
}

fn check(deadline: Option<Deadline>) -> Result<()> {
    deadline
        .map(Deadline::check)
        .transpose()
        .map(|_| ())
        .map_err(|_| Error::DeadlineExceeded)
}

fn memory_error() -> Error {
    Error::Backpressure {
        code: "OBSERVATION_EQUALITY_MEMORY".into(),
        message: "promotion equality workspace memory is unavailable".into(),
    }
}

fn overflow() -> Error {
    Error::InvalidInput("promotion equality workspace size overflows".into())
}

#[cfg(test)]
mod tests;
