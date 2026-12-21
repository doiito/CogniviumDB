//! Bounded SQL egress. Serialize borrowed Arrow cells twice (size, then
//! write) instead of building a second set of JSON rows in memory.
use super::*;
use arrow_array::{
    Array, BooleanArray, Float32Array, Float64Array, Int8Array, Int16Array, Int32Array, Int64Array,
    LargeStringArray, StringArray, StringViewArray, UInt8Array, UInt16Array, UInt32Array,
    UInt64Array,
};
use serde::ser::{Error as _, SerializeSeq, Serializer};

#[derive(Serialize)]
struct Payload<'a> {
    snapshot_seq: u64,
    valid_time: i64,
    #[serde(skip_serializing_if = "Option::is_none")]
    retrieval: Option<&'a SqlRetrievalInfo>,
    columns: Vec<&'a str>,
    rows: Rows<'a>,
}

struct Rows<'a>(&'a [RecordBatch]);
struct Row<'a>(&'a RecordBatch, usize);
struct Cell<'a>(&'a dyn Array, usize);

impl Serialize for Rows<'_> {
    fn serialize<S: Serializer>(&self, s: S) -> std::result::Result<S::Ok, S::Error> {
        let mut out = s.serialize_seq(Some(self.0.iter().map(RecordBatch::num_rows).sum()))?;
        for batch in self.0 {
            for i in 0..batch.num_rows() {
                out.serialize_element(&Row(batch, i))?;
            }
        }
        out.end()
    }
}
impl Serialize for Row<'_> {
    fn serialize<S: Serializer>(&self, s: S) -> std::result::Result<S::Ok, S::Error> {
        let mut out = s.serialize_seq(Some(self.0.num_columns()))?;
        for column in self.0.columns() {
            out.serialize_element(&Cell(column.as_ref(), self.1))?;
        }
        out.end()
    }
}

impl Serialize for Cell<'_> {
    fn serialize<S: Serializer>(&self, s: S) -> std::result::Result<S::Ok, S::Error> {
        let Self(array, i) = *self;
        if array.is_null(i) {
            return s.serialize_none();
        }
        macro_rules! value {
            ($ty:ty) => {
                array
                    .as_any()
                    .downcast_ref::<$ty>()
                    .ok_or_else(|| S::Error::custom("SQL array type mismatch"))?
                    .value(i)
            };
        }
        match array.data_type() {
            DataType::Boolean => s.serialize_bool(value!(BooleanArray)),
            DataType::Int8 => s.serialize_i8(value!(Int8Array)),
            DataType::Int16 => s.serialize_i16(value!(Int16Array)),
            DataType::Int32 => s.serialize_i32(value!(Int32Array)),
            DataType::Int64 => s.serialize_i64(value!(Int64Array)),
            DataType::UInt8 => s.serialize_u8(value!(UInt8Array)),
            DataType::UInt16 => s.serialize_u16(value!(UInt16Array)),
            DataType::UInt32 => s.serialize_u32(value!(UInt32Array)),
            DataType::UInt64 => s.serialize_u64(value!(UInt64Array)),
            DataType::Float32 | DataType::Float64 => {
                let v = if array.data_type() == &DataType::Float32 {
                    f64::from(value!(Float32Array))
                } else {
                    value!(Float64Array)
                };
                if !v.is_finite() {
                    return Err(S::Error::custom("nonfinite SQL output"));
                }
                s.serialize_f64(v)
            }
            DataType::Utf8 => s.serialize_str(value!(StringArray)),
            DataType::LargeUtf8 => s.serialize_str(value!(LargeStringArray)),
            DataType::Utf8View => s.serialize_str(value!(StringViewArray)),
            _ => Err(S::Error::custom("unsupported SQL output type")),
        }
    }
}

pub(crate) struct SqlWire {
    bytes: bytes::Bytes,
    deadline: Deadline,
    witness: Option<Arc<AuthorizedQueryPageWitness>>,
}

impl AuthorizedPointWire for SqlWire {
    fn verify(&self, db: &Database) -> Result<()> {
        self.deadline.check().map_err(|_| Error::DeadlineExceeded)?;
        if let Some(witness) = &self.witness {
            witness.verify(db)?;
        }
        Ok(())
    }
    fn encoded(&self) -> &[u8] {
        &self.bytes
    }
}

impl Database {
    pub(crate) fn encode_sql(
        &self,
        result: SqlResponse,
        deadline: Deadline,
        witness: Option<Arc<AuthorizedQueryPageWitness>>,
    ) -> Result<SqlWire> {
        if let Some(w) = &witness {
            w.verify(self)?;
        }
        let payload = Payload {
            snapshot_seq: result.snapshot_seq,
            valid_time: result.valid_time,
            retrieval: result.retrieval.as_ref(),
            columns: result
                .schema()
                .fields()
                .iter()
                .map(|f| f.name().as_str())
                .collect(),
            rows: Rows(result.batches()),
        };
        let bytes = self
            .query_wire_memory
            .encode_bounded(&payload, 4 << 20, deadline)
            .map_err(|e| match e {
                Error::Serialization(_) => {
                    Error::InvalidInput("unsupported SQL response type".into())
                }
                _ => e,
            })?;
        let wire = SqlWire {
            bytes,
            deadline,
            witness,
        };
        wire.verify(self)?;
        Ok(wire)
    }
}
