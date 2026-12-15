use std::cmp::Ordering;
use std::collections::BTreeSet;

use cognivium_common::{Result, StableError};

pub const MAX_TYPED_FIELDS: usize = 256;
pub const MAX_TYPED_FIELD_NAME_BYTES: usize = 4_096;
pub const MAX_TYPED_TYPE_URL_BYTES: usize = 4_096;
pub(crate) const MAX_TYPED_PROJECTED_ROW_BYTES: usize = 64 * 1024 * 1024;
pub(crate) const MAX_TYPED_PROJECTOR_SCRATCH_BYTES: usize = 64 * 1024 * 1024;
pub(crate) const MAX_TYPED_VALUE_BYTES: usize = 16 * 1024 * 1024;

#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub struct TypedProjectorKey {
    pub id: u32,
    pub version: u16,
}

impl TypedProjectorKey {
    pub const fn new(id: u32, version: u16) -> Self {
        Self { id, version }
    }

    pub(crate) fn validate(self) -> Result<()> {
        if self.id == 0 || self.version == 0 {
            return Err(invalid("typed projector ID and version must be non-zero"));
        }
        Ok(())
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash)]
#[repr(u8)]
pub enum TypedValueKind {
    Boolean = 1,
    SignedInteger = 2,
    FiniteFloat = 3,
    TimestampMillis = 4,
    Utf8String = 5,
    ResourceReference = 6,
    UnsignedInteger = 7,
}

impl TypedValueKind {
    pub(crate) fn from_tag(tag: u8) -> Result<Self> {
        match tag {
            1 => Ok(Self::Boolean),
            2 => Ok(Self::SignedInteger),
            3 => Ok(Self::FiniteFloat),
            4 => Ok(Self::TimestampMillis),
            5 => Ok(Self::Utf8String),
            6 => Ok(Self::ResourceReference),
            7 => Ok(Self::UnsignedInteger),
            _ => Err(corrupt("typed column value kind is unsupported")),
        }
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub struct FiniteF64(u64);

impl FiniteF64 {
    pub fn new(value: f64) -> Result<Self> {
        if !value.is_finite() {
            return Err(invalid("typed floating value must be finite"));
        }
        Ok(Self(value.to_bits()))
    }

    pub const fn bits(self) -> u64 {
        self.0
    }

    pub fn get(self) -> f64 {
        f64::from_bits(self.0)
    }

    pub(crate) const fn ordered_bits(self) -> u64 {
        if self.0 & (1_u64 << 63) != 0 {
            !self.0
        } else {
            self.0 ^ (1_u64 << 63)
        }
    }

    pub(crate) const fn from_ordered_bits(bits: u64) -> Self {
        if bits & (1_u64 << 63) != 0 {
            Self(bits ^ (1_u64 << 63))
        } else {
            Self(!bits)
        }
    }
}

impl Ord for FiniteF64 {
    fn cmp(&self, other: &Self) -> Ordering {
        self.ordered_bits().cmp(&other.ordered_bits())
    }
}

impl PartialOrd for FiniteF64 {
    fn partial_cmp(&self, other: &Self) -> Option<Ordering> {
        Some(self.cmp(other))
    }
}

#[derive(Debug, Clone, PartialEq, Eq, PartialOrd, Ord)]
pub enum TypedColumnValue {
    Boolean(bool),
    SignedInteger(i64),
    FiniteFloat(FiniteF64),
    TimestampMillis(i64),
    Utf8String(String),
    ResourceReference(String),
    UnsignedInteger(u64),
}

impl TypedColumnValue {
    pub const fn kind(&self) -> TypedValueKind {
        match self {
            Self::Boolean(_) => TypedValueKind::Boolean,
            Self::SignedInteger(_) => TypedValueKind::SignedInteger,
            Self::FiniteFloat(_) => TypedValueKind::FiniteFloat,
            Self::TimestampMillis(_) => TypedValueKind::TimestampMillis,
            Self::Utf8String(_) => TypedValueKind::Utf8String,
            Self::ResourceReference(_) => TypedValueKind::ResourceReference,
            Self::UnsignedInteger(_) => TypedValueKind::UnsignedInteger,
        }
    }

    pub fn value_bytes(&self) -> usize {
        match self {
            Self::Utf8String(value) | Self::ResourceReference(value) => value.len(),
            Self::Boolean(_) => 1,
            Self::SignedInteger(_)
            | Self::FiniteFloat(_)
            | Self::TimestampMillis(_)
            | Self::UnsignedInteger(_) => 8,
        }
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct TypedField {
    pub field_id: u32,
    pub name: String,
    pub kind: TypedValueKind,
    pub nullable: bool,
    pub max_value_bytes: usize,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct TypedProjectionSchema {
    pub schema_id: u32,
    pub version: u16,
    pub generation: u64,
    pub projector: TypedProjectorKey,
    pub type_url: String,
    pub source_schema_min: u32,
    pub source_schema_max: u32,
    pub fields: Vec<TypedField>,
    digest: [u8; 32],
}

impl TypedProjectionSchema {
    #[allow(clippy::too_many_arguments)]
    pub fn new(
        schema_id: u32,
        version: u16,
        generation: u64,
        projector: TypedProjectorKey,
        type_url: impl Into<String>,
        source_schema_min: u32,
        source_schema_max: u32,
        fields: Vec<TypedField>,
    ) -> Result<Self> {
        let mut value = Self {
            schema_id,
            version,
            generation,
            projector,
            type_url: type_url.into(),
            source_schema_min,
            source_schema_max,
            fields,
            digest: [0; 32],
        };
        value.validate()?;
        value.digest = value.compute_digest();
        Ok(value)
    }

    pub const fn digest(&self) -> [u8; 32] {
        self.digest
    }

    pub fn accepts(&self, type_url: &str, source_schema: u32) -> bool {
        self.type_url == type_url
            && (self.source_schema_min..=self.source_schema_max).contains(&source_schema)
    }

    fn validate(&self) -> Result<()> {
        self.projector.validate()?;
        if self.schema_id == 0
            || self.version == 0
            || self.generation == 0
            || self.type_url.trim().is_empty()
            || self.type_url.len() > MAX_TYPED_TYPE_URL_BYTES
            || self.source_schema_min == 0
            || self.source_schema_min > self.source_schema_max
            || self.fields.is_empty()
            || self.fields.len() > MAX_TYPED_FIELDS
        {
            return Err(invalid(
                "typed projection schema identity or bounds are invalid",
            ));
        }
        let mut previous = 0_u32;
        let mut names = BTreeSet::new();
        let mut maximum_row_bytes = 0_usize;
        for field in &self.fields {
            if field.field_id == 0
                || field.field_id <= previous
                || field.name.trim().is_empty()
                || field.name.len() > MAX_TYPED_FIELD_NAME_BYTES
                || field.max_value_bytes == 0
                || field.max_value_bytes > MAX_TYPED_VALUE_BYTES
                || !names.insert(field.name.as_str())
            {
                return Err(invalid(
                    "typed fields must have ordered unique IDs, unique names and valid bounds",
                ));
            }
            maximum_row_bytes = maximum_row_bytes
                .checked_add(field.max_value_bytes)
                .ok_or_else(|| invalid("typed projected row byte bound overflows"))?;
            previous = field.field_id;
        }
        if maximum_row_bytes > MAX_TYPED_PROJECTED_ROW_BYTES {
            return Err(invalid(
                "typed projected row byte bound exceeds its hard limit",
            ));
        }
        Ok(())
    }

    pub(super) fn validate_registration(&self) -> Result<()> {
        // Public fields may have changed since construction. Once registered,
        // the schema is shared immutably by the identity and source indexes.
        self.validate()?;
        if self.compute_digest() != self.digest {
            return Err(invalid(
                "typed projection schema changed after construction",
            ));
        }
        Ok(())
    }

    fn compute_digest(&self) -> [u8; 32] {
        let mut hasher = blake3::Hasher::new();
        hasher.update(b"cognivium.typed-projection-schema.v1\0");
        hasher.update(&self.schema_id.to_le_bytes());
        hasher.update(&self.version.to_le_bytes());
        hasher.update(&self.generation.to_le_bytes());
        hasher.update(&self.projector.id.to_le_bytes());
        hasher.update(&self.projector.version.to_le_bytes());
        hash_string(&mut hasher, &self.type_url);
        hasher.update(&self.source_schema_min.to_le_bytes());
        hasher.update(&self.source_schema_max.to_le_bytes());
        hasher.update(&(self.fields.len() as u32).to_le_bytes());
        for field in &self.fields {
            hasher.update(&field.field_id.to_le_bytes());
            hash_string(&mut hasher, &field.name);
            hasher.update(&[field.kind as u8, u8::from(field.nullable)]);
            hasher.update(&(field.max_value_bytes as u64).to_le_bytes());
        }
        *hasher.finalize().as_bytes()
    }
}

fn hash_string(hasher: &mut blake3::Hasher, value: &str) {
    hasher.update(&(value.len() as u64).to_le_bytes());
    hasher.update(value.as_bytes());
}

#[derive(Debug, Clone, Copy)]
pub struct TypedProjectionSource<'a> {
    pub type_url: &'a str,
    pub schema_version: u32,
    pub payload: &'a [u8],
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ProjectedTypedRow {
    pub schema_digest: [u8; 32],
    pub values: Vec<Option<TypedColumnValue>>,
}

pub trait TypedColumnProjector: std::fmt::Debug + Send + Sync {
    fn key(&self) -> TypedProjectorKey;

    /// Declares the maximum transient heap used by one `project` call. Calls
    /// are serial; returned values are accounted separately by the registry.
    fn scratch_memory_bound(
        &self,
        source: TypedProjectionSource<'_>,
        _: &TypedProjectionSchema,
    ) -> Result<usize> {
        source
            .payload
            .len()
            .checked_mul(8)
            .and_then(|bytes| bytes.checked_add(64 * 1024))
            .ok_or_else(|| invalid("typed projector scratch bound overflows"))
    }

    /// Values must be emitted in the schema field order. The registry validates
    /// type, nullability and byte limits before returning them to an encoder.
    fn project(
        &self,
        source: TypedProjectionSource<'_>,
        schema: &TypedProjectionSchema,
        output: &mut Vec<Option<TypedColumnValue>>,
    ) -> Result<()>;
}

pub(crate) fn invalid(message: impl Into<String>) -> StableError {
    StableError::new("INVALID_TYPED_PROJECTION", message)
}

pub(crate) fn corrupt(message: impl Into<String>) -> StableError {
    StableError::new("TYPED_COLUMN_CORRUPT", message)
}

#[cfg(test)]
mod tests {
    use super::*;

    fn field(id: u32, name: &str) -> TypedField {
        TypedField {
            field_id: id,
            name: name.into(),
            kind: TypedValueKind::Utf8String,
            nullable: true,
            max_value_bytes: 32,
        }
    }

    #[test]
    fn schema_rejects_duplicate_names_even_when_ids_are_distinct() {
        let error = TypedProjectionSchema::new(
            1,
            1,
            1,
            TypedProjectorKey::new(1, 1),
            "typed.test",
            1,
            1,
            vec![field(1, "same"), field(2, "same")],
        )
        .unwrap_err();
        assert_eq!(error.code, "INVALID_TYPED_PROJECTION");
    }
}
