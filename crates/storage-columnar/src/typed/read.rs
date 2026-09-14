use cognivium_common::read_observer::{ReadOperationObserver, ReadOperationReceipt};
use cognivium_common::{MemoryReservation, Result, StableError};

use crate::column_codec::CODEC_TYPED_PROJECTION_PACK;
use crate::format_v3::TYPED_PACK_COLUMN_ID;
use crate::model::{ColumnarLimits, GroupMetadata, GroupStorage};
use crate::read_memory::ReadMemoryPool;
use crate::source::{ByteSource, columnar_source_error, read_source_bytes_governed_observed};

use super::{
    TypedColumnValue, TypedProjectionSchema, TypedValueKind, decode_projection_pack,
    projection_pack_decode_memory_bound,
};

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct TypedColumnSelection {
    pub schema_id: u32,
    pub schema_version: u16,
    pub generation: u64,
    pub schema_digest: [u8; 32],
    pub field_id: u32,
    pub kind: TypedValueKind,
}

impl TypedColumnSelection {
    pub fn from_schema(schema: &TypedProjectionSchema, field_id: u32) -> Result<Self> {
        let field = schema
            .fields
            .iter()
            .find(|field| field.field_id == field_id)
            .ok_or_else(|| invalid("typed column selection field is not in the schema"))?;
        Ok(Self {
            schema_id: schema.schema_id,
            schema_version: schema.version,
            generation: schema.generation,
            schema_digest: schema.digest(),
            field_id,
            kind: field.kind,
        })
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum TypedColumnGroupState {
    Projected(Vec<Option<TypedColumnValue>>),
    FallbackRequired,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct TypedColumnGroup {
    pub first_row: usize,
    pub row_count: usize,
    pub state: TypedColumnGroupState,
}

#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct TypedColumnReadReceipt {
    pub groups_considered: u64,
    pub groups_projected: u64,
    pub groups_requiring_fallback: u64,
    pub pack_read_calls: u64,
    pub pack_read_bytes: u64,
    pub decoded_values: u64,
    pub maximum_decode_admitted_bytes: u64,
    pub source: ReadOperationReceipt,
}

#[derive(Debug)]
pub struct TypedColumnReadResult {
    pub groups: Vec<TypedColumnGroup>,
    pub receipt: TypedColumnReadReceipt,
    _decode_memory: Vec<MemoryReservation>,
}

#[allow(clippy::too_many_arguments)]
pub(crate) fn read_physical_column(
    source: &dyn ByteSource,
    region_start: u64,
    groups: &[GroupMetadata],
    limits: &ColumnarLimits,
    codecs: &crate::ColumnCodecRegistry,
    memory: &ReadMemoryPool,
    selection: &TypedColumnSelection,
) -> Result<TypedColumnReadResult> {
    let registered = codecs
        .typed_projections()
        .schema(selection.schema_id, selection.schema_version)
        .filter(|schema| {
            schema.generation == selection.generation
                && schema.digest() == selection.schema_digest
                && schema.fields.iter().any(|field| {
                    field.field_id == selection.field_id && field.kind == selection.kind
                })
        })
        .ok_or_else(|| invalid("typed column selection is not registered by this reader"))?;
    let _ = registered;
    let observer = ReadOperationObserver::new();
    let mut output = Vec::new();
    output
        .try_reserve_exact(groups.len())
        .map_err(|_| limit("typed column group result allocation failed"))?;
    let mut receipt = TypedColumnReadReceipt::default();
    let mut decode_memory = Vec::new();
    for group in groups {
        receipt.groups_considered = receipt.groups_considered.saturating_add(1);
        let GroupStorage::V3(layout) = &group.storage else {
            push_fallback(&mut output, &mut receipt, group);
            continue;
        };
        let Some(location) = layout
            .columns
            .iter()
            .find(|column| column.column_id == TYPED_PACK_COLUMN_ID)
        else {
            push_fallback(&mut output, &mut receipt, group);
            continue;
        };
        if location.codec_id != CODEC_TYPED_PROJECTION_PACK
            || location.logical_values != group.row_count
            || location.range.len() > limits.max_column_bytes
        {
            return Err(corrupt("typed projection column descriptor is invalid"));
        }
        let physical = region_start
            .checked_add(
                u64::try_from(location.range.start)
                    .map_err(|_| corrupt("typed projection source offset exceeds u64"))?,
            )
            .ok_or_else(|| corrupt("typed projection source offset overflows"))?;
        let bytes = read_source_bytes_governed_observed(
            source,
            physical,
            location.range.len(),
            memory,
            &observer,
        )
        .map_err(columnar_source_error)?;
        receipt.pack_read_calls = receipt.pack_read_calls.saturating_add(1);
        receipt.pack_read_bytes = receipt
            .pack_read_bytes
            .saturating_add(u64::try_from(bytes.len()).unwrap_or(u64::MAX));
        if cognivium_common::checksum::hash(&bytes) != location.crc32 {
            return Err(corrupt("typed projection outer checksum is invalid"));
        }
        let decoded_bound = projection_pack_decode_memory_bound(
            &bytes,
            group.row_count,
            super::MAX_TYPED_FIELDS,
            limits.max_column_bytes,
        )?;
        let reservation = memory.reserve_lazy_decode(decoded_bound)?;
        receipt.maximum_decode_admitted_bytes = receipt
            .maximum_decode_admitted_bytes
            .max(u64::try_from(decoded_bound).unwrap_or(u64::MAX));
        let decoded = decode_projection_pack(
            &bytes,
            group.row_count,
            super::MAX_TYPED_FIELDS,
            limits.max_column_bytes,
        )?;
        let column = decoded.columns.into_iter().find(|column| {
            column.schema_id == selection.schema_id
                && column.schema_version == selection.schema_version
                && column.field_id == selection.field_id
        });
        let Some(column) = column else {
            push_fallback(&mut output, &mut receipt, group);
            continue;
        };
        if column.generation != selection.generation
            || column.schema_digest != selection.schema_digest
            || column.kind != selection.kind
            || column.values.len() != group.row_count
        {
            return Err(corrupt(
                "typed projection field does not match the requested schema",
            ));
        }
        receipt.groups_projected = receipt.groups_projected.saturating_add(1);
        receipt.decoded_values = receipt
            .decoded_values
            .saturating_add(u64::try_from(column.values.len()).unwrap_or(u64::MAX));
        output.push(TypedColumnGroup {
            first_row: group.first_row,
            row_count: group.row_count,
            state: TypedColumnGroupState::Projected(column.values),
        });
        decode_memory.push(reservation);
    }
    receipt.source = observer.receipt();
    Ok(TypedColumnReadResult {
        groups: output,
        receipt,
        _decode_memory: decode_memory,
    })
}

fn push_fallback(
    output: &mut Vec<TypedColumnGroup>,
    receipt: &mut TypedColumnReadReceipt,
    group: &GroupMetadata,
) {
    receipt.groups_requiring_fallback = receipt.groups_requiring_fallback.saturating_add(1);
    output.push(TypedColumnGroup {
        first_row: group.first_row,
        row_count: group.row_count,
        state: TypedColumnGroupState::FallbackRequired,
    });
}

fn invalid(message: impl Into<String>) -> StableError {
    StableError::new("INVALID_TYPED_PROJECTION", message)
}

fn corrupt(message: impl Into<String>) -> StableError {
    StableError::new("TYPED_COLUMN_CORRUPT", message)
}

fn limit(message: impl Into<String>) -> StableError {
    StableError::new("TYPED_COLUMN_LIMIT", message)
}
