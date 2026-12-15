use cognivium_common::read_observer::{ReadOperationObserver, ReadOperationReceipt};
use cognivium_common::{MemoryReservation, Result, StableError};

use crate::column_codec::CODEC_TYPED_PROJECTION_PACK;
use crate::format_v3::TYPED_PACK_COLUMN_ID;
use crate::model::{ColumnarLimits, GroupMetadata, GroupStorage};
use crate::read_memory::ReadMemoryPool;
use crate::source::{
    ByteSource, columnar_source_error, read_source_bytes_governed_observed,
    read_source_bytes_governed_with_prefix_observed,
};

use super::{
    HEADER_BYTES, MIN_PACK_BYTES, ProjectionPackVersion, TypedColumnValue, TypedProjectionSchema,
    TypedValueKind, decode_projection_column, decode_projection_directory, decode_projection_pack,
    projection_column_decode_memory_bound, projection_directory_prefix_len,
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
    source: TypedSourceFilter,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct TypedSourceFilter {
    type_url: String,
    schema_min: u32,
    schema_max: u32,
}

impl TypedSourceFilter {
    pub(crate) fn from_schema(schema: &TypedProjectionSchema) -> Self {
        Self {
            type_url: schema.type_url.clone(),
            schema_min: schema.source_schema_min,
            schema_max: schema.source_schema_max,
        }
    }

    pub fn accepts(&self, type_url: &str, source_schema: u32) -> bool {
        self.type_url == type_url && (self.schema_min..=self.schema_max).contains(&source_schema)
    }

    pub(crate) fn definitely_excluded_by(&self, group: &GroupMetadata) -> bool {
        crate::source_schema_summary::SourceSchemaSummary::group_definitely_excludes(
            group,
            &self.type_url,
            self.schema_min,
            self.schema_max,
        )
    }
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
            source: TypedSourceFilter::from_schema(schema),
        })
    }

    pub fn accepts_source(&self, type_url: &str, source_schema: u32) -> bool {
        self.source.accepts(type_url, source_schema)
    }

    pub fn source_filter(&self) -> &TypedSourceFilter {
        &self.source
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
    pub coalesced_pack_groups: u64,
    pub fragmented_pack_groups: u64,
    pub coalesced_extra_read_bytes: u64,
    pub pack_read_calls: u64,
    pub pack_read_bytes: u64,
    pub directory_read_calls: u64,
    pub directory_read_bytes: u64,
    pub value_read_calls: u64,
    pub value_read_bytes: u64,
    pub legacy_full_pack_groups: u64,
    pub legacy_full_pack_bytes: u64,
    pub decoded_values: u64,
    pub maximum_decode_admitted_bytes: u64,
    pub source: ReadOperationReceipt,
}

#[derive(Debug)]
pub struct TypedColumnReadResult {
    pub groups: Vec<TypedColumnGroup>,
    pub receipt: TypedColumnReadReceipt,
    pub(crate) _decode_memory: Vec<MemoryReservation>,
}

pub(crate) fn validate_selection(
    codecs: &crate::ColumnCodecRegistry,
    selection: &TypedColumnSelection,
) -> Result<()> {
    codecs
        .typed_projections()
        .schema(selection.schema_id, selection.schema_version)
        .filter(|schema| {
            schema.generation == selection.generation
                && schema.digest() == selection.schema_digest
                && schema.type_url == selection.source.type_url
                && schema.source_schema_min == selection.source.schema_min
                && schema.source_schema_max == selection.source.schema_max
                && schema.fields.iter().any(|field| {
                    field.field_id == selection.field_id && field.kind == selection.kind
                })
        })
        .map(|_| ())
        .ok_or_else(|| invalid("typed column selection is not registered by this reader"))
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
    parent_observer: Option<&ReadOperationObserver>,
) -> Result<TypedColumnReadResult> {
    validate_selection(codecs, selection)?;
    let observer_scope = parent_observer.map_or_else(
        ReadOperationObserver::isolated_scope,
        ReadOperationObserver::child_scope,
    );
    let observer = observer_scope.observer();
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
            || location.range.len() < MIN_PACK_BYTES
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
        let coalesced = super::read_strategy::read_coalesced_pack(
            source,
            physical,
            location.range.len(),
            limits,
            memory,
            observer,
        )?;
        let (column, reservation) = if let Some(bytes) = coalesced {
            receipt.coalesced_pack_groups = receipt.coalesced_pack_groups.saturating_add(1);
            let Some(decoded) = decode_coalesced_pack(
                &bytes,
                location,
                group,
                limits,
                memory,
                &mut receipt,
                selection,
            )?
            else {
                push_fallback(&mut output, &mut receipt, group);
                continue;
            };
            decoded
        } else {
            receipt.fragmented_pack_groups = receipt.fragmented_pack_groups.saturating_add(1);
            let header = read_source_bytes_governed_observed(
                source,
                physical,
                HEADER_BYTES,
                memory,
                observer,
            )
            .map_err(columnar_source_error)?;
            record_directory_read(&mut receipt, HEADER_BYTES);
            let prefix_len = projection_directory_prefix_len(
                &header,
                location.range.len(),
                group.row_count,
                super::MAX_TYPED_FIELDS,
                limits.max_column_bytes,
            )?;
            let prefix = read_source_bytes_governed_with_prefix_observed(
                source, physical, prefix_len, &header, memory, observer,
            )
            .map_err(columnar_source_error)?;
            record_directory_read(&mut receipt, prefix_len - HEADER_BYTES);
            drop(header);
            let directory = decode_projection_directory(
                &prefix,
                location.range.len(),
                group.row_count,
                super::MAX_TYPED_FIELDS,
                limits.max_column_bytes,
            )?;
            if directory.rows != group.row_count {
                return Err(corrupt(
                    "typed projection directory row count is inconsistent",
                ));
            }
            match directory.version {
                ProjectionPackVersion::LegacyV1 => {
                    let bytes = read_source_bytes_governed_with_prefix_observed(
                        source,
                        physical,
                        location.range.len(),
                        &prefix,
                        memory,
                        observer,
                    )
                    .map_err(columnar_source_error)?;
                    record_legacy_pack_read(
                        &mut receipt,
                        location.range.len(),
                        location.range.len() - prefix_len,
                    );
                    drop(prefix);
                    if cognivium_common::checksum::hash(&bytes) != location.crc32 {
                        return Err(corrupt("typed projection outer checksum is invalid"));
                    }
                    let decoded_bound = projection_pack_decode_memory_bound(
                        &bytes,
                        group.row_count,
                        super::MAX_TYPED_FIELDS,
                        limits.max_column_bytes,
                    )?;
                    let reservation = reserve_decode(memory, &mut receipt, decoded_bound)?;
                    let decoded = decode_projection_pack(
                        &bytes,
                        group.row_count,
                        super::MAX_TYPED_FIELDS,
                        limits.max_column_bytes,
                    )?;
                    let Some(column) = decoded.columns.into_iter().find(|column| {
                        column.schema_id == selection.schema_id
                            && column.schema_version == selection.schema_version
                            && column.field_id == selection.field_id
                    }) else {
                        push_fallback(&mut output, &mut receipt, group);
                        continue;
                    };
                    (column, reservation)
                }
                ProjectionPackVersion::SelectiveV2 => {
                    let Some(entry) = directory.entries.iter().find(|entry| {
                        entry.schema_id == selection.schema_id
                            && entry.schema_version == selection.schema_version
                            && entry.field_id == selection.field_id
                    }) else {
                        push_fallback(&mut output, &mut receipt, group);
                        continue;
                    };
                    validate_selection_identity(entry, selection)?;
                    let decoded_bound = projection_column_decode_memory_bound(
                        entry,
                        directory.rows,
                        limits.max_column_bytes,
                    )?;
                    let reservation = reserve_decode(memory, &mut receipt, decoded_bound)?;
                    let value_offset = physical
                        .checked_add(
                            u64::try_from(entry.offset)
                                .map_err(|_| corrupt("typed value source offset exceeds u64"))?,
                        )
                        .ok_or_else(|| corrupt("typed value source offset overflows"))?;
                    let encoded = read_source_bytes_governed_observed(
                        source,
                        value_offset,
                        entry.length,
                        memory,
                        observer,
                    )
                    .map_err(columnar_source_error)?;
                    receipt.value_read_calls = receipt.value_read_calls.saturating_add(1);
                    receipt.value_read_bytes = receipt
                        .value_read_bytes
                        .saturating_add(u64::try_from(entry.length).unwrap_or(u64::MAX));
                    receipt.pack_read_calls = receipt.pack_read_calls.saturating_add(1);
                    receipt.pack_read_bytes = receipt
                        .pack_read_bytes
                        .saturating_add(u64::try_from(entry.length).unwrap_or(u64::MAX));
                    let column = decode_projection_column(
                        entry,
                        &encoded,
                        directory.rows,
                        limits.max_column_bytes,
                    )?;
                    (column, reservation)
                }
            }
        };
        validate_decoded_column(&column, selection, group.row_count)?;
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

#[allow(clippy::too_many_arguments)]
fn decode_coalesced_pack(
    bytes: &[u8],
    location: &crate::model::V3ColumnLocation,
    group: &GroupMetadata,
    limits: &ColumnarLimits,
    memory: &ReadMemoryPool,
    receipt: &mut TypedColumnReadReceipt,
    selection: &TypedColumnSelection,
) -> Result<Option<(super::format::DecodedProjectionColumn, MemoryReservation)>> {
    if bytes.len() != location.range.len() {
        return Err(corrupt("typed projection coalesced read is truncated"));
    }
    let header = bytes
        .get(..HEADER_BYTES)
        .ok_or_else(|| corrupt("typed projection header is truncated"))?;
    let prefix_len = projection_directory_prefix_len(
        header,
        bytes.len(),
        group.row_count,
        super::MAX_TYPED_FIELDS,
        limits.max_column_bytes,
    )?;
    let prefix = bytes
        .get(..prefix_len)
        .ok_or_else(|| corrupt("typed projection directory is truncated"))?;
    let directory = decode_projection_directory(
        prefix,
        bytes.len(),
        group.row_count,
        super::MAX_TYPED_FIELDS,
        limits.max_column_bytes,
    )?;
    if directory.rows != group.row_count {
        return Err(corrupt(
            "typed projection directory row count is inconsistent",
        ));
    }
    receipt.directory_read_calls = receipt.directory_read_calls.saturating_add(1);
    receipt.directory_read_bytes = receipt
        .directory_read_bytes
        .saturating_add(u64::try_from(prefix_len).unwrap_or(u64::MAX));
    receipt.pack_read_calls = receipt.pack_read_calls.saturating_add(1);
    receipt.pack_read_bytes = receipt
        .pack_read_bytes
        .saturating_add(u64::try_from(bytes.len()).unwrap_or(u64::MAX));

    match directory.version {
        ProjectionPackVersion::LegacyV1 => {
            if cognivium_common::checksum::hash(bytes) != location.crc32 {
                return Err(corrupt("typed projection outer checksum is invalid"));
            }
            receipt.legacy_full_pack_groups = receipt.legacy_full_pack_groups.saturating_add(1);
            receipt.legacy_full_pack_bytes = receipt
                .legacy_full_pack_bytes
                .saturating_add(u64::try_from(bytes.len()).unwrap_or(u64::MAX));
            let decoded_bound = projection_pack_decode_memory_bound(
                bytes,
                group.row_count,
                super::MAX_TYPED_FIELDS,
                limits.max_column_bytes,
            )?;
            let reservation = reserve_decode(memory, receipt, decoded_bound)?;
            let decoded = decode_projection_pack(
                bytes,
                group.row_count,
                super::MAX_TYPED_FIELDS,
                limits.max_column_bytes,
            )?;
            Ok(decoded
                .columns
                .into_iter()
                .find(|column| {
                    column.schema_id == selection.schema_id
                        && column.schema_version == selection.schema_version
                        && column.field_id == selection.field_id
                })
                .map(|column| (column, reservation)))
        }
        ProjectionPackVersion::SelectiveV2 => {
            let Some(entry) = directory.entries.iter().find(|entry| {
                entry.schema_id == selection.schema_id
                    && entry.schema_version == selection.schema_version
                    && entry.field_id == selection.field_id
            }) else {
                receipt.coalesced_extra_read_bytes =
                    receipt.coalesced_extra_read_bytes.saturating_add(
                        u64::try_from(bytes.len().saturating_sub(prefix_len)).unwrap_or(u64::MAX),
                    );
                return Ok(None);
            };
            validate_selection_identity(entry, selection)?;
            let end = entry
                .offset
                .checked_add(entry.length)
                .ok_or_else(|| corrupt("typed value range overflows"))?;
            let encoded = bytes
                .get(entry.offset..end)
                .ok_or_else(|| corrupt("typed value is outside its coalesced pack"))?;
            receipt.value_read_calls = receipt.value_read_calls.saturating_add(1);
            receipt.value_read_bytes = receipt
                .value_read_bytes
                .saturating_add(u64::try_from(entry.length).unwrap_or(u64::MAX));
            let useful = prefix_len.saturating_add(entry.length);
            receipt.coalesced_extra_read_bytes = receipt.coalesced_extra_read_bytes.saturating_add(
                u64::try_from(bytes.len().saturating_sub(useful)).unwrap_or(u64::MAX),
            );
            let decoded_bound = projection_column_decode_memory_bound(
                entry,
                directory.rows,
                limits.max_column_bytes,
            )?;
            let reservation = reserve_decode(memory, receipt, decoded_bound)?;
            let column =
                decode_projection_column(entry, encoded, directory.rows, limits.max_column_bytes)?;
            Ok(Some((column, reservation)))
        }
    }
}

fn record_directory_read(receipt: &mut TypedColumnReadReceipt, bytes: usize) {
    if bytes == 0 {
        return;
    }
    let bytes = u64::try_from(bytes).unwrap_or(u64::MAX);
    receipt.directory_read_calls = receipt.directory_read_calls.saturating_add(1);
    receipt.directory_read_bytes = receipt.directory_read_bytes.saturating_add(bytes);
    receipt.pack_read_calls = receipt.pack_read_calls.saturating_add(1);
    receipt.pack_read_bytes = receipt.pack_read_bytes.saturating_add(bytes);
}

fn record_legacy_pack_read(
    receipt: &mut TypedColumnReadReceipt,
    pack_bytes: usize,
    newly_read_bytes: usize,
) {
    receipt.legacy_full_pack_groups = receipt.legacy_full_pack_groups.saturating_add(1);
    receipt.legacy_full_pack_bytes = receipt
        .legacy_full_pack_bytes
        .saturating_add(u64::try_from(pack_bytes).unwrap_or(u64::MAX));
    if newly_read_bytes > 0 {
        receipt.pack_read_calls = receipt.pack_read_calls.saturating_add(1);
        receipt.pack_read_bytes = receipt
            .pack_read_bytes
            .saturating_add(u64::try_from(newly_read_bytes).unwrap_or(u64::MAX));
    }
}

fn reserve_decode(
    memory: &ReadMemoryPool,
    receipt: &mut TypedColumnReadReceipt,
    decoded_bound: usize,
) -> Result<MemoryReservation> {
    let reservation = memory.reserve_lazy_decode(decoded_bound)?;
    receipt.maximum_decode_admitted_bytes = receipt
        .maximum_decode_admitted_bytes
        .max(u64::try_from(decoded_bound).unwrap_or(u64::MAX));
    Ok(reservation)
}

fn validate_selection_identity(
    entry: &super::format::ProjectionDirectoryEntry,
    selection: &TypedColumnSelection,
) -> Result<()> {
    if entry.generation != selection.generation
        || entry.schema_digest != selection.schema_digest
        || entry.kind != selection.kind
    {
        return Err(corrupt(
            "typed projection field does not match the requested schema",
        ));
    }
    Ok(())
}

fn validate_decoded_column(
    column: &super::format::DecodedProjectionColumn,
    selection: &TypedColumnSelection,
    rows: usize,
) -> Result<()> {
    if column.schema_id != selection.schema_id
        || column.schema_version != selection.schema_version
        || column.field_id != selection.field_id
        || column.generation != selection.generation
        || column.schema_digest != selection.schema_digest
        || column.kind != selection.kind
        || column.values.len() != rows
    {
        return Err(corrupt(
            "typed projection field does not match the requested schema",
        ));
    }
    Ok(())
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
