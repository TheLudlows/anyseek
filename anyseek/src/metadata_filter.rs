//! Shared schema validation and per-shard metadata predicates for all search modes.
use crate::{
    component::{FacetPrefix, FacetReader},
    index::{FacetField, FieldType, SchemaField, VectorSegment},
    record::RecordError,
    search::FacetFilter,
    utils::{read_f64, read_i64, read_u32},
};
use serde::{Deserialize, Serialize};
use std::{collections::HashMap, ops::Range};

#[derive(Debug, Clone, Deserialize, Serialize, Default, PartialEq)]
pub(crate) enum FilterSparse {
    Int(Range<i64>),
    /// Unix timestamp: the number of seconds since 1 January 1970
    Timestamp(Range<i64>),
    Float(Range<f64>),
    String(Vec<u32>),
    And(Vec<FilterSparse>),
    #[default]
    None,
}

pub(crate) fn validate_filters(
    schema: &HashMap<String, SchemaField>,
    filters: &[FacetFilter],
) -> Result<(), String> {
    validate_filter_fields(filters, |name| schema.get(name))
}

pub(crate) fn validate_record_filters(schema: &[SchemaField], filters: &[FacetFilter]) -> Result<(), String> {
    validate_filter_fields(filters, |name| schema.iter().find(|field| field.field == name))
}

fn validate_filter_fields<'a>(
    filters: &[FacetFilter], lookup: impl Fn(&str) -> Option<&'a SchemaField>,
) -> Result<(), String> {
    for filter in filters {
        let (field, expected, valid_range) = match filter {
            FacetFilter::Int { field, filter } => {
                (field, FieldType::Int, filter.start <= filter.end)
            }
            FacetFilter::Timestamp { field, filter } => {
                (field, FieldType::Timestamp, filter.start <= filter.end)
            }
            FacetFilter::Float { field, filter } => (
                field,
                FieldType::Float,
                filter.start <= filter.end && filter.start.is_finite() && filter.end.is_finite(),
            ),
            FacetFilter::String { field, .. } => (field, FieldType::String, true),
            FacetFilter::StringSet { field, .. } => (field, FieldType::StringSet, true),
        };
        let definition = lookup(field)
            .ok_or_else(|| format!("facet_filter field '{field}' does not exist"))?;
        if !definition.facet || definition.field_type != expected {
            return Err(format!(
                "facet_filter field '{field}' requires facet:true and type {expected:?}"
            ));
        }
        if !valid_range {
            return Err(format!(
                "facet_filter field '{field}' requires finite range bounds with start <= end"
            ));
        }
    }
    Ok(())
}

/// Evaluate the same validated predicates on a canonical Record body.
/// Like the segment evaluator, missing or null values reject the record.
pub(crate) fn matches_document(
    document: &crate::index::Document,
    filters: &[FacetFilter],
    mut charge: impl FnMut(usize) -> Result<(), RecordError>,
) -> Result<bool, RecordError> {
    for predicate in filters {
        charge(0)?;
        let matches = match predicate {
            FacetFilter::Int { field, filter } | FacetFilter::Timestamp { field, filter } => {
                document
                    .get(field)
                    .and_then(serde_json::Value::as_i64)
                    .is_some_and(|value| filter.contains(&value))
            }
            FacetFilter::Float { field, filter } => document
                .get(field)
                .and_then(serde_json::Value::as_f64)
                .is_some_and(|value| filter.contains(&value)),
            FacetFilter::String { field, filter } => {
                charge(filter.len())?;
                document
                    .get(field)
                    .and_then(serde_json::Value::as_str)
                    .is_some_and(|value| filter.iter().any(|expected| expected == value))
            }
            FacetFilter::StringSet { field, filter } => {
                let Some(values) = document.get(field).and_then(serde_json::Value::as_array) else {
                    return Ok(false);
                };
                let mut found = false;
                for value in values {
                    // Reserve this tag's worst-case comparisons before visiting it.
                    charge(filter.len().max(1))?;
                    if value
                        .as_str()
                        .is_some_and(|value| filter.iter().any(|expected| expected == value))
                    {
                        found = true;
                        break;
                    }
                }
                found
            }
        };
        if !matches {
            return Ok(false);
        }
    }
    Ok(true)
}

/// Bound the temporary string-set expansion before copying IDs into a predicate.
pub(crate) fn workspace_bytes(shard: &VectorSegment, filters: &[FacetFilter]) -> Result<u64, String> {
    validate_filters(&shard.schema_map, filters)?;
    let mut ids = 0u64;
    for filter in filters {
        let count = match filter {
            FacetFilter::String { filter, .. } => filter.len() as u64,
            FacetFilter::StringSet { field, filter } => {
                let values = &shard.string_set_to_single_term_id_vec[shard.facets_map[field]];
                filter.iter().filter_map(|value| values.get(value)).try_fold(0u64, |sum, matches| {
                    sum.checked_add(matches.len() as u64)
                        .ok_or_else(|| "metadata predicate memory overflow".to_owned())
                })?
            }
            _ => 0,
        };
        ids = ids.checked_add(count).ok_or_else(|| "metadata predicate memory overflow".to_owned())?;
    }
    ids.checked_mul(16)
        .and_then(|bytes| bytes.checked_add((shard.facets.len() + filters.len()) as u64 * 256))
        .ok_or_else(|| "metadata predicate memory overflow".to_owned())
}

pub(crate) fn metered_workspace_bytes(
    shard: &VectorSegment,
    filters: &[FacetFilter],
    work: &crate::search::QueryWork,
) -> Result<u64, crate::record::RecordError> {
    use crate::record::RecordError;

    for filter in filters {
        work.charge(1)?;
        if let FacetFilter::String { filter, .. } | FacetFilter::StringSet { filter, .. } = filter {
            for value in filter {
                work.charge(2 + value.len())?;
            }
        }
    }
    let bytes = workspace_bytes(shard, filters).map_err(RecordError::Rejected)?;
    let slots = shard.facets.len() + filters.len();
    let ids = usize::try_from((bytes - slots as u64 * 256) / 16)
        .map_err(|_| RecordError::Rejected("metadata work budget overflow".into()))?;
    // Each expanded ID is copied, sorted, and deduplicated. Include sorting
    // growth before allocating the expanded predicates, even if all IDs repeat.
    let levels = ids.checked_ilog2().unwrap_or(0) as usize + 1;
    work.charge(slots.saturating_add(ids.saturating_mul(2 + 4 * levels)))?;
    Ok(bytes)
}

pub(crate) fn filter_work(filters: &[FilterSparse]) -> usize {
    fn checks(filter: &FilterSparse) -> usize {
        match filter {
            FilterSparse::String(ids) => 2 + ids.len().checked_ilog2().unwrap_or(0) as usize,
            FilterSparse::And(predicates) => predicates.iter().map(checks).sum(),
            _ => 1,
        }
    }
    filters.iter().map(checks).sum()
}

pub(crate) fn compile_filters(
    shard: &VectorSegment,
    filters: &[FacetFilter],
) -> Result<Vec<FilterSparse>, String> {
    validate_filters(&shard.schema_map, filters)?;
    if filters.is_empty() {
        return Ok(Vec::new());
    }
    let mut compiled = vec![FilterSparse::None; shard.facets.len()];
    for filter in filters {
        let (field, predicate) = match filter {
            FacetFilter::Int { field, filter } => (field, FilterSparse::Int(filter.clone())),
            FacetFilter::Timestamp { field, filter } => {
                (field, FilterSparse::Timestamp(filter.clone()))
            }
            FacetFilter::Float { field, filter } => (field, FilterSparse::Float(filter.clone())),
            FacetFilter::String { field, filter } => {
                let idx = shard.facets_map[field];
                let mut ids = Vec::new();
                for value in filter {
                    if let Some(id) = shard.facets[idx].values.get_index_of(value) {
                        ids.push(id as u32);
                    }
                }
                ids.sort_unstable();
                ids.dedup();
                (field, FilterSparse::String(ids))
            }
            FacetFilter::StringSet { field, filter } => {
                let idx = shard.facets_map[field];
                let mut ids = Vec::new();
                for value in filter {
                    if let Some(set_ids) = shard.string_set_to_single_term_id_vec[idx].get(value) {
                        ids.extend(set_ids.iter().copied());
                    }
                }
                ids.sort_unstable();
                ids.dedup();
                (field, FilterSparse::String(ids))
            }
        };
        let slot = &mut compiled[shard.facets_map[field]];
        match slot {
            FilterSparse::None => *slot = predicate,
            FilterSparse::And(predicates) => predicates.push(predicate),
            _ => {
                let previous = std::mem::take(slot);
                *slot = FilterSparse::And(vec![previous, predicate]);
            }
        }
    }
    Ok(compiled)
}

// True means reject this document. Empty predicates accept every document.
#[inline]
pub(crate) fn is_facet_filter(
    reader: &mut FacetReader<'_>,
    fields: &[FacetField],
    filters: &[FilterSparse],
    doc_id: usize,
) -> Result<bool, crate::record::RecordError> {
    for (filter, field) in filters.iter().zip(fields) {
        if matches!(filter, FilterSparse::None) {
            continue;
        }
        let bytes = reader.read(doc_id, field.offset, &field.field_type)?;
        if reject_field(filter, &field.field_type, field.values.len(), &bytes)? {
            return Ok(true);
        }
    }
    Ok(false)
}

/// Request-local decisions for one component's append-only metadata prefix.
/// An unseen row or a row appended between the two passes is evaluated against
/// the caller's current guarded view. Membership and ranking remain independent.
pub(crate) struct FacetMatches {
    states: Vec<u8>,
    _memory: crate::resources::MemoryReservation,
}

impl FacetMatches {
    pub(crate) fn new(rows: usize) -> Option<Self> {
        // Two bits per row, bounded even for components with many levels.
        let bytes = rows.div_ceil(4).min(64 * 1024);
        let memory = crate::record::build_budget::admit_memory(
            bytes as u64, crate::resources::Scope::current().as_ref(),
        ).ok()?;
        Some(Self { states: vec![0; bytes], _memory: memory })
    }

    pub(crate) fn rejects(
        matches: Option<&mut Self>,
        reader: &mut FacetReader<'_>,
        fields: &[FacetField],
        filters: &[FilterSparse],
        ordinal: usize,
    ) -> Result<bool, RecordError> {
        let Some(byte) = matches.and_then(|matches| matches.states.get_mut(ordinal / 4)) else {
            return is_facet_filter(reader, fields, filters, ordinal);
        };
        let shift = ordinal % 4 * 2;
        match (*byte >> shift) & 3 {
            0 => {
                let rejected = is_facet_filter(reader, fields, filters, ordinal)?;
                *byte |= (1 + u8::from(rejected)) << shift;
                Ok(rejected)
            }
            state => Ok(state == 2),
        }
    }
}

/// Resolve string predicates while the dictionaries belong to the selected
/// cut. Scoring only needs the resulting IDs and the same metadata row prefix.
pub(crate) struct PinnedFacets {
    prefix: FacetPrefix,
    fields: Vec<PinnedField>,
    pub(crate) cost: usize,
    _memory: crate::resources::MemoryReservation,
}

struct PinnedField {
    offset: usize,
    field_type: FieldType,
    values: usize,
    predicate: FilterSparse,
}

impl PinnedFacets {
    pub(crate) fn capture(
        shard: &VectorSegment,
        filters: &[FacetFilter],
        work: Option<&crate::search::QueryWork>,
    ) -> Result<Self, RecordError> {
        let bytes = match work {
            Some(work) => metered_workspace_bytes(shard, filters, work)?,
            None => workspace_bytes(shard, filters).map_err(RecordError::Rejected)?,
        };
        let memory = crate::record::build_budget::admit_memory(
            bytes, crate::resources::Scope::current().as_ref(),
        )?;
        let compiled = compile_filters(shard, filters).map_err(RecordError::Rejected)?;
        let cost = filter_work(&compiled);
        let fields = compiled.into_iter().zip(&shard.facets)
            .filter(|(predicate, _)| !matches!(predicate, FilterSparse::None))
            .map(|(predicate, field)| PinnedField {
                offset: field.offset,
                field_type: field.field_type.clone(),
                values: field.values.len(),
                predicate,
            })
            .collect();
        Ok(Self { prefix: shard.facet_prefix(), fields, cost, _memory: memory })
    }

    pub(crate) fn reader(&self) -> FacetReader<'_> {
        self.prefix.reader()
    }

    pub(crate) fn accepts(
        &self, reader: &mut FacetReader<'_>, doc_id: usize,
    ) -> Result<bool, RecordError> {
        for field in &self.fields {
            let bytes = reader.read(doc_id, field.offset, &field.field_type)?;
            if reject_field(&field.predicate, &field.field_type, field.values, &bytes)? {
                return Ok(false);
            }
        }
        Ok(true)
    }
}

fn reject_field(
    filter: &FilterSparse, field_type: &FieldType, values: usize, bytes: &[u8; 9],
) -> Result<bool, RecordError> {
    if bytes[crate::component::field_width(field_type) - 1] == 0 {
        return Ok(true);
    }
    if matches!(field_type, FieldType::String | FieldType::StringSet)
        && read_u32(bytes, 0) as usize >= values
    {
        return Err(RecordError::Storage("invalid metadata dictionary index".into()));
    }
    Ok(rejects(filter, bytes, 0))
}

#[inline]
fn rejects(filter: &FilterSparse, bytes: &[u8], address: usize) -> bool {
    match filter {
        FilterSparse::Int(range) => !range.contains(&read_i64(bytes, address)),
        FilterSparse::Timestamp(range) => !range.contains(&read_i64(bytes, address)),
        FilterSparse::Float(range) => !range.contains(&read_f64(bytes, address)),
        FilterSparse::String(ids) => ids.binary_search(&read_u32(bytes, address)).is_err(),
        FilterSparse::And(predicates) => predicates
            .iter()
            .any(|predicate| rejects(predicate, bytes, address)),
        FilterSparse::None => false,
    }
}
