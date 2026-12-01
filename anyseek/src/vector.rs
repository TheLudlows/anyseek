use crate::{
    component::{FacetReader, read_error as vector_io},
    record::{build_budget::admit_memory, RecordError},
    resources::{MemoryReservation, Scope},
    storage::build_budget::File,
    vector_similarity::VectorSimilarity,
};
use crate::{
    clustering::{ClusterHeader, Medoid, ParentMedoid},
    index::{Clustering, Document, FieldType, IS_SYSTEM_LE, VectorSegment, VectorSegmentArc},
    min_heap,
    search::{ResultObject, FacetFilter, QueryWork},
    metadata_filter::{FacetMatches, compile_filters},
    utils::decode_bytes_from_base64_string,
    vector_similarity::{
        AnnMode, QuantizedVector, QuerySimd, normalize_f32, normalize_f32_simd, quantize_f32_to_i8,
        quantize_f32_to_i8_simd, similarity_embedding, similarity_embedding_simd,
        similarity_embedding_view, similarity_embedding_view_simd,
    },
};
use ahash::AHashSet;
use bytemuck::{Pod, Zeroable, bytes_of, cast_slice, cast_slice_mut, from_bytes, try_cast_slice};
use serde::{Deserialize, Serialize};
use serde_json::Value;
use std::{
    fmt,
    io::{self, Seek, SeekFrom, Write},
};

/// Normalization factor for cosine similarity when using i8 quantization.
/// This is equal to the maximum possible dot product of two 64-dimensional vectors with values in the range [-128, 127],
/// which occurs when both vectors are identical and all values are 127. The dot product in that case is 64 * 127^2 = 16129.0.
pub const SIMILARITY_NORMALIZATION_64_I8: f32 = 1.0 / 16129.0;

/// Vector precision
#[repr(u8)]
#[derive(Clone, Copy, PartialEq, Deserialize, Serialize, Debug)]
pub enum Precision {
    /// No vector embedding, e.g. for lexical fields or fields without indexing.
    None = 0,
    /// 32-bit floating point vector embedding
    F32 = 1,
    /// 8-bit integer vector embedding
    I8 = 4,
}

impl fmt::Display for Precision {
    fn fmt(&self, f: &mut fmt::Formatter) -> fmt::Result {
        match *self {
            Precision::None => write!(f, "None"),
            Precision::F32 => write!(f, "F32"),
            Precision::I8 => write!(f, "I8"),
        }
    }
}

/// Embedding with different vector precisions
#[derive(Clone, Debug, Deserialize, Serialize)]
pub enum Embedding {
    /// 32-bit floating point vector embedding
    F32(Vec<f32>),
    /// 8-bit integer vector embedding
    I8(Vec<i8>),
}

#[repr(C)]
#[repr(packed)]
#[derive(Pod, Zeroable, Clone, Copy)]
pub(crate) struct VectorHeader {
    pub doc_id: u16,
    pub field_id: u32,
    pub chunk_id: u32,
    pub scale: f32,
    pub norm: f32,
    pub zero_point: i16,
    pub sum_q: i32,
}

#[derive(Clone, Copy, Debug)]
pub(crate) enum EmbeddingView<'a> {
    F32(&'a [f32]),
    I8(&'a [i8]),
}

pub(crate) struct VectorRecordView<'a> {
    pub header: &'a VectorHeader,
    pub embedding: EmbeddingView<'a>,
}

/// Convert an embedding to a JSON value for exchange between different systems.
pub fn embedding_to_json(embedding: Embedding) -> Value {
    match embedding {
        Embedding::F32(v) => Value::Array(v.iter().map(|v| Value::from(*v)).collect()),
        Embedding::I8(v) => Value::Array(v.iter().map(|v| Value::from(*v)).collect()),
    }
}

/// Convert an embedding to a byte vector in big endian (network order) for exchange between different systems.
pub fn embedding_to_bytes_be(embedding: &Embedding) -> Vec<u8> {
    match embedding {
        Embedding::F32(v) => {
            let mut byte_array = Vec::with_capacity(size_of_val(v.as_slice()));
            byte_array.extend(v.iter().flat_map(|v| v.to_be_bytes()));
            byte_array
        }
        Embedding::I8(v) => {
            let mut byte_array = Vec::with_capacity(size_of_val(v.as_slice()));
            byte_array.extend(v.iter().flat_map(|v| v.to_be_bytes()));
            byte_array
        }
    }
}

/// Convert a byte slice to an embedding based on the specified vector type, dimensions, in big endian (network order)
/// for exchange between different systems.
pub fn embedding_from_bytes_be(
    bytes: &[u8],
    vector_type: Precision,
    dimensions: usize,
    is_system_le: bool,
) -> Option<Embedding> {
    match (vector_type, is_system_le) {
        (Precision::F32, true) => {
            if Some(bytes.len()) == dimensions.checked_mul(4) {
                let chunks = bytes.chunks_exact(4);
                let vector = chunks
                    .map(|chunk| f32::from_be_bytes(chunk.try_into().unwrap()))
                    .collect();
                Some(Embedding::F32(vector))
            } else {
                None
            }
        }
        (Precision::F32, false) => {
            if let Ok(vector) = try_cast_slice(bytes)
                && vector.len() == dimensions
            {
                Some(Embedding::F32(vector.to_vec()))
            } else {
                None
            }
        }
        (Precision::I8, _) => {
            if let Ok(vector) = try_cast_slice(bytes)
                && vector.len() == dimensions
            {
                Some(Embedding::I8(vector.to_vec()))
            } else {
                None
            }
        }
        (Precision::None, _) => None,
    }
}

/// Convert a JSON value to an embedding based on the specified vector type and dimensions.
pub fn embedding_from_json(
    value: &Value,
    vector_type: Precision,
    dimensions: usize,
) -> Option<Embedding> {
    match vector_type {
        Precision::F32 => {
            if let Ok(vector) = serde_json::from_value::<Vec<f32>>(value.clone())
                && vector.len() == dimensions
            {
                Some(Embedding::F32(vector.to_vec()))
            } else {
                None
            }
        }
        Precision::I8 => {
            if let Ok(vector) = serde_json::from_value::<Vec<i8>>(value.clone())
                && vector.len() == dimensions
            {
                Some(Embedding::I8(vector.to_vec()))
            } else {
                None
            }
        }
        Precision::None => None,
    }
}

pub(crate) fn read_record(
    bytes: &[u8],
    dimensions: usize,
    vector_type: Precision,
) -> VectorRecordView<'_> {
    let header: &VectorHeader = from_bytes(&bytes[..size_of::<VectorHeader>()]);

    let embedding = match vector_type {
        Precision::F32 => {
            let record_len = size_of::<VectorHeader>() + (dimensions * 4);
            let vec_offset = size_of::<VectorHeader>();
            let vec_bytes = &bytes[vec_offset..record_len];
            let vec_slice = cast_slice(vec_bytes);

            EmbeddingView::F32(vec_slice)
        }
        Precision::I8 => {
            let record_len = size_of::<VectorHeader>() + dimensions;
            let vec_offset = size_of::<VectorHeader>();
            let vec_bytes = &bytes[vec_offset..record_len];
            let vec_slice = cast_slice(vec_bytes);
            EmbeddingView::I8(vec_slice)
        }
        Precision::None => {
            panic!("VectorPrecision::None does not contain an embedding");
        }
    };

    VectorRecordView { header, embedding }
}

// A bounded, query-owned window. u32 backing keeps F32 payloads aligned;
// vector records retain their existing wire format and scoring code.
struct VectorBlock {
    words: Vec<u32>,
    file_len: u64,
    start: u64,
    loaded: usize,
    _memory: MemoryReservation,
}

impl VectorBlock {
    fn new(file: &File) -> Result<Self, RecordError> {
        let file_len = file.metadata().map_err(vector_io)?.len();
        let words = (file_len.min(64 * 1024) as usize).div_ceil(4);
        let memory = admit_memory((words * 4) as u64, Scope::current().as_ref())?;
        Ok(Self {
            words: vec![0; words],
            file_len,
            start: 0,
            loaded: 0,
            _memory: memory,
        })
    }

    fn read(&mut self, file: &File, offset: u64, len: usize) -> io::Result<&[u8]> {
        let end = offset
            .checked_add(len as u64)
            .filter(|end| *end <= self.file_len)
            .ok_or_else(|| invalid_vector("truncated vector component"))?;
        if offset < self.start || end > self.start + self.loaded as u64 {
            let start = offset & !3;
            let bytes: &mut [u8] = cast_slice_mut(&mut self.words);
            let count = (self.file_len - start).min(bytes.len() as u64) as usize;
            if end - start > count as u64 {
                return Err(invalid_vector("vector record exceeds read window"));
            }
            file.read_exact_at(start, &mut bytes[..count])?;
            #[cfg(test)]
            if let Some(work) = QueryWork::current() {
                work.vector_visits.vector_ranges.fetch_add(1, std::sync::atomic::Ordering::Relaxed);
                work.vector_visits.vector_bytes.fetch_add(count, std::sync::atomic::Ordering::Relaxed);
            }
            self.start = start;
            self.loaded = count;
        }
        let index = (offset - self.start) as usize;
        Ok(&cast_slice(&self.words)[index..index + len])
    }

    fn read_level(
        &mut self,
        file: &File,
        start: u64,
        stride: usize,
        bound: usize,
        work: Option<&QueryWork>,
    ) -> Result<VectorLevel, RecordError> {
        if let Some(work) = work { work.charge(1)?; }
        let read_count = |buffer: &mut Self, offset| -> Result<u32, RecordError> {
            Ok(u32::from_le_bytes(
                buffer
                    .read(file, offset, 4)
                    .map_err(vector_io)?
                    .try_into()
                    .unwrap(),
            ))
        };
        let count = read_count(self, start)? as usize;
        let rows_start = start
            .checked_add((count as u64 + 1) * 4)
            .filter(|end| *end <= self.file_len && count <= bound.saturating_add(1))
            .ok_or_else(|| vector_io(invalid_vector("invalid vector cluster count")))?;
        if let Some(work) = work { work.charge(count)?; }
        #[cfg(test)]
        if let Some(work) = work {
            work.vector_visits.levels.fetch_add(1, std::sync::atomic::Ordering::Relaxed);
            work.vector_visits.header_clusters.fetch_add(count, std::sync::atomic::Ordering::Relaxed);
        }
        // Includes the query's downstream probe heap and selected cluster list.
        let _memory = admit_memory((count as u64) * 128, Scope::current().as_ref())?;
        let mut clusters = Vec::with_capacity(count);
        let mut rows = 0u32;
        for cluster in 0..count {
            if let Some(work) = work && cluster % 64 == 0 { work.charge(0)?; }
            let child_count = read_count(self, start + ((cluster as u64 + 1) * 4))?;
            clusters.push(ClusterHeader {
                start_index: rows,
                child_count,
            });
            rows = rows
                .checked_add(child_count)
                .ok_or_else(|| vector_io(invalid_vector("vector level row count overflow")))?;
        }
        let end = (rows as u64)
            .checked_mul(stride as u64)
            .and_then(|size| rows_start.checked_add(size))
            .filter(|end| *end <= self.file_len && rows as usize <= bound)
            .ok_or_else(|| vector_io(invalid_vector("truncated vector rows")))?;
        Ok(VectorLevel {
            clusters,
            rows,
            rows_start,
            end,
            _memory,
        })
    }
}

struct VectorLevel {
    clusters: Vec<ClusterHeader>,
    rows: u32,
    rows_start: u64,
    end: u64,
    _memory: MemoryReservation,
}

fn invalid_vector(message: &'static str) -> io::Error {
    io::Error::new(io::ErrorKind::InvalidData, message)
}

/// Quantization method for embeddings.
#[derive(Clone, Copy, Default, Debug, PartialEq, Deserialize, Serialize)]
pub enum Quantization {
    /// Affine Scalar Quantization (SQ) f32 to i8 (8 bit per dimension).
    /// Affine quantization (or asymmetric quantization) maps high-precision floating-point numbers (e.g., FP32) to lower-precision integers (e.g., INT8)
    /// by linearly transforming them using a scaling factor and a zero-point offset.
    ScalarQuantizationI8,
    /// TurboQuant Quantization (TQ) f32 to i8 (8 bit per dimension).
    /// This implementation uses Fast Walsh-Hadamard Transform (FWHT) instead of Gram-Schmidt orthogonalization, and Quantized Johnson-Lindenstrauss (QJL) transformation.
    /// Random rotations and scalar quantization trade precision for a smaller representation.
    /// Measure recall and latency on the application's vectors and queries when choosing a method.
    TurboQuantI8,
    /// no quantization, keep f32
    #[default]
    None,
}

impl fmt::Display for Quantization {
    fn fmt(&self, f: &mut fmt::Formatter) -> fmt::Result {
        match *self {
            Quantization::None => write!(f, "None"),
            Quantization::ScalarQuantizationI8 => write!(f, "ScalarQuantizationI8"),
            Quantization::TurboQuantI8 => write!(f, "TurboQuantI8"),
        }
    }
}

/// Vector configuration. Embeddings and document segmentation are supplied by callers.
/// The serialized `External` configuration is retained for existing external-vector indexes.
#[derive(Clone, Default, Debug, PartialEq, Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
pub enum Inference {
    /// External inference
    External {
        /// Number of dimensions for the embeddings.
        dimensions: usize,
        /// Data type for embeddings.
        precision: Precision,
        /// Quantization method for embeddings.
        quantization: Quantization,
        /// Similarity metric to use for comparing embeddings, e.g. cosine similarity or euclidean distance.
        /// This should be the same similarity metric that was used during the training of the embedding model.
        similarity: VectorSimilarity,
    },
    /// No inference
    #[default]
    None,
}

/// Validate external-vector configuration before creating any index files.
pub fn validate_vector_schema(inference: &Inference, schema: &[crate::index::SchemaField]) -> Result<(), String> {
    let fields: Vec<_> = schema.iter().filter(|field| field.index_vector).collect();
    match inference {
        Inference::None if fields.is_empty() => Ok(()),
        Inference::None => Err("vector fields require External inference configuration".into()),
        Inference::External { dimensions, precision, quantization, .. } => {
            if *dimensions == 0 || dimensions.checked_next_power_of_two().and_then(|n| n.checked_mul(4)).is_none() {
                return Err("vector dimensions must be positive and fit the supported address space".into());
            }
            if *precision == Precision::None || (*precision == Precision::I8 && *quantization != Quantization::None) {
                return Err("vectors require F32 or I8 precision; I8 requires quantization None".into());
            }
            if fields.is_empty() || fields.iter().any(|f| !matches!(f.field_type, FieldType::Json | FieldType::Binary)) {
                return Err("External inference requires vector fields of type Json or Binary".into());
            }
            Ok(())
        }
    }
}

/// Validate caller-supplied values before normalization, quantization or indexing.
/// Euclidean F32 requires max(abs(value)) * N <= sqrt(f32::MAX) / 32,
/// where N is the dimension count (next power of two for TurboQuant).
/// Record's existing maximum of 4096 dimensions is unchanged.
pub fn validate_embedding(inference: &Inference, embedding: &Embedding) -> Result<(), String> {
    let Inference::External { dimensions, precision, similarity, quantization } = inference else {
        return Err("vector search requires External inference configuration".into());
    };
    let (len, norm) = match (precision, embedding) {
        (Precision::F32, Embedding::F32(values)) => {
            if values.iter().any(|v| !v.is_finite()) { return Err("vector values must be finite".into()); }
            if *similarity == VectorSimilarity::Euclidean {
                let width = if *quantization == Quantization::TurboQuantI8 {
                    dimensions.checked_next_power_of_two()
                        .ok_or_else(|| "vector dimensions exceed supported address space".to_string())?
                } else { *dimensions };
                validate_euclidean_f32(values, width)?;
            }
            (values.len(), values.iter().map(|v| v * v).sum::<f32>())
        }
        (Precision::I8, Embedding::I8(values)) => (values.len(), values.iter().map(|v| (*v as f32).powi(2)).sum::<f32>()),
        _ => return Err("vector precision does not match index configuration".into()),
    };
    if len != *dimensions { return Err(format!("vector dimensions must be {dimensions}, got {len}")); }
    if !norm.is_finite() { return Err("vector magnitude exceeds F32 range".into()); }
    if *similarity == VectorSimilarity::Cosine && norm == 0.0 { return Err("cosine vector must have a nonzero norm".into()); }
    Ok(())
}

// Let a=max|x| and N be the stored width (including TurboQuant padding).
// With N<=4096 (the existing Record budget), B=N*a²<=MAX/(1024*N).
// Raw squared distances are <16B even with conservative rounding bounds.
// SQ is pinned non-affine for new Records: |q|<=128, scale≈a/127 gives
// reconstructed norms <1.017B. TQ has at most 12 FWHT stages; rotation/norm
// rounding and |q|<=128 give reconstructed norms <32.065B and distances
// <132B+1, including its 1e-8 scale floor. These are well below MAX.
// Integer dot/norm sums are bounded by 16384*4096. No score clipping or
// unchecked narrowing is used, and the squared-distance units are unchanged.
pub(crate) fn validate_euclidean_f32(values: &[f32], width: usize) -> Result<(), String> {
    if values.iter().any(|value| !value.is_finite()) {
        return Err("vector values must be finite".into());
    }
    let max = values.iter().fold(0.0f32, |max, value| max.max(value.abs()));
    if f64::from(max) * width as f64 > f64::from(f32::MAX).sqrt() / 32.0 {
        return Err("euclidean vector magnitude exceeds the safe F32 arithmetic range".into());
    }
    Ok(())
}

/// Parse JSON arrays or base64 network-order vectors and validate their values.
pub fn parse_external_embedding(value: &Value, inference: &Inference) -> Result<Embedding, String> {
    let Inference::External { dimensions, precision, .. } = inference else {
        return Err("vector search requires External inference configuration".into());
    };
    let embedding = match value {
        Value::Array(_) => embedding_from_json(value, *precision, *dimensions),
        Value::String(encoded) => {
            let bytes = decode_bytes_from_base64_string(encoded).map_err(|_| "invalid base64 vector".to_string())?;
            embedding_from_bytes_be(&bytes, *precision, *dimensions, *IS_SYSTEM_LE)
        }
        _ => return Err("vector must be a numeric array or base64 string".into()),
    }.ok_or_else(|| format!("invalid vector: expected {dimensions} values with precision {precision}"))?;
    validate_embedding(inference, &embedding)?;
    Ok(embedding)
}

/// Pure schema validation used by Record planning.
/// It deliberately does not normalize or mutate original caller values.
pub(crate) fn validate_vectors_in_schema<'a>(
    inference: &Inference,
    fields: impl Iterator<Item = &'a crate::index::SchemaField>,
    document: &Document,
) -> Result<(), String> {
    for field in fields.filter(|f| f.index_vector) {
        // Missing vectors are pending enrichment, never zero-vector placeholders.
        let Some(value) = document.get(&field.field) else { continue; };
        if !matches!((&field.field_type, value), (FieldType::Json, Value::Array(_)) | (FieldType::Binary, Value::String(_))) {
            return Err(format!("invalid vector field type: {}", field.field));
        }
        parse_external_embedding(value, inference).map_err(|e| format!("{}: {e}", field.field))?;
    }
    Ok(())
}

pub(crate) fn normalize_external_cosine(
    embedding: &mut Embedding,
    inference: &Inference,
    similarity: VectorSimilarity,
    is_simd: bool,
) {
    if similarity == VectorSimilarity::Cosine
        && matches!(inference, Inference::External { .. })
        && let Embedding::F32(values) = embedding
    {
        if is_simd {
            unsafe { normalize_f32_simd(values); }
        } else {
            normalize_f32(values);
        }
    }
}

pub(crate) fn score_normalization(is_i8: bool, quantization: Quantization, similarity: VectorSimilarity) -> f32 {
    if is_i8 && (quantization == Quantization::None
        || (quantization == Quantization::ScalarQuantizationI8 && similarity == VectorSimilarity::Cosine))
    {
        SIMILARITY_NORMALIZATION_64_I8
    } else {
        1.0
    }
}

pub(crate) fn uses_vector_scale(quantization: Quantization, similarity: VectorSimilarity) -> bool {
    quantization != Quantization::None
        && (similarity != VectorSimilarity::Cosine || quantization == Quantization::TurboQuantI8)
}

pub(crate) fn validate_query_vector(inference: &Inference, mode: &crate::search::SearchMode, embedding: Option<&Embedding>) -> Result<(), String> {
    use crate::search::SearchMode;
    match mode {
        SearchMode::Lexical => Ok(()),
        SearchMode::Vector { similarity_threshold, .. } | SearchMode::Hybrid { similarity_threshold, .. } => {
            if similarity_threshold.is_some_and(|v| !v.is_finite()) { return Err("similarity threshold must be finite".into()); }
            validate_embedding(inference, embedding.ok_or_else(|| "Vector and Hybrid search require query_vector".to_string())?)
        }
    }
}

impl fmt::Display for Inference {
    fn fmt(&self, f: &mut fmt::Formatter) -> fmt::Result {
        match self {
            Inference::External {
                dimensions: _,
                precision: _,
                quantization: _,
                similarity: _,
            } => write!(f, "External"),
            Inference::None => write!(f, "None"),
        }
    }
}

#[derive(Clone)]
struct Item {
    doc_id: usize,
    field_id: u32,
    chunk_id: u32,
    cluster_id: u32,
    level_id: u32,
    cluster_score: f32,
    score: f32,
}

#[derive(Clone)]
pub(crate) struct TopK<'a> {
    keys: Option<&'a [String]>,
    items: Vec<Item>,
    len: usize,
    k: usize,
    similarity_threshold_precalculated: f32,
    result_count_total: usize,
    observed_vector_count: usize,
    lowest_similarity_score: f32,
    // Conservative complete worst-key bound. Replacements and duplicate score
    // increases only improve the true worst key, so an older bound stays safe.
    worst_rank_bound: Option<(f32, usize)>,
    #[cfg(test)]
    full_scans: usize,
}

impl<'a> TopK<'a> {
    pub(crate) fn charge_selection(&self, work: Option<&QueryWork>) -> Result<(), RecordError> {
        if let Some(work) = work {
            // push can scan every retained item, plus two rank comparisons.
            work.charge(self.len + 2)?;
        }
        Ok(())
    }

    pub(crate) fn new(
        k: usize,
        similarity_threshold_option: Option<f32>,
        vector_similarity: VectorSimilarity,
        similarity_normalization: f32,
    ) -> Self {
        Self {
            keys: None,
            items: vec![
                Item {
                    doc_id: 0,
                    field_id: 0,
                    chunk_id: 0,
                    cluster_id: 0,
                    level_id: 0,
                    cluster_score: f32::MIN,
                    score: f32::MIN
                };
                k
            ],
            len: 0,
            k,
            result_count_total: 0,
            similarity_threshold_precalculated: if let Some(similarity_threshold) =
                similarity_threshold_option
            {
                match vector_similarity {
                    VectorSimilarity::Dot => {
                        ((similarity_threshold * 2.0) - 1.0) / similarity_normalization
                    }
                    VectorSimilarity::Cosine => {
                        ((similarity_threshold * 2.0) - 1.0) / similarity_normalization
                    }
                    VectorSimilarity::Euclidean => -similarity_threshold,
                }
            } else {
                f32::MIN
            },
            observed_vector_count: 0,
            lowest_similarity_score: f32::MIN,
            worst_rank_bound: None,
            #[cfg(test)]
            full_scans: 0,
        }
    }

    pub(crate) fn with_keys(mut self, keys: &'a [String]) -> Self {
        self.keys = Some(keys);
        self
    }

    #[allow(clippy::too_many_arguments)]
    #[inline(always)]
    pub(crate) fn push(
        &mut self,
        doc_id: usize,
        field_id: u32,
        chunk_id: u32,
        cluster_id: u32,
        level_id: u32,
        cluster_score: f32,
        score: f32,
    ) -> bool {
        self.observed_vector_count += 1;

        if self.k == 0 || score.is_nan()
            || score < self.similarity_threshold_precalculated
            || (self.len == self.k && score < self.lowest_similarity_score)
        {
            return false;
        }

        self.result_count_total += 1;

        // Keep the existing count/threshold semantics; this additional rejection
        // changes only selection work, not scores or candidate membership.
        if self.len == self.k && self.worst_rank_bound.is_some_and(|(bound_score, bound_id)|
            crate::active::rank_with_keys(self.keys, score, doc_id, bound_score, bound_id).is_le()) {
            return false;
        }

        if self.len < self.k {
            let new_item = Item {
                doc_id,
                field_id,
                chunk_id,
                cluster_id,
                level_id,
                cluster_score,
                score,
            };
            for item in self.items.iter_mut().take(self.len) {
                if item.doc_id == doc_id {
                    if score > item.score {
                        item.score = score;
                        item.field_id = field_id;
                        item.chunk_id = chunk_id;
                        item.cluster_id = cluster_id;
                        item.level_id = level_id;
                        item.cluster_score = cluster_score;
                    }
                    return true;
                }
            }

            self.items[self.len] = new_item;
            self.len += 1;
            return true;
        }

        #[cfg(test)]
        { self.full_scans += 1; }
        let mut min_i = 0;
        let mut min_v = self.items[0].score;
        let mut min_id = self.items[0].doc_id;
        for (i, item) in self.items.iter_mut().enumerate().take(self.len) {
            if item.doc_id == doc_id {
                if score > item.score {
                    item.score = score;
                    item.field_id = field_id;
                    item.chunk_id = chunk_id;
                    item.cluster_id = cluster_id;
                    item.level_id = level_id;
                    item.cluster_score = cluster_score;
                }
                return true;
            }

            if crate::active::rank_with_keys(self.keys, item.score, item.doc_id, min_v, min_id).is_lt() {
                min_v = item.score;
                min_id = item.doc_id;
                min_i = i;
            }
        }

        self.worst_rank_bound = Some((min_v, min_id));
        if crate::active::rank_with_keys(self.keys, score, doc_id, min_v, min_id).is_gt() {
            self.lowest_similarity_score = min_v;
            self.items[min_i] = Item {
                doc_id,
                field_id,
                chunk_id,
                cluster_id,
                level_id,
                cluster_score,
                score,
            };
            true
        } else {
            false
        }
    }
    pub(crate) fn into_result(
        mut self,
        similarity: VectorSimilarity,
        normalization: f32,
        work: Option<&QueryWork>,
    ) -> Result<ResultObject, RecordError> {
        let keys = self.keys;
        let compare = |a: &Item, b: &Item| {
            crate::active::rank_with_keys(keys, b.score, b.doc_id, a.score, a.doc_id)
        };
        let items = &mut self.items[..self.len];
        if let Some(work) = work {
            crate::search::sort_with_work(items, work, compare)?;
            work.charge(items.len())?;
        } else {
            items.sort_by(compare);
        }
        #[cfg(feature = "vb")]
        let scale = |score: f32| if similarity == VectorSimilarity::Euclidean {
            -score
        } else {
            ((score * normalization) + 1.0) * 0.5
        };
        #[cfg(not(feature = "vb"))]
        let _ = (similarity, normalization);
        let results = items.iter().map(|item| min_heap::Result {
            doc_id: item.doc_id,
            score: item.score,
            #[cfg(feature = "vb")]
            field_id: item.field_id,
            #[cfg(feature = "vb")]
            chunk_id: item.chunk_id,
            #[cfg(feature = "vb")]
            level_id: item.level_id,
            #[cfg(feature = "vb")]
            cluster_id: item.cluster_id,
            #[cfg(feature = "vb")]
            cluster_score: scale(item.cluster_score),
            #[cfg(feature = "vb")]
            vector_score: scale(item.score),
            #[cfg(feature = "vb")]
            lexical_score: 0.0,
            #[cfg(feature = "vb")]
            source: ResultSource::Vector,
        }).collect();
        Ok(ResultObject {
            results,
            result_count: self.len,
            result_count_total: self.result_count_total,
            observed_vector_count: self.observed_vector_count,
            ..Default::default()
        })
    }
}


impl VectorSegment {
    pub(crate) async fn index_vector_segment(&mut self, doc_id: usize, document: &Document) {
        if !self.is_vector_indexing {
            return;
        }

        let doc_id = (doc_id & 0xFFFF) as u16;

        let schema = self.indexed_schema_vec.clone();
        for schema_field in schema.iter() {
            if schema_field.index_vector
                && let Some(field_value) = document.get(&schema_field.field)
            {
                match schema_field.field_type {
                    FieldType::Json => {
                        if let Some(mut embedding) = embedding_from_json(
                            field_value,
                            self.vector_precision,
                            self.vector_dimensions_original,
                        ) {
                            normalize_external_cosine(&mut embedding, &self.meta.inference,
                                self.vector_similarity, self.is_simd);

                            let (scale, norm, zero_point, sum_q) = if (self.quantization
                                == Quantization::ScalarQuantizationI8
                                || self.quantization == Quantization::TurboQuantI8)
                                && let Embedding::F32(ref fvecs) = embedding
                            {
                                match (self.vector_similarity, self.quantization, self.is_simd) {
                                    (
                                        VectorSimilarity::Cosine,
                                        Quantization::ScalarQuantizationI8,
                                        true,
                                    ) => {
                                        embedding = unsafe { quantize_f32_to_i8_simd(fvecs) };

                                        (1.0, 0.0, 0, 0)
                                    }
                                    (
                                        VectorSimilarity::Cosine,
                                        Quantization::ScalarQuantizationI8,
                                        false,
                                    ) => {
                                        embedding = quantize_f32_to_i8(fvecs);
                                        (1.0, 0.0, 0, 0)
                                    }

                                    (
                                        VectorSimilarity::Dot,
                                        Quantization::ScalarQuantizationI8,
                                        true,
                                    ) => {
                                        let quantized_vector =
                                            QuantizedVector::new_scale_simd(fvecs);
                                        embedding = Embedding::I8(quantized_vector.data);
                                        (
                                            quantized_vector.scale,
                                            quantized_vector.norm,
                                            quantized_vector.zero_point,
                                            quantized_vector.sum_q,
                                        )
                                    }
                                    (
                                        VectorSimilarity::Dot,
                                        Quantization::ScalarQuantizationI8,
                                        false,
                                    ) => {
                                        let quantized_vector = QuantizedVector::new_scale(fvecs);
                                        embedding = Embedding::I8(quantized_vector.data);
                                        (
                                            quantized_vector.scale,
                                            quantized_vector.norm,
                                            quantized_vector.zero_point,
                                            quantized_vector.sum_q,
                                        )
                                    }

                                    (
                                        VectorSimilarity::Euclidean,
                                        Quantization::ScalarQuantizationI8,
                                        true,
                                    ) => {
                                        let non_affine = if self.min_vector_value == f32::MAX {
                                            fvecs
                                                .iter()
                                                .any(|x| x.fract() != 0.0 || *x < 0.0 || *x > 255.0)
                                        } else {
                                            self.max_vector_value == f32::MIN
                                        };

                                        let quantized_vector = if non_affine {
                                            self.min_vector_value = 0.0;
                                            QuantizedVector::new_scale_norm_simd(fvecs)
                                        } else {
                                            QuantizedVector::new_scale_norm_affine_simd(
                                                &mut self.min_vector_value,
                                                &mut self.max_vector_value,
                                                fvecs,
                                            )
                                        };

                                        embedding = Embedding::I8(quantized_vector.data);
                                        (
                                            quantized_vector.scale,
                                            quantized_vector.norm,
                                            quantized_vector.zero_point,
                                            quantized_vector.sum_q,
                                        )
                                    }

                                    (_, Quantization::TurboQuantI8, true) => {
                                        let quantized_vector =
                                            self.turbo_quant.quantize_f32_i8_simd(fvecs);

                                        embedding = Embedding::I8(quantized_vector.data);
                                        (
                                            quantized_vector.scale,
                                            quantized_vector.norm,
                                            quantized_vector.zero_point,
                                            quantized_vector.sum_q,
                                        )
                                    }

                                    (
                                        VectorSimilarity::Euclidean,
                                        Quantization::ScalarQuantizationI8,
                                        false,
                                    ) => {
                                        let non_affine = if self.min_vector_value == f32::MAX {
                                            fvecs
                                                .iter()
                                                .any(|x| x.fract() != 0.0 || *x < 0.0 || *x > 255.0)
                                        } else {
                                            self.max_vector_value == f32::MIN
                                        };
                                        let quantized_vector = if non_affine {
                                            self.min_vector_value = 0.0;
                                            QuantizedVector::new_scale_norm(fvecs)
                                        } else {
                                            QuantizedVector::new_scale_norm_affine(
                                                &mut self.min_vector_value,
                                                &mut self.max_vector_value,
                                                fvecs,
                                            )
                                        };

                                        embedding = Embedding::I8(quantized_vector.data);
                                        (
                                            quantized_vector.scale,
                                            quantized_vector.norm,
                                            quantized_vector.zero_point,
                                            quantized_vector.sum_q,
                                        )
                                    }

                                    (_, Quantization::TurboQuantI8, false) => {
                                        let quantized_vector =
                                            self.turbo_quant.quantize_f32_i8(fvecs);

                                        embedding = Embedding::I8(quantized_vector.data);
                                        (
                                            quantized_vector.scale,
                                            quantized_vector.norm,
                                            quantized_vector.zero_point,
                                            quantized_vector.sum_q,
                                        )
                                    }
                                    (_, Quantization::None, _) => (0.0, 0.0, 0, 0),
                                }
                            } else {
                                (0.0, 0.0, 0, 0)
                            };

                            let record = ParentMedoid {
                                medoid_index: 0,
                                similarity: 0.0,
                                is_medoid: false,

                                doc_id,
                                field_id: schema_field.indexed_field_id as u32,
                                chunk_id: 0,
                                scale,
                                norm,
                                zero_point,
                                sum_q,
                                embedding,
                            };
                            self.block_vector_buffer.push(record);
                            self.indexed_vector_count += 1;
                        }
                    }

                    FieldType::Binary => {
                        if let Ok(string_base64) =
                            serde_json::from_value::<String>(field_value.clone())
                            && let Ok(bytes) = decode_bytes_from_base64_string(&string_base64)
                            && let Some(mut embedding) = embedding_from_bytes_be(
                                &bytes,
                                self.vector_precision,
                                self.vector_dimensions_original,
                                *IS_SYSTEM_LE,
                            )
                        {
                            normalize_external_cosine(&mut embedding, &self.meta.inference,
                                self.vector_similarity, self.is_simd);

                            let (scale, norm, zero_point, sum_q) = if (self.quantization
                                == Quantization::ScalarQuantizationI8
                                || self.quantization == Quantization::TurboQuantI8)
                                && let Embedding::F32(ref fvecs) = embedding
                            {
                                match (self.vector_similarity, self.quantization, self.is_simd) {
                                    (
                                        VectorSimilarity::Cosine,
                                        Quantization::ScalarQuantizationI8,
                                        true,
                                    ) => {
                                        embedding = unsafe { quantize_f32_to_i8_simd(fvecs) };

                                        (1.0, 0.0, 0, 0)
                                    }

                                    (
                                        VectorSimilarity::Cosine,
                                        Quantization::ScalarQuantizationI8,
                                        false,
                                    ) => {
                                        embedding = quantize_f32_to_i8(fvecs);

                                        (1.0, 0.0, 0, 0)
                                    }

                                    (
                                        VectorSimilarity::Dot,
                                        Quantization::ScalarQuantizationI8,
                                        true,
                                    ) => {
                                        let quantized_vector =
                                            QuantizedVector::new_scale_simd(fvecs);

                                        embedding = Embedding::I8(quantized_vector.data);
                                        (
                                            quantized_vector.scale,
                                            quantized_vector.norm,
                                            quantized_vector.zero_point,
                                            quantized_vector.sum_q,
                                        )
                                    }
                                    (
                                        VectorSimilarity::Dot,
                                        Quantization::ScalarQuantizationI8,
                                        false,
                                    ) => {
                                        let quantized_vector = QuantizedVector::new_scale(fvecs);

                                        embedding = Embedding::I8(quantized_vector.data);
                                        (
                                            quantized_vector.scale,
                                            quantized_vector.norm,
                                            quantized_vector.zero_point,
                                            quantized_vector.sum_q,
                                        )
                                    }

                                    (
                                        VectorSimilarity::Euclidean,
                                        Quantization::ScalarQuantizationI8,
                                        true,
                                    ) => {
                                        let non_affine = if self.min_vector_value == f32::MAX {
                                            fvecs
                                                .iter()
                                                .any(|x| x.fract() != 0.0 || *x < 0.0 || *x > 255.0)
                                        } else {
                                            self.max_vector_value == f32::MIN
                                        };
                                        let quantized_vector = if non_affine {
                                            self.min_vector_value = 0.0;
                                            QuantizedVector::new_scale_norm_simd(fvecs)
                                        } else {
                                            QuantizedVector::new_scale_norm_affine_simd(
                                                &mut self.min_vector_value,
                                                &mut self.max_vector_value,
                                                fvecs,
                                            )
                                        };

                                        embedding = Embedding::I8(quantized_vector.data);
                                        (
                                            quantized_vector.scale,
                                            quantized_vector.norm,
                                            quantized_vector.zero_point,
                                            quantized_vector.sum_q,
                                        )
                                    }

                                    (_, Quantization::TurboQuantI8, true) => {
                                        let quantized_vector =
                                            self.turbo_quant.quantize_f32_i8_simd(fvecs);

                                        embedding = Embedding::I8(quantized_vector.data);
                                        (
                                            quantized_vector.scale,
                                            quantized_vector.norm,
                                            quantized_vector.zero_point,
                                            quantized_vector.sum_q,
                                        )
                                    }

                                    (
                                        VectorSimilarity::Euclidean,
                                        Quantization::ScalarQuantizationI8,
                                        false,
                                    ) => {
                                        let non_affine = if self.min_vector_value == f32::MAX {
                                            fvecs
                                                .iter()
                                                .any(|x| x.fract() != 0.0 || *x < 0.0 || *x > 255.0)
                                        } else {
                                            self.max_vector_value == f32::MIN
                                        };
                                        let quantized_vector = if non_affine {
                                            self.min_vector_value = 0.0;
                                            QuantizedVector::new_scale_norm(fvecs)
                                        } else {
                                            QuantizedVector::new_scale_norm_affine(
                                                &mut self.min_vector_value,
                                                &mut self.max_vector_value,
                                                fvecs,
                                            )
                                        };

                                        embedding = Embedding::I8(quantized_vector.data);
                                        (
                                            quantized_vector.scale,
                                            quantized_vector.norm,
                                            quantized_vector.zero_point,
                                            quantized_vector.sum_q,
                                        )
                                    }

                                    (_, Quantization::TurboQuantI8, false) => {
                                        let quantized_vector =
                                            self.turbo_quant.quantize_f32_i8(fvecs);

                                        embedding = Embedding::I8(quantized_vector.data);
                                        (
                                            quantized_vector.scale,
                                            quantized_vector.norm,
                                            quantized_vector.zero_point,
                                            quantized_vector.sum_q,
                                        )
                                    }
                                    (_, Quantization::None, _) => (0.0, 0.0, 0, 0),
                                }
                            } else {
                                (0.0, 0.0, 0, 0)
                            };

                            let record = ParentMedoid {
                                medoid_index: 0,
                                similarity: 0.0,
                                is_medoid: false,

                                doc_id,
                                field_id: schema_field.indexed_field_id as u32,
                                chunk_id: 0,
                                scale,
                                norm,
                                zero_point,
                                sum_q,
                                embedding,
                            };
                            self.block_vector_buffer.push(record);
                            self.indexed_vector_count += 1;
                        }
                    }

                    _ => {}
                }
            };
        }
    }

    fn vector_layout(&self) -> (Precision, usize) {
        let precision = if self.quantization != Quantization::None {
            Precision::I8
        } else {
            self.vector_precision
        };
        let width = if precision == Precision::F32 { 4 } else { 1 };
        (
            precision,
            size_of::<VectorHeader>() + self.vector_dimensions * width,
        )
    }

    /// Join two frozen, single-block components without recomputing embeddings
    /// or clusters. Their headers describe disjoint runs of unchanged vectors.
    pub(crate) fn copy_frozen_vectors(&mut self, sources: [&Self; 2], ordinals: &[Vec<u16>; 2]) -> Result<(), RecordError> {
        if !self.is_vector_indexing { return Ok(()); }
        let (precision, stride) = self.vector_layout();
        let mut levels = Vec::new();
        for source in sources {
            if source.vector_levels != 1 || !source.block_vector_buffer.is_empty()
                || source.vector_layout() != (precision, stride)
                || source.min_vector_value != self.min_vector_value || source.max_vector_value != self.max_vector_value {
                return Err(RecordError::Busy);
            }
            let mut reader = VectorBlock::new(&source.vector_file)?;
            let level = reader.read_level(&source.vector_file, 0, stride, source.indexed_vector_count, None)?;
            if level.rows as usize != source.indexed_vector_count || level.clusters.len() != source.indexed_cluster_count {
                return Err(vector_io(invalid_vector("frozen vector counters mismatch")));
            }
            levels.push((reader, level));
        }
        let clusters = levels.iter().flat_map(|(_, level)| &level.clusters).filter(|cluster| cluster.child_count != 0);
        let cluster_count = clusters.clone().count();
        let cluster_count_header = u32::try_from(cluster_count).map_err(|_| RecordError::Busy)?;
        self.vector_file.write_all(&cluster_count_header.to_le_bytes()).map_err(vector_io)?;
        for cluster in clusters {
            self.vector_file.write_all(&cluster.child_count.to_le_bytes()).map_err(vector_io)?;
        }
        for (source, (reader, level)) in levels.iter_mut().enumerate() {
            for row in 0..level.rows {
                let offset = level.rows_start + u64::from(row) * stride as u64;
                let bytes = reader.read(&sources[source].vector_file, offset, stride).map_err(vector_io)?;
                let mut header = *read_record(bytes, self.vector_dimensions, precision).header;
                let ordinal = usize::from(header.doc_id);
                header.doc_id = *ordinals[source].get(ordinal)
                    .ok_or_else(|| vector_io(invalid_vector("unmapped source vector row")))?;
                self.vector_file.write_all(bytes_of(&header)).map_err(vector_io)?;
                self.vector_file.write_all(&bytes[size_of::<VectorHeader>()..]).map_err(vector_io)?;
            }
        }
        self.indexed_vector_count = levels.iter().map(|(_, level)| level.rows as usize).sum();
        self.indexed_cluster_count = cluster_count;
        self.vector_file.sync_all().map_err(vector_io)?;
        Ok(())
    }

    pub(crate) fn validate_vectors(&self) -> Result<(), RecordError> {
        if !self.is_vector_indexing {
            return Ok(());
        }
        let (precision, stride) = self.vector_layout();
        let mut buffer = VectorBlock::new(&self.vector_file)?;
        let mut offset = 0;
        let mut last = 0;
        let mut vectors = 0usize;
        let mut clusters = 0usize;
        let euclidean = self.vector_similarity == VectorSimilarity::Euclidean
            && self.vector_precision == Precision::F32;
        if euclidean
            && self.quantization == Quantization::ScalarQuantizationI8
            && self.max_vector_value != f32::MIN
        {
            validate_euclidean_f32(
                &[self.min_vector_value, self.max_vector_value],
                self.vector_dimensions,
            )
            .map_err(RecordError::Rejected)?;
            if self.min_vector_value > self.max_vector_value {
                return Err(RecordError::Rejected(
                    "invalid euclidean quantization range".into(),
                ));
            }
        }
        for _ in 0..self.vector_levels {
            last = offset;
            let level =
                buffer.read_level(&self.vector_file, offset, stride, self.indexed_vector_count, None)?;
            clusters = clusters
                .checked_add(level.clusters.len())
                .ok_or_else(|| vector_io(invalid_vector("vector count overflow")))?;
            vectors = vectors
                .checked_add(level.rows as usize)
                .ok_or_else(|| vector_io(invalid_vector("vector count overflow")))?;
            if euclidean {
                for row in 0..level.rows {
                    let row_offset = level.rows_start + u64::from(row) * stride as u64;
                    let bytes = buffer
                        .read(&self.vector_file, row_offset, stride)
                        .map_err(vector_io)?;
                    self.validate_euclidean_row(read_record(
                        bytes,
                        self.vector_dimensions,
                        precision,
                    ))?;
                }
            }
            offset = level.end;
        }
        if vectors != self.indexed_vector_count
            || clusters != self.indexed_cluster_count
            || (self.vector_levels > 0 && last != self.last_level_vector_file_start_pos)
        {
            return Err(vector_io(invalid_vector(
                "vector component counters mismatch",
            )));
        }
        Ok(())
    }

    fn validate_euclidean_row(&self, row: VectorRecordView<'_>) -> Result<(), RecordError> {
        let width = self.vector_dimensions;
        match row.embedding {
            EmbeddingView::F32(values) => {
                validate_euclidean_f32(values, width).map_err(RecordError::Rejected)
            }
            EmbeddingView::I8(_) => {
                let scale = f64::from(row.header.scale);
                let norm = f64::from(row.header.norm);
                let zero = i64::from(row.header.zero_point).abs();
                let sum = i64::from(row.header.sum_q).abs();
                // Bound every reconstructed coordinate, including affine correction.
                let bound = width as f64 * (128 + zero).pow(2) as f64 * scale * scale;
                if !scale.is_finite()
                    || scale < 0.0
                    || !norm.is_finite()
                    || norm < 0.0
                    || zero > 128
                    || sum > 128 * width as i64
                    || norm > f64::from(f32::MAX) / 16.0
                    || bound > f64::from(f32::MAX) / 16.0
                {
                    return Err(RecordError::Rejected(
                        "euclidean component exceeds the safe F32 arithmetic range".into(),
                    ));
                }
                Ok(())
            }
        }
    }

    pub(crate) async fn commit_vector_shard(&mut self) -> io::Result<()> {
        if self.is_last_level_incomplete {
            let (vector_type, vector_size) = self.vector_layout();
            let mut buffer = VectorBlock::new(&self.vector_file).map_err(io::Error::other)?;
            let level = buffer
                .read_level(
                    &self.vector_file,
                    self.last_level_vector_file_start_pos,
                    vector_size,
                    self.indexed_vector_count,
                    None,
                )
                .map_err(io::Error::other)?;
            self.indexed_cluster_count = self
                .indexed_cluster_count
                .checked_sub(level.clusters.len())
                .ok_or_else(|| invalid_vector("vector cluster count underflow"))?;
            for row in 0..level.rows {
                let offset = level.rows_start + u64::from(row) * vector_size as u64;
                let record = read_record(
                    buffer.read(&self.vector_file, offset, vector_size)?,
                    self.vector_dimensions,
                    vector_type,
                );
                self.block_vector_buffer.push(ParentMedoid {
                    medoid_index: 0,
                    similarity: 0.0,
                    is_medoid: false,

                    doc_id: record.header.doc_id,
                    field_id: record.header.field_id,
                    chunk_id: record.header.chunk_id,
                    scale: record.header.scale,
                    norm: record.header.norm,
                    zero_point: record.header.zero_point,
                    sum_q: record.header.sum_q,
                    embedding: match record.embedding {
                        EmbeddingView::I8(e) => Embedding::I8(e.to_vec()),
                        EmbeddingView::F32(e) => Embedding::F32(e.to_vec()),
                    },
                });
            }

            self.vector_file
                .seek(SeekFrom::Start(self.last_level_vector_file_start_pos))?;
        } else {
            self.last_level_vector_file_start_pos = self.vector_file.stream_position()?;
        }

        let enable_clustering = if let Clustering::Fixed(size) = self.meta.clustering {
            size > 1 && self.block_vector_buffer.len() >= 100
        } else if let Clustering::None = self.meta.clustering {
            false
        } else {
            self.block_vector_buffer.len() >= 100
        };

        let medoids = if enable_clustering {
            self.cluster_vector_shard(true).await
        } else {
            vec![Medoid {
                medoid_index: 0,
                child_count: self.block_vector_buffer.len(),
            }]
        };
        self.indexed_cluster_count += medoids.len();

        let mut header = [0u8; 4];
        header[..4].copy_from_slice(&(medoids.len() as u32).to_le_bytes());
        self.vector_file.write_all(&header)?;

        for medoid in medoids.iter() {
            header[..4].copy_from_slice(&(medoid.child_count as u32).to_le_bytes());
            self.vector_file.write_all(&header)?;
        }

        for record in self.block_vector_buffer.iter() {
            let vec_bytes: &[u8] = match &record.embedding {
                Embedding::F32(v) => cast_slice(v.as_slice()),
                Embedding::I8(v) => cast_slice(v.as_slice()),
            };

            let header = VectorHeader {
                doc_id: record.doc_id,
                field_id: record.field_id,
                chunk_id: record.chunk_id,
                scale: record.scale,
                norm: record.norm,
                zero_point: record.zero_point,
                sum_q: record.sum_q,
            };

            let header_bytes = bytes_of(&header);
            self.vector_file.write_all(header_bytes)?;
            self.vector_file.write_all(vec_bytes)?;
        }
        self.block_vector_buffer.clear();

        self.vector_file.flush()?;
        self.vector_file.sync_all()?;
        Ok(())
    }


}

#[allow(clippy::too_many_arguments)]
#[allow(async_fn_in_trait)]
pub(crate) trait SearchVectorSegment {
    async fn search_vector_segment(
        &self,
        query_vector: Option<(Embedding, f32, f32, i16, i32)>,
        length: usize,
        include_uncommitted: bool,
        similarity_threshold: Option<f32>,
        cluster_search: AnnMode,
        field_filter: Vec<String>,
        facet_filter: Vec<FacetFilter>,
        work: Option<&QueryWork>,
        selected: Option<SelectedVectorRows<'_>>,
        shared_matches: Option<&mut Option<FacetMatches>>,
    ) -> Result<ResultObject, RecordError>;
}

/// Ordinary appends extend the buffer. A component commit can rewrite its
/// incomplete level and move buffered vectors into the file.
#[derive(Clone, Copy)]
pub(crate) struct VectorPrefix {
    committed_docs: usize,
    indexed_vectors: usize,
    buffered_vectors: usize,
}

impl VectorPrefix {
    pub(crate) fn capture(shard: &VectorSegment) -> Self {
        Self {
            committed_docs: shard.committed_doc_count,
            indexed_vectors: shard.indexed_vector_count,
            buffered_vectors: shard.block_vector_buffer.len(),
        }
    }

    fn check(self, shard: &VectorSegment) -> Result<(), RecordError> {
        if self.committed_docs != shard.committed_doc_count
            || self.buffered_vectors > shard.block_vector_buffer.len()
        {
            return Err(RecordError::Busy);
        }
        Ok(())
    }
}

#[derive(Clone, Copy)]
pub(crate) struct SelectedVectorRows<'a> {
    pub(crate) contains: &'a (dyn Fn(usize) -> bool + Sync),
    pub(crate) facets: &'a crate::metadata_filter::PinnedFacets,
    pub(crate) prefix: Option<VectorPrefix>,
}

/// Defines the source of search results, which can be lexical, vector-based, or a hybrid of both.
#[derive(Clone, Copy, Debug, Deserialize, Serialize, Default)]
pub enum ResultSource {
    /// Results obtained from traditional lexical search methods, such as BM25.
    #[default]
    Lexical,
    /// Results obtained from vector-based search methods, such as ANN or exhaustive search.
    Vector,
    /// Results obtained from a combination of both lexical and vector-based search methods.
    Hybrid,
}

impl VectorSegment {
    #[allow(clippy::too_many_arguments)]
    fn search_vector_segment_uncommitted(
        &self,
        query_simd: &QuerySimd,
        query_embedding: &Embedding,
        scale: f32,
        norm: f32,
        zero_point: i16,
        sum_q: i32,
        vector_similarity: &VectorSimilarity,
        field_filter_set: &AHashSet<u16>,
        rejects_facet: &mut impl FnMut(usize) -> Result<bool, RecordError>,
        top_k: &mut TopK<'_>,
        work: Option<(&QueryWork, usize)>,
        ann_work: Option<&QueryWork>,
        selected: Option<SelectedVectorRows<'_>>,
        buffered_vectors: usize,
    ) -> Result<(), RecordError> {
        let level_id = if self.is_last_level_incomplete {
            self.vector_levels - 1
        } else { self.vector_levels };
        let enable_scale = uses_vector_scale(self.quantization, self.vector_similarity);

        let non_affine = self.max_vector_value == f32::MIN;

        for record in &self.block_vector_buffer[..buffered_vectors] {
            if let Some((work, row_cost)) = work { work.charge(row_cost)?; }
            #[cfg(test)]
            if let Some((work, _)) = work {
                work.vector_visits.tail_members.fetch_add(1, std::sync::atomic::Ordering::Relaxed);
            }
            let doc_id = (level_id << 16) | (record.doc_id as usize);
            if !selected.map_or_else(|| !self.is_deleted(doc_id), |rows| (rows.contains)(doc_id))
                || rejects_facet(doc_id)? {
                continue;
            }
            if field_filter_set.is_empty() || field_filter_set.contains(&(record.field_id as u16)) {
                if let Some(work) = ann_work { work.charge(self.vector_dimensions.div_ceil(64))?; }
                top_k.charge_selection(ann_work)?;
                let scale_norm = if enable_scale {
                    Some((
                        scale,
                        norm,
                        zero_point,
                        sum_q,
                        record.scale,
                        record.norm,
                        record.zero_point,
                        record.sum_q,
                    ))
                } else {
                    None
                };
                let similarity = if self.is_simd {
                    unsafe {
                        similarity_embedding_simd(
                            query_simd,
                            &record.embedding,
                            scale_norm,
                            *vector_similarity,
                            self.quantization,
                            non_affine,
                        )
                    }
                } else {
                    similarity_embedding(
                        query_embedding,
                        &record.embedding,
                        scale_norm,
                        *vector_similarity,
                        self.quantization,
                        non_affine,
                    )
                };
                let doc_id = (level_id << 16) | (record.doc_id as usize);
                top_k.push(
                    doc_id,
                    record.field_id,
                    record.chunk_id,
                    0,
                    level_id as u32,
                    0.0,
                    similarity,
                );
            }
        }
        Ok(())
    }
}
impl SearchVectorSegment for VectorSegmentArc {
    async fn search_vector_segment(
        &self,
        query_vector: Option<(Embedding, f32, f32, i16, i32)>,
        length: usize,
        include_uncommitted: bool,
        similarity_threshold: Option<f32>,
        ann_mode: AnnMode,
        field_filter: Vec<String>,
        facet_filter: Vec<FacetFilter>,
        work: Option<&QueryWork>,
        selected: Option<SelectedVectorRows<'_>>,
        shared_matches: Option<&mut Option<FacetMatches>>,
    ) -> Result<ResultObject, RecordError> {
        let shard_ref = self.read().await;
        if shard_ref.failed { return Err(RecordError::RecoveryRequired); }
        let prefix = selected.and_then(|rows| rows.prefix);
        if let Some(prefix) = prefix { prefix.check(&shard_ref)?; }
        let indexed_vectors = prefix.map_or(shard_ref.indexed_vector_count, |cut| cut.indexed_vectors);
        let buffered_vectors = prefix.map_or(shard_ref.block_vector_buffer.len(), |cut| cut.buffered_vectors);
        if let Some(work) = work { work.charge(1)?; }
        let ann_work = work.filter(|_| ann_mode != AnnMode::All);
        let _strict_workspace = if let Some(work) = work {
            let bytes = if selected.is_some() { 0 } else {
                crate::metadata_filter::metered_workspace_bytes(&shard_ref, &facet_filter, work)?
            };
            let bytes = bytes.checked_add((length as u64).saturating_mul(256))
                .ok_or_else(|| RecordError::Rejected("vector workspace budget overflow".into()))?;
            Some(admit_memory(bytes, Scope::current().as_ref())?)
        } else { None };
        let facet_filter = if selected.is_some() {
            Vec::new()
        } else {
            compile_filters(&shard_ref, &facet_filter).map_err(RecordError::Rejected)?
        };
        // Reserve each scanned row's full compiled filter cost, including
        // string ID binary searches even if the row is rejected early.
        let row_cost = work.map_or(0, |_| 1 + selected.map_or_else(
            || crate::metadata_filter::filter_work(&facet_filter), |rows| rows.facets.cost,
        ));
        let mut observed_cluster_count = 0;

        let non_affine = shard_ref.max_vector_value == f32::MIN;

        if !shard_ref.is_vector_indexing || indexed_vectors == 0 {
            return Ok(ResultObject::default());
        }

        let mut field_filter_set: AHashSet<u16> = AHashSet::new();
        for item in field_filter.iter() {
            match shard_ref.schema_map.get(item) {
                Some(value) => {
                    if value.index_vector {
                        field_filter_set.insert(value.indexed_field_id as u16);
                    }
                }
                None => {
                    log::warn!("field not found: {}", item)
                }
            }
        }

        let vector_similarity = shard_ref.vector_similarity;
        let vector_dimensions = shard_ref.vector_dimensions;
        let (vector_type, vector_size) = shard_ref.vector_layout();
        if let Some(work) = ann_work {
            work.charge(length.saturating_add(vector_dimensions.div_ceil(64)))?;
        }

        let query_embedding = query_vector.unwrap();

        let query_simd = QuerySimd::for_dispatch(&query_embedding.0, shard_ref.is_simd);

        // Only raw I8 and scalar-quantized cosine use the fixed 127^2 scale.
        // F32 and scale-restored quantized similarities use floating-point units.
        let similarity_normalization = score_normalization(
            vector_type == Precision::I8, shard_ref.quantization, vector_similarity,
        );
        let mut top_k = TopK::new(length, similarity_threshold, vector_similarity, similarity_normalization);
        top_k.keys = shard_ref.active.as_ref().map(|active| active.keys.as_slice());
        let mut matches = shared_matches.and_then(|matches| {
            *matches = FacetMatches::new(shard_ref.indexed_doc_count);
            matches.as_mut()
        });
        let mut facets = selected.map_or_else(
            || FacetReader::batched(&shard_ref, matches.is_some()), |rows| rows.facets.reader(),
        );
        let mut rejects_facet = |ordinal| match selected {
            Some(rows) => rows.facets.accepts(&mut facets, ordinal).map(|accepted| !accepted),
            None => FacetMatches::rejects(matches.as_deref_mut(), &mut facets, &shard_ref.facets, &facet_filter, ordinal),
        };

        if include_uncommitted && shard_ref.uncommitted && buffered_vectors > 0
        {
            shard_ref
                .search_vector_segment_uncommitted(
                    &query_simd,
                    &query_embedding.0,
                    query_embedding.1,
                    query_embedding.2,
                    query_embedding.3,
                    query_embedding.4,
                    &vector_similarity,
                    &field_filter_set,
                    &mut rejects_facet,
                    &mut top_k,
                    work.map(|work| (work, row_cost)),
                    ann_work,
                    selected,
                    buffered_vectors,
                )?;
        }

        let mut offset = 0;
        let mut buffer = if shard_ref.vector_levels > 0 { Some(VectorBlock::new(&shard_ref.vector_file)?) } else { None };
        for level_id in 0..shard_ref.vector_levels {
            let buffer = buffer.as_mut().expect("published vector levels have a read window");
            let level = buffer.read_level(&shard_ref.vector_file, offset, vector_size, indexed_vectors, work)?;
            let clusters = &level.clusters;
            let (n_probe, cluster_similarity_threshold) = match ann_mode {
                AnnMode::All => (clusters.len(), None),
                AnnMode::Similaritythreshold(threshold) => (clusters.len(), Some(threshold)),
                AnnMode::Nprobe(n_probe) => (n_probe.min(clusters.len()), None),
                AnnMode::NprobeSimilaritythreshold(n_probe, threshold) => {
                    (n_probe.min(clusters.len()), Some(threshold))
                }
            };

            let enable_scale = uses_vector_scale(shard_ref.quantization, shard_ref.vector_similarity);
            let selected_clusters: Vec<(u32, u32, f32, ClusterHeader)> = if ann_mode != AnnMode::All
            {
                if let Some(work) = ann_work { work.charge(n_probe)?; }
                let mut top_k_medoid =
                    TopK::new(n_probe, cluster_similarity_threshold, vector_similarity, similarity_normalization);
                for (cluster_id, cluster) in clusters.iter().enumerate() {
                    if cluster.child_count == 0 { continue; }
                    if let Some(work) = ann_work { work.charge(1 + vector_dimensions.div_ceil(64))?; }
                    top_k_medoid.charge_selection(ann_work)?;
                    #[cfg(test)]
                    if let Some(work) = work {
                        work.vector_visits.medoids.fetch_add(1, std::sync::atomic::Ordering::Relaxed);
                    }
                    let medoid_offset = level.rows_start + u64::from(cluster.start_index) * vector_size as u64;
                    let medoid_record = read_record(
                        buffer.read(&shard_ref.vector_file, medoid_offset, vector_size).map_err(vector_io)?,
                        vector_dimensions,
                        vector_type,
                    );

                    let scale_norm = if enable_scale {
                        Some((
                            query_embedding.1,
                            query_embedding.2,
                            query_embedding.3,
                            query_embedding.4,
                            medoid_record.header.scale,
                            medoid_record.header.norm,
                            medoid_record.header.zero_point,
                            medoid_record.header.sum_q,
                        ))
                    } else {
                        None
                    };
                    let similarity = if shard_ref.is_simd {
                        unsafe {
                            similarity_embedding_view_simd(
                                &query_simd,
                                &medoid_record.embedding,
                                scale_norm,
                                vector_similarity,
                                shard_ref.quantization,
                                non_affine,
                            )
                        }
                    } else {
                        similarity_embedding_view(
                            &query_embedding.0,
                            &medoid_record.embedding,
                            scale_norm,
                            vector_similarity,
                            shard_ref.quantization,
                            non_affine,
                        )
                    };

                    top_k_medoid.push(
                        cluster_id,
                        0,
                        0,
                        cluster_id as u32,
                        level_id as u32,
                        similarity,
                        similarity,
                    );
                }

                let medoids = &mut top_k_medoid.items[..top_k_medoid.len];
                let compare = |a: &Item, b: &Item| min_heap::rank_ordering(b.score, b.doc_id, a.score, a.doc_id);
                if let Some(work) = ann_work {
                    #[cfg(test)]
                    work.vector_visits.remaining_after_medoids.store(work.remaining(), std::sync::atomic::Ordering::Relaxed);
                    crate::search::sort_with_work(medoids, work, compare)?;
                    work.charge(medoids.len())?;
                } else {
                    medoids.sort_by(compare);
                }

                let num_cluster = top_k_medoid.len;

                top_k_medoid.items[..num_cluster]
                    .iter()
                    .map(|item| {
                        (
                            item.cluster_id,
                            item.level_id,
                            item.cluster_score,
                            clusters[item.doc_id],
                        )
                    })
                    .collect()
            } else {
                clusters
                    .iter()
                    .map(|cluster| (0, level_id as u32, 0.0, *cluster))
                    .collect()
            };

            observed_cluster_count += selected_clusters.len();
            #[cfg(test)]
            if let Some(work) = work {
                work.vector_visits.clusters.fetch_add(selected_clusters.len(), std::sync::atomic::Ordering::Relaxed);
            }

            let _zero_hit_count = 0;
            for (cluster_id, _level_id2, cluster_score, cluster) in selected_clusters.iter() {
                let cluster_vectors_count = cluster.child_count as usize;

                let cluster_offset = level.rows_start + u64::from(cluster.start_index) * vector_size as u64;

                unsafe {
                    for i in 0..cluster_vectors_count {
                        if let Some(work) = work { work.charge(row_cost)?; }
                        #[cfg(test)]
                        if let Some(work) = work {
                            work.vector_visits.sealed_members.fetch_add(1, std::sync::atomic::Ordering::Relaxed);
                        }
                        let record = read_record(
                            buffer.read(&shard_ref.vector_file, cluster_offset + i as u64 * vector_size as u64, vector_size).map_err(vector_io)?,
                            vector_dimensions,
                            vector_type,
                        );

                        let doc_id = (level_id << 16) | (record.header.doc_id as usize);
                        if !selected.map_or_else(|| !shard_ref.is_deleted(doc_id), |rows| (rows.contains)(doc_id))
                            || rejects_facet(doc_id)?
                        {
                            continue;
                        }

                        if field_filter_set.is_empty()
                            || field_filter_set.contains(&(record.header.field_id as u16))
                        {
                            if let Some(work) = ann_work { work.charge(vector_dimensions.div_ceil(64))?; }
                            top_k.charge_selection(ann_work)?;
                            let scale_norm = if enable_scale {
                                Some((
                                    query_embedding.1,
                                    query_embedding.2,
                                    query_embedding.3,
                                    query_embedding.4,
                                    record.header.scale,
                                    record.header.norm,
                                    record.header.zero_point,
                                    record.header.sum_q,
                                ))
                            } else {
                                None
                            };
                            let similarity = if shard_ref.is_simd {
                                similarity_embedding_view_simd(
                                    &query_simd,
                                    &record.embedding,
                                    scale_norm,
                                    vector_similarity,
                                    shard_ref.quantization,
                                    non_affine,
                                )
                            } else {
                                similarity_embedding_view(
                                    &query_embedding.0,
                                    &record.embedding,
                                    scale_norm,
                                    vector_similarity,
                                    shard_ref.quantization,
                                    non_affine,
                                )
                            };

                            let doc_id = (level_id << 16) | (record.header.doc_id as usize);

                            if selected.is_some() || !shard_ref.is_deleted(doc_id)
                            {
                                top_k.push(
                                    doc_id,
                                    record.header.field_id,
                                    record.header.chunk_id,
                                    *cluster_id,
                                    level_id as u32,
                                    *cluster_score,
                                    similarity,
                                );
                            }
                        }
                    }
                }
            }

            offset = level.end;
        }

        if let Some(work) = work { work.charge(0)?; }
        let mut result_object = top_k.into_result(vector_similarity, similarity_normalization, ann_work)?;
        result_object.observed_cluster_count = observed_cluster_count;
        Ok(result_object)
    }
}

#[cfg(test)]
mod stable_ranking_tests {
    use super::*;

    #[test]
    fn stable_vector_topk_keeps_lowest_ids_across_input_orders() {
        // More ties than K, including a full heap and its cached rejection bound.
        for order in [ (0..97).collect::<Vec<_>>(), (0..97).rev().collect(),
            (0..97).map(|i| (i * 37) % 97).collect() ] {
            let mut top = TopK::new(7, None, VectorSimilarity::Dot, 1.0);
            for id in order { top.push(id, 0, 0, 0, 0, 1.0, 1.0); }
            top.items[..top.len].sort_by_key(|x| x.doc_id);
            assert_eq!(top.items[..top.len].iter().map(|x| x.doc_id).collect::<Vec<_>>(), (0..7).collect::<Vec<_>>());
        }
    }

    #[test]
    fn stable_vector_bound_matches_exhaustive_topk_and_rejects_dense_ties() {
        let mut dense = TopK::new(100, None, VectorSimilarity::Dot, 1.0);
        for id in 0..70000 { dense.push(id, 0, 0, 0, 0, 1.0, 1.0); }
        assert_eq!(dense.full_scans, 1, "equal higher IDs need no O(K) scan");
        assert_eq!(dense.result_count_total, 70000, "preserve first-fix counts");
        for k in [1, 7, 100] {
            let mut top = TopK::new(k, None, VectorSimilarity::Dot, 1.0);
            let mut oracle = std::collections::BTreeMap::<usize, f32>::new();
            for step in 0..3000 {
                let id = (step * 37) % 131;
                let score = if step % 19 == 0 { -0.0 } else { ((step * 17) % 11) as f32 };
                top.push(id, 0, 0, 0, 0, score, score);
                oracle.entry(id).and_modify(|s| *s = s.max(score)).or_insert(score);
                let mut expected: Vec<_> = oracle.iter().map(|(&id,&score)| (score,id)).collect();
                expected.sort_by(|a,b| min_heap::rank_ordering(b.0,b.1,a.0,a.1));
                expected.truncate(k);
                let mut actual: Vec<_> = top.items[..top.len].iter().map(|x| (x.score,x.doc_id)).collect();
                actual.sort_by(|a,b| min_heap::rank_ordering(b.0,b.1,a.0,a.1));
                assert_eq!(actual, expected, "step={step} K={k}");
            }
        }
    }

    #[test]
    fn stable_vector_topk_signed_zero_duplicates_and_threshold() {
        let mut top = TopK::new(2, None, VectorSimilarity::Dot, 1.0);
        for (id, score) in [(9, 0.0), (8, -0.0), (7, 0.0), (6, -0.0), (7, 1.0)] {
            top.push(id, 0, 0, 0, 0, score, score);
        }
        let mut ids = top.items[..top.len].iter().map(|x| x.doc_id).collect::<Vec<_>>();
        ids.sort(); assert_eq!(ids, vec![6, 7]);
        assert!(!top.push(0, 0, 0, 0, 0, 0.0, f32::NAN));
        let mut empty = TopK::new(0, None, VectorSimilarity::Dot, 1.0);
        assert!(!empty.push(0, 0, 0, 0, 0, 1.0, 1.0));
        let mut threshold = TopK::new(2, Some(0.5), VectorSimilarity::Dot, 1.0);
        assert!(!threshold.push(0, 0, 0, 0, 0, -1.0, -1.0));
        assert!(threshold.push(1, 0, 0, 0, 0, 0.0, 0.0));
    }
}
