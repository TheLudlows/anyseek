//! Record-only query execution: native lexical postings, existing vector/metadata
//! component, possibly lagging native prefixes, and one global rank fusion.
use super::*;
use std::{borrow::Cow, cmp::Ordering};
use crate::{
    component::{FacetReader, RetrievalSegment, VectorSegment},
    index::{SchemaField, VectorIndexArc},
    metadata_filter::{FacetMatches, PinnedFacets},
    min_heap::{Result as SearchHit, SortKey},
    search::{
        ChannelExplanation, FacetFilter, QueryType, QueryWork, ResultObject, ResultSort, ResultSortIndex,
        ResultType, RrfOptions, SearchMode, prepare_vector, rrf_contribution,
    },
    vector::{Embedding, SearchVectorSegment},
};

pub(in crate::record) const MAX_OVERLAY_ROWS: usize = 128;
pub(in crate::record) const MAX_OVERLAY_BYTES: usize = 2 * 1024 * 1024;

impl super::super::Inner {
    pub(in crate::record) fn ordinary_tail_rows<'a>(
        &'a self,
        recent: &'a super::super::state_values::RecentRows,
        segment_count: usize,
    ) -> impl Iterator<Item = Result<&'a super::super::state_memory::Shared<super::super::Record>, RecordError>> + Clone {
        // Slot zero is the successor to the common frozen publication. Walk
        // its reserved ordinals, including those queued in either consumer.
        self.ordinals.iter().enumerate().step_by(segment_count).take(self.index.submitted_tail_rows())
            .filter(|(address, id)| self.locations.get(id.as_str()) == Some(address))
            .map(|(_, id)| recent.get(id.as_str()).filter(|row| row.document.is_some())
                .ok_or_else(|| storage("mutable WAL row missing from the selected Record directory")))
    }
}

/// The native readers selected while the Record cut is still held by its caller.
pub(in crate::record) struct PinnedCorpus {
    index: VectorIndexArc,
    cut: Cut,
    snapshots: Vec<Arc<Snapshot>>,
    metadata: Option<PinnedMetadata>,
    wal_tail: Option<WalTail>,
    _memory: crate::resources::MemoryReservation,
}

struct PinnedMetadata {
    selections: Vec<LiveSelection>,
    facets: Vec<Option<Arc<PinnedFacets>>>,
    vectors: Option<PinnedVectors>,
    memory: Arc<crate::resources::MemoryReservation>,
}

struct PinnedVectors {
    prefixes: Vec<crate::vector::VectorPrefix>,
    query_bounds: (f32, f32),
}

/// The authoritative, already-applied WAL tail after the selected index prefix.
pub(in crate::record) struct WalTail {
    index_seq: u64,
    live_count: usize,
    rows: Vec<super::super::state_memory::Shared<super::super::Record>>,
    facets: Vec<FacetFilter>,
    temporal: Vec<FacetFilter>,
    accepted: Vec<bool>,
    _memory: Option<crate::resources::MemoryReservation>,
}

impl WalTail {
    pub(in crate::record) fn capture(
        inner: &super::super::Inner,
        index_seq: u64,
        segment_count: usize,
        facets: Vec<FacetFilter>,
        temporal: Vec<FacetFilter>,
        work: &QueryWork,
    ) -> Result<Self, RecordError> {
        let recent = inner.state.records.recent_rows()?;
        work.charge(recent.size())?;
        let rows = recent.values().filter(|row| {
            row.document.is_some() && inner.locations.get(&row.record_id)
                .is_some_and(|address| address % segment_count == 0)
        }).cloned().collect::<Vec<_>>();
        Ok(Self { index_seq, live_count: inner.locations.len(), rows, facets, temporal, accepted: Vec::new(), _memory: None })
    }

    pub(in crate::record) fn capture_ordinary(
        inner: &super::super::Inner,
        index_seq: u64,
        segment_count: usize,
        facets: Vec<FacetFilter>,
        temporal: Vec<FacetFilter>,
    ) -> Result<Option<Self>, RecordError> {
        let count = inner.index.submitted_tail_rows();
        if count > MAX_OVERLAY_ROWS {
            return Ok(None);
        }
        let recent = inner.state.records.recent_rows()?;
        let selected = inner.ordinary_tail_rows(&recent, segment_count);
        let mut bytes = 0usize;
        for row in selected.clone() {
            let Some(total) = bytes.checked_add(row?.wire_bytes()).filter(|n| *n <= MAX_OVERLAY_BYTES) else {
                return Ok(None);
            };
            bytes = total;
        }
        let memory = crate::record::build_budget::admit_memory(
            (bytes + count * size_of::<super::super::state_memory::Shared<super::super::Record>>()) as u64,
            crate::resources::Scope::current().as_ref(),
        )?;
        let rows = selected.map(|row| row.cloned()).collect::<Result<Vec<_>, _>>()?;
        Ok(Some(Self { index_seq, live_count: inner.locations.len(), rows, facets, temporal, accepted: Vec::new(), _memory: Some(memory) }))
    }

    fn accepts(&self, ordinal: usize, evaluation: u64, work: Option<&QueryWork>) -> Result<bool, RecordError> {
        if let Some(&accepted) = self.accepted.get(ordinal) {
            return Ok(accepted);
        }
        let row = &self.rows[ordinal];
        let document = row.document.as_ref().ok_or_else(|| storage("WAL live row has no document"))?;
        Ok(super::super::temporal::visible(row, evaluation)
            && super::super::temporal::matches_indexed_time(&self.temporal, &row.temporal, row.ingested_at_ms)
            && crate::metadata_filter::matches_document(document, &self.facets, |cost| {
                work.map_or(Ok(()), |work| work.charge(cost))
            })?)
    }
}

impl PinnedCorpus {
    pub(in crate::record) async fn capture(
        index: &VectorIndexArc,
        cut: Cut,
        pin_metadata: Option<(&[FacetFilter], Option<&QueryWork>)>,
        wal_tail: Option<WalTail>,
        lexical: bool,
        current_vectors: bool,
    ) -> Result<Self, RecordError> {
        let root = index.read().await;
        let bytes = size_of::<Arc<Snapshot>>() * root.segments.len();
        let memory = crate::record::build_budget::admit_memory(
            bytes as u64,
            crate::resources::Scope::current().as_ref(),
        )?;
        let first = usize::from(wal_tail.is_some());
        let segments = &root.segments[first..];
        let mut snapshots = Vec::with_capacity(root.segments.len());
        if lexical || wal_tail.is_some() {
            for segment in segments {
                snapshots.push(segment.lexical.snapshot().await?);
            }
        }
        let metadata = if let Some((filters, work)) = pin_metadata {
            let scope = crate::resources::Scope::current();
            // The frozen path shares published membership pages. Only the
            // bounded fallback joins identities and allocates ordinal sets.
            let memory = crate::record::build_budget::admit_memory(
                (root.segments.len() * 512 + runtime::MUTABLE_TAIL_UPDATES * 128) as u64,
                scope.as_ref(),
            )?;
            let shards = futures::future::join_all(segments.iter().map(|segment| segment.vector.read())).await;
            if shards.iter().any(|shard| shard.failed) {
                return Err(RecordError::RecoveryRequired);
            }
            let active = shards.iter().map(|shard| {
                let active = shard.active.as_ref().ok_or_else(|| storage("native metadata statistics absent"))?;
                if active.revisions.len() != active.keys.len() {
                    return Err(storage("vector revision identities missing"));
                }
                Ok(active)
            }).collect::<Result<Vec<_>, RecordError>>()?;
            if let Some(work) = work {
                work.charge(segments.len())?;
            }
            let snapshots_for_membership = (!snapshots.is_empty()).then_some(snapshots.as_slice());
            let mut selections = capture_aligned(segments, snapshots_for_membership, &active, true, work)?
                .ok_or(RecordError::Busy)?;
            let mut facets = shards.iter().map(|shard| PinnedFacets::capture(shard, filters, work).map(Arc::new).map(Some))
                .collect::<Result<Vec<_>, _>>()?;
            if let Some(tail) = &wal_tail {
                // Each post-seal write retires its previous physical row
                // before publishing the Record. Published masks retain exactly
                // the unchanged frozen rows, even when either consumer stalls.
                // A merge builds a snapshot later than the frozen cut, but
                // it only replaces verified source identities and values.
                if tail.index_seq > cut.sequence
                    || selections.iter().map(LiveSelection::len).sum::<usize>() + tail.rows.len()
                        != tail.live_count
                    || snapshots.iter().any(|snapshot| snapshot.cut.sequence > cut.sequence)
                {
                    return Err(RecordError::Busy);
                }
                let template = match snapshots.first() {
                    Some(snapshot) => snapshot.clone(),
                    None => root.segments[0].lexical.snapshot().await?,
                };
                snapshots.insert(0, template);
                selections.insert(0, LiveSelection::Ordinals(Arc::default()));
                facets.insert(0, None);
            }
            let vectors = current_vectors.then(|| PinnedVectors {
                prefixes: shards.iter().map(|shard| crate::vector::VectorPrefix::capture(shard)).collect(),
                query_bounds: (shards[0].min_vector_value, shards[0].max_vector_value),
            });
            Some(PinnedMetadata { selections, facets, vectors, memory: Arc::new(memory) })
        } else {
            None
        };
        Ok(Self { index: index.clone(), cut, snapshots, metadata, wal_tail, _memory: memory })
    }

    pub(in crate::record) fn pins_metadata(&self) -> bool {
        self.metadata.is_some()
    }

    pub(in crate::record) fn live_count(&self) -> Option<usize> {
        let first_indexed = usize::from(self.wal_tail.is_some());
        self.metadata.as_ref().map(|metadata| {
            metadata.selections.iter().skip(first_indexed).map(LiveSelection::len).sum::<usize>()
                + self.wal_tail.as_ref().map_or(0, |tail| tail.rows.len())
        })
    }

    pub(in crate::record) fn uses_wal_tail(&self) -> bool {
        self.wal_tail.is_some()
    }

    pub(in crate::record) fn pins_current_vectors(&self) -> bool {
        self.metadata.as_ref().is_some_and(|metadata| metadata.vectors.is_some())
    }

    pub(in crate::record) fn matches_candidate(&self, address: usize, identity: &Identity) -> bool {
        if !self.snapshots.is_empty() {
            return self.identity_at(address).as_deref() == Some(identity);
        }
        // Vector-only recall has no dependency on the lexical consumer. The
        // handle resolves the identity at the immutable physical ordinal.
        self.metadata.as_ref().is_some_and(|metadata| {
            let segments = metadata.selections.len();
            metadata.selections[address % segments].contains(&(address / segments))
        })
    }

    pub(in crate::record) async fn materialize_wal_tail(&mut self, work: Option<&QueryWork>) -> Result<(), RecordError> {
        let Some(tail) = &mut self.wal_tail else { return Ok(()) };
        let runtime = self.index.read().await.segments[0].lexical.clone();
        let template = &self.snapshots[0];
        let scope = crate::resources::Scope::current();
        let memory = crate::record::build_budget::admit_memory(
            65536 + tail.rows.len() as u64 * 256, scope.as_ref(),
        )?;
        let index = NativeIndex::create_in_ram(template.searcher.schema().clone());
        let reader: tantivy::IndexReader = index
            .reader_builder().reload_policy(ReloadPolicy::Manual).try_into().map_err(storage)?;
        let manifest = Manifest {
            source_ordinals: None,
            format: FORMAT,
            engine: ENGINE.to_owned(),
            cut: self.cut,
            fields: (*template.names).clone(),
            identities: Vec::new(),
        };
        let base = Arc::new(Snapshot::from_searcher(
            reader.searcher(), &manifest, (*template.fields).clone(), 0, memory,
        )?);
        let mut rows = Vec::with_capacity(tail.rows.len());
        for (ordinal, row) in tail.rows.iter().enumerate() {
            if let Some(work) = work {
                work.charge(1 + row.wire_bytes().div_ceil(64))?;
            }
            let document = row.document.as_ref().ok_or_else(|| storage("WAL live row has no document"))?;
            tail.accepted.push(tail.accepts(ordinal, self.cut.evaluation_time_ms, work)?);
            let identity = Identity { id: row.record_id.clone(), version: row.version, revision: self.cut.sequence };
            let reservation = memory::Reservation::new(document, &runtime.config, &row.record_id)?;
            rows.push(memory::Row::analyze(identity, document, &runtime.config, &runtime.analyzer, reservation).await?);
        }
        self.snapshots[0] = runtime::Runtime::with_delta(&base, &rows)?;
        self.metadata.as_mut().expect("WAL tail pins metadata").selections[0] =
            LiveSelection::Ordinals(Arc::new((0..rows.len()).collect()));
        Ok(())
    }

    pub(in crate::record) fn identity_at(&self, address: usize) -> Option<Cow<'_, Identity>> {
        let segments = self.snapshots.len();
        let slot = address.checked_rem(segments)?;
        let ordinal = address / segments;
        if let Some(tail) = self.wal_tail.as_ref().filter(|_| slot == 0) {
            let row = tail.rows.get(ordinal)?;
            return Some(Cow::Owned(Identity {
                id: row.record_id.clone(), version: row.version, revision: self.cut.sequence,
            }));
        }
        self.snapshots.get(slot)?
            .identities.0.get(address / segments).map(Arc::as_ref)
            .map(Cow::Borrowed)
    }

    pub(in crate::record) async fn search_vector(
        &self,
        query: Embedding,
        ann_mode: crate::vector_similarity::AnnMode,
        limit: usize,
        work: Arc<QueryWork>,
    ) -> Result<ResultObject, RecordError> {
        self.score_vectors(query, ann_mode, limit, None, &[], Some(work))
            .await.map(|(result, _)| result)
    }

    /// Score the pinned native prefix and the committed records that replace
    /// the mutable segment. Keep per-segment counts for ordinary hybrid recall.
    async fn score_vectors(
        &self,
        query: Embedding,
        ann_mode: crate::vector_similarity::AnnMode,
        limit: usize,
        threshold: Option<f32>,
        fields: &[String],
        meter: Option<Arc<QueryWork>>,
    ) -> Result<(ResultObject, Vec<usize>), RecordError> {
        use crate::vector::{Inference, Precision, Quantization, SelectedVectorRows, TopK, score_normalization, uses_vector_scale};
        use crate::vector_similarity::{QuerySimd, TurboQuant, similarity_embedding, similarity_embedding_simd};

        let work = meter.as_deref();
        let tail = self.wal_tail.as_ref();
        let metadata = self.metadata.as_ref().expect("pinned vector membership");
        let root = self.index.read().await;
        let inference = &root.meta.inference;
        let Inference::External { dimensions, precision, quantization, similarity } = inference else {
            return Err(RecordError::Busy);
        };
        let ann = ann_mode != crate::vector_similarity::AnnMode::All;
        let ann_work = work.filter(|_| ann);
        if ann_work.is_some() && (*precision != Precision::F32 || *quantization != Quantization::None) {
            return Err(RecordError::Busy);
        }
        crate::vector::validate_embedding(inference, &query).map_err(RecordError::Rejected)?;
        let n = root.segments.len();
        let width = if *quantization == Quantization::TurboQuantI8 {
            TurboQuant::next_power_of_two(*dimensions)
        } else { *dimensions };
        let units = 1 + width.div_ceil(64);
        let encoding_units = match quantization {
            Quantization::None => 0,
            Quantization::ScalarQuantizationI8 => units,
            Quantization::TurboQuantI8 => units * (1 + width.ilog2() as usize),
        };
        let charge = |units| work.map_or(Ok(()), |work| work.charge(units));
        if tail.is_some() {
            charge(units.saturating_mul(n + 1).saturating_add(encoding_units))?;
        } else if ann {
            charge(2 * dimensions.div_ceil(64) + n.saturating_mul(units))?;
        }
        let memory = Arc::new(crate::record::build_budget::admit_memory(
            (n * (limit * 256 + width * size_of::<f32>())
                + tail.map_or(0, |tail| tail.rows.len() * 128
                    + tail.rows.iter().map(|row| row.record_id.len()).sum::<usize>()
                    + usize::from(encoding_units > 0) * width * 2 * size_of::<f32>())) as u64,
            crate::resources::Scope::current().as_ref(),
        )?);
        let query = prepare_vector(
            &root, query, metadata.vectors.as_ref().map(|vectors| vectors.query_bounds),
        );
        #[cfg(test)]
        if work.is_none() { super::super::query_test_gate().await; }
        let include_uncommitted = tail.is_none();
        // Empty captured segments cannot contribute even if a later write
        // advances their physical vector layout.
        let segments = root.segments.iter().enumerate().skip(usize::from(tail.is_some()))
            .filter(|(slot, _)| !metadata.selections[*slot].is_empty());
        let parallel = work.is_none() && segments.clone().take(2).count() > 1;
        let jobs = segments.map(|(slot, segment)| {
            let vector = segment.vector.clone();
            let query = query.clone();
            let ann_mode = ann_mode.clone();
            let selected = metadata.selections[slot].clone();
            let facets = metadata.facets[slot].as_ref().expect("captured vector facets").clone();
            let prefix = metadata.vectors.as_ref().map(|vectors| vectors.prefixes[slot]);
            let fields = fields.to_vec();
            let work = meter.clone();
            let memory = memory.clone();
            let membership = metadata.memory.clone();
            async move {
                // A running task keeps these leases through its final scan
                // poll even when cancellation drops the request's JoinSet.
                let (_memory, _membership) = (memory, membership);
                let contains = |ordinal| selected.contains(&ordinal);
                let mut scored = vector.search_vector_segment(
                    Some(query), limit, include_uncommitted, threshold,
                    ann_mode, fields, vec![], work.as_deref(),
                    Some(SelectedVectorRows { contains: &contains, facets: &facets, prefix }),
                    None,
                ).await?;
                for hit in &mut scored.results {
                    hit.doc_id = hit.doc_id * n + slot;
                }
                Ok::<_, RecordError>((slot, scored))
            }
        });
        let mut channels = if parallel {
            // A native scan performs synchronous reads while holding its
            // segment read lock. Independent workers let those scans overlap.
            // JoinSet aborts pending work when the caller drops the query.
            const CONCURRENT_VECTOR_SCANS: usize = 4;
            let mut jobs = jobs;
            let mut running = tokio::task::JoinSet::new();
            let mut channels = Vec::new();
            loop {
                for job in jobs.by_ref().take(CONCURRENT_VECTOR_SCANS - running.len()) {
                    running.spawn_on(
                        crate::resources::lifecycle::track(crate::resources::inherit(job)),
                        crate::INDEX_RUNTIME.handle(),
                    );
                }
                let Some(channel) = running.join_next().await else { break };
                channels.push(channel.map_err(storage)?.value?);
            }
            channels.sort_unstable_by_key(|(slot, _)| *slot);
            channels
        } else {
            // Metered requests keep positioned reads on their existing owner.
            futures::future::try_join_all(jobs).await?
        };
        if let Some(tail) = tail {
            let (query, scale, norm, zero_point, sum_q) = query;
            let query_simd = QuerySimd::for_dispatch(&query, root.is_simd);
            let scaled = uses_vector_scale(*quantization, *similarity);
            let normalization = score_normalization(matches!(query, Embedding::I8(_)), *quantization, *similarity);
            let keys = tail.rows.iter().map(|row| row.record_id.clone()).collect::<Vec<_>>();
            let mut top = TopK::new(limit, threshold, *similarity, normalization).with_keys(&keys);
            let select_fields = fields.iter().any(|name| root.schema_map.get(name).is_some_and(|field| field.index_vector));
            let mut selected_fields = root.schema_map.values().filter(|field| {
                field.index_vector && (!select_fields || fields.contains(&field.field))
            }).collect::<Vec<_>>();
            selected_fields.sort_by_key(|field| field.indexed_field_id);
            for (ordinal, row) in tail.rows.iter().enumerate() {
                charge(1)?;
                if !tail.accepts(ordinal, self.cut.evaluation_time_ms, work)? {
                    continue;
                }
                let document = row.document.as_ref().ok_or_else(|| storage("WAL live row has no document"))?;
                for field in &selected_fields {
                    let Some(value) = document.get(&field.field) else { continue };
                    charge(units + encoding_units)?;
                    top.charge_selection(work)?;
                    let embedding = crate::vector::parse_external_embedding(value, inference).map_err(storage)?;
                    // Record tails encode vectors in the non-affine mode.
                    let (embedding, row_scale, row_norm, row_zero_point, row_sum_q) =
                        prepare_vector(&root, embedding, None);
                    let scales = scaled.then_some((scale, norm, zero_point, sum_q,
                        row_scale, row_norm, row_zero_point, row_sum_q));
                    let score = if root.is_simd {
                        unsafe { similarity_embedding_simd(&query_simd, &embedding, scales, *similarity, *quantization, true) }
                    } else {
                        similarity_embedding(&query, &embedding, scales, *similarity, *quantization, true)
                    };
                    top.push(ordinal, field.indexed_field_id as u32, 0, 0, 0, 0.0, score);
                }
            }
            let mut scored = top.into_result(*similarity, normalization, work)?;
            for hit in &mut scored.results { hit.doc_id *= n; }
            channels.push((0, scored));
        }
        let mut result = ResultObject::default();
        let mut counts = vec![0; n];
        for (slot, mut scored) in channels {
            charge(scored.results.len())?;
            counts[slot] = scored.result_count_total;
            result.result_count_total += scored.result_count_total;
            result.observed_vector_count += scored.observed_vector_count;
            result.observed_cluster_count += scored.observed_cluster_count;
            result.results.append(&mut scored.results);
        }
        if self.snapshots.is_empty() {
            // Time/vector-only recall can capture vector membership without
            // opening lexical readers. Its physical ordinals still retain IDs.
            let shards = futures::future::join_all(root.segments.iter().map(|segment| segment.vector.read())).await;
            let compare = |a: &SearchHit, b: &SearchHit| {
                crate::min_heap::rank_with_segments(&shards, b.score, b.doc_id, a.score, a.doc_id)
            };
            if let Some(work) = ann_work {
                crate::search::sort_with_work(&mut result.results, work, compare)?;
            } else {
                result.results.sort_by(compare);
            }
        } else {
            let mut keyed = result.results.into_iter().map(|hit| {
                Ok((hit, self.key_at(hit.doc_id)?))
            }).collect::<Result<Vec<_>, RecordError>>()?;
            let compare = |(a, a_key): &(SearchHit, &str), (b, b_key): &(SearchHit, &str)| {
                crate::min_heap::score_ordering(b.score, a.score).then_with(|| a_key.cmp(b_key))
            };
            if let Some(work) = work.filter(|_| ann || tail.is_some()) {
                crate::search::sort_with_work(&mut keyed, work, compare)?;
            } else {
                keyed.sort_by(compare);
            }
            result.results = keyed.into_iter().map(|(hit, _)| hit).collect();
        }
        result.results.truncate(limit);
        result.result_count = result.results.len();
        Ok((result, counts))
    }

    fn key_at(&self, address: usize) -> Result<&str, RecordError> {
        let segments = self.snapshots.len();
        let slot = address.checked_rem(segments).ok_or_else(|| storage("missing captured index rows"))?;
        let ordinal = address / segments;
        if let Some(tail) = self.wal_tail.as_ref().filter(|_| slot == 0) {
            return tail.rows.get(ordinal).map(|row| row.record_id.as_str())
                .ok_or_else(|| storage("candidate outside captured WAL rows"));
        }
        self.snapshots[slot].identities.0.get(ordinal).map(|identity| identity.id.as_str())
            .ok_or_else(|| storage("candidate outside captured index rows"))
    }

    pub(in crate::record) async fn search(
        &self,
        text: String,
        length: usize,
        filters: Vec<FacetFilter>,
    ) -> Result<ResultObject, RecordError> {
        search_corpus(
            &self.index, text, None, SearchMode::Lexical, QueryType::Union,
            0, length, ResultType::TopkCount, vec![], filters, vec![],
            self.cut, Some(self),
        ).await
    }

    pub(in crate::record) async fn search_query(
        &self,
        query: super::super::RecordQuery,
    ) -> Result<ResultObject, RecordError> {
        search_corpus(
            &self.index, query.text, query.vector, query.mode, query.query_type,
            query.offset, query.length, query.result_type, query.fields, query.filters,
            query.sort, self.cut, Some(self),
        ).await
    }
}

pub(crate) async fn search(
    index: &VectorIndexArc,
    text: String,
    vector: Option<Embedding>,
    mode: SearchMode,
    query_type: QueryType,
    offset: usize,
    length: usize,
    result_type: ResultType,
    fields: Vec<String>,
    filters: Vec<FacetFilter>,
    sort: Vec<ResultSort>,
    cut: Cut,
) -> Result<ResultObject, RecordError> {
    search_corpus(
        index, text, vector, mode, query_type, offset, length, result_type,
        fields, filters, sort, cut, None,
    ).await
}

async fn search_corpus(
    index: &VectorIndexArc,
    text: String,
    vector: Option<Embedding>,
    mode: SearchMode,
    query_type: QueryType,
    offset: usize,
    length: usize,
    result_type: ResultType,
    fields: Vec<String>,
    filters: Vec<FacetFilter>,
    sort: Vec<ResultSort>,
    cut: Cut,
    pinned: Option<&PinnedCorpus>,
) -> Result<ResultObject, RecordError> {
    let work = QueryWork::current();
    if let Some(work) = &work {
        if !matches!(mode, SearchMode::Lexical) || text.len() > 1024 || text.trim().is_empty() {
            return Err(RecordError::Rejected("bounded lexical recall requires a nonempty query of at most 1024 bytes".into()));
        }
        work.charge(text.len())?;
    }
    {
        let root = index.read().await;
        let config = &root.segments.first().ok_or_else(|| storage("empty retrieval view"))?.lexical.config;
        validate_selection(&config.schema, &mode, &fields, &sort)?;
        crate::metadata_filter::validate_filters(&root.schema_map, &filters)
            .map_err(RecordError::Rejected)?;
    }
    if let SearchMode::Vector { similarity_threshold, ann_mode } = &mode
        && let Some(pinned) = pinned
    {
        let root = index.read().await;
        crate::vector::validate_query_vector(&root.meta.inference, &mode, vector.as_ref())
            .map_err(RecordError::Rejected)?;
        if length == 0 || offset.checked_add(length).is_none() {
            return Err(RecordError::Rejected("vector search requires a positive, bounded result window".into()));
        }
        drop(root);
        let (mut result, _) = pinned.score_vectors(
            vector.expect("validated vector"), ann_mode.clone(), offset + length,
            *similarity_threshold, &fields, None,
        ).await?;
        result.original_query = text.clone();
        result.query = text;
        if result_type == ResultType::Count {
            result.results.clear();
        } else {
            if !sort.is_empty() {
                let root = index.read().await;
                let config = &root.segments[0].lexical.config;
                let facets = config.schema.iter().filter(|field| field.facet).collect::<Vec<_>>();
                let sorts = resolve_sorts(&sort, &facets);
                let shards = if crate::min_heap::has_metadata(&sorts) {
                    let first = usize::from(pinned.uses_wal_tail());
                    futures::future::join_all(root.segments[first..].iter().map(|segment| segment.vector.read())).await
                } else { Vec::new() };
                result.results = sort_captured_results(pinned, &shards, &facets, &sorts, result.results)?;
            }
            result.results = result.results.into_iter().skip(offset).take(length).collect();
        }
        result.result_count = result.results.len();
        return Ok(result);
    }
    if matches!(mode, SearchMode::Vector { .. }) {
        return crate::search::search_with_counts(
                index,
                text,
                vector,
                mode,
                offset,
                length,
                result_type,
                true,
                fields,
                filters,
                sort,
                &mut Vec::new(),
                None,
                None,
            )
            .await;
    }
    let rrf = if let SearchMode::Hybrid { rrf, .. } = &mode {
        *rrf
    } else {
        RrfOptions::default()
    };
    rrf.validate().map_err(RecordError::Rejected)?;
    let hybrid = !matches!(mode, SearchMode::Lexical);
    let mut vector_result = ResultObject::default();
    let mut vector_counts = Vec::new();
    let mut vector_matches = Vec::new();
    // Weights control rank contribution, not channel counts or validation.
    if hybrid {
        let vector_mode = match &mode {
            SearchMode::Hybrid {
                similarity_threshold,
                ann_mode,
                ..
            } => SearchMode::Vector {
                similarity_threshold: *similarity_threshold,
                ann_mode: ann_mode.clone(),
            },
            _ => unreachable!(),
        };
        let vector_limit = rrf.vector_candidates.unwrap_or(offset + length);
        if let Some(pinned) = pinned {
            let root = index.read().await;
            crate::vector::validate_query_vector(&root.meta.inference, &vector_mode, vector.as_ref())
                .map_err(RecordError::Rejected)?;
            drop(root);
            if vector_limit == 0 {
                return Err(RecordError::Rejected("vector search requires a positive, bounded result window".into()));
            }
            let SearchMode::Vector { similarity_threshold, ann_mode } = vector_mode else { unreachable!() };
            (vector_result, vector_counts) = pinned.score_vectors(
                vector.expect("validated vector"), ann_mode, vector_limit, similarity_threshold, &fields, None,
            ).await?;
            if result_type == ResultType::Count { vector_result.results.clear(); }
        } else {
            vector_result = crate::search::search_with_counts(
                    index,
                    String::new(),
                    vector,
                    vector_mode,
                    0,
                    vector_limit,
                    result_type.clone(),
                    true,
                    fields.clone(),
                    filters.clone(),
                    vec![],
                    &mut vector_counts,
                    None,
                    (!filters.is_empty()).then_some(&mut vector_matches),
                )
                .await?;
        }
    }
    let root = index.read().await;
    let first = root.segments.first().ok_or_else(|| storage("empty retrieval view"))?;
    let config = &first.lexical.config;
    // Charge analyzed terms and the predicate before compiling them. Document
    // membership has its own admission, taken only when the query can match.
    let query_bytes = (text.len() as u64).checked_mul(64)
        .and_then(|n| n.checked_mul(config.schema.len() as u64 + 1))
        .and_then(|n| n.checked_add(65536 + config.schema.len() as u64 * 100 * 512))
        .ok_or_else(|| storage("query predicate memory overflow"))?;
    let scope = crate::resources::Scope::current();
    let _predicate_memory = crate::storage::build_budget::reserve_memory(query_bytes).map_err(storage)?;
    let _predicate_buffer = scope.as_ref().map(|scope| scope.bytes(query_bytes))
        .transpose().map_err(|_| RecordError::Busy)?;

    // The field layout is fixed for the captured topology. Compile the query
    // before taking component guards, then capture membership and native cuts.
    let native_fields = match pinned {
        Some(pinned) => pinned.snapshots.first().ok_or_else(|| storage("empty native corpus"))?.fields.clone(),
        None => first.lexical.snapshot().await?.fields.clone(),
    };
    let names = config
        .schema
        .iter()
        .filter(|f| f.index_lexical)
        .collect::<Vec<_>>();
    let selected_fields = fields
        .iter()
        .filter_map(|name| {
            names
                .iter()
                .position(|f| &f.field == name)
                .map(|i| native_fields[i])
        })
        .collect::<Vec<_>>();
    let analyzer = &first.lexical.analyzer;
    let plan = analyzer
        .query_fields(
            &text,
            query_type,
            &native_fields,
            &selected_fields,
            true,
        )
        .await;
    if work.is_some()
        && (!plan.predicate.downcast_ref::<super::query::Compiled>()
            .is_some_and(super::query::Compiled::supports_bounded_scoring)
            || plan.scores.len() != 1
            || plan.scores.iter().any(|group| group.components.len() != 1))
    {
        return Err(RecordError::Rejected("bounded lexical recall supports a single positive analyzed term".into()));
    }
    let indexed_fields = config
        .schema
        .iter()
        .filter(|f| f.index_lexical || f.index_vector)
        .count();
    let boosts = names
        .iter()
        .map(|f| if indexed_fields == 1 { 1.0 } else { f.boost })
        .collect::<Vec<_>>();
    let browse = text.is_empty();
    let mut result = ResultObject {
        original_query: text.clone(),
        query: text,
        query_terms: plan.query_terms,
        ..Default::default()
    };

    let pinned_metadata = pinned.and_then(|pinned| pinned.metadata.as_ref());
    let wal_tail = pinned.and_then(|pinned| pinned.wal_tail.as_ref());
    let first_indexed = usize::from(wal_tail.is_some());
    let has_field_sort = sort.iter().any(|field| !matches!(field.field.as_str(), "_id" | "_score"));
    let count_only = !hybrid && result_type == ResultType::Count;
    let shards = if pinned_metadata.is_some() && (!has_field_sort || count_only) {
        Vec::new()
    } else {
        futures::future::join_all(root.segments[first_indexed..].iter().map(|segment| segment.vector.read())).await
    };
    if shards.iter().any(|shard| shard.failed) {
        return Err(RecordError::RecoveryRequired);
    }
    let mut active_shards = Vec::with_capacity(shards.len());
    for shard in shards.iter().filter(|_| pinned_metadata.is_none()) {
        let active = shard.active.as_ref().ok_or_else(|| storage("native metadata statistics absent"))?;
        if active.revisions.len() != active.keys.len() {
            return Err(storage("vector revision identities missing"));
        }
        active_shards.push(active);
    }
    let current;
    let snapshots = if let Some(pinned) = pinned {
        // A fixed reader does not suppress a newly reported runtime failure.
        for segment in &root.segments {
            segment.lexical.visible_status()?;
        }
        &pinned.snapshots
    } else {
        let mut latest = Vec::with_capacity(root.segments.len());
        for segment in &root.segments {
            latest.push(segment.lexical.snapshot().await?);
        }
        current = latest;
        &current
    };
    let views = snapshots.iter().map(Arc::as_ref).collect::<Vec<_>>();
    scoring::validate_bounds(&plan.scores, &boosts, native_fields.len())?;
    let strict = if let Some(metadata) = pinned_metadata {
        Some(metadata.selections.clone())
    } else if let Some(work) = &work {
        work.charge(snapshots.len())?;
        // An exact-cut consumer may use a published pair or an aligned bounded
        // tail, but cannot scan the whole corpus to rejoin mismatched identities.
        Some(capture_aligned(&root.segments, Some(snapshots), &active_shards, true, Some(work))?
            .ok_or(RecordError::Busy)?)
    } else {
        None
    };
    if !hybrid && !browse && !has_positive_terms(&views, &plan.scores, work.as_deref())? {
        scoring::CorpusView::validate_snapshots(&views, cut)?;
        for shard in &shards {
            crate::metadata_filter::validate_filters(&shard.schema_map, &filters)
                .map_err(RecordError::Rejected)?;
        }
        return Ok(result);
    }

    let selections = match strict {
        Some(selections) => Some(selections),
        None => capture_aligned(&root.segments, Some(snapshots), &active_shards, false, None)?,
    };
    let aligned = selections.is_some();
    let mut vectors = BTreeMap::new();
    let _identity_workspace = if aligned {
        None
    } else {
        let mut bytes = 0u64;
        for active in &active_shards {
            for (_, id) in active.keys.iter().enumerate().filter(|(ordinal, _)| active.is_live(*ordinal)) {
                bytes = bytes.checked_add(1024 + id.len() as u64 * 8)
                    .ok_or_else(|| storage("native query memory overflow"))?;
            }
        }
        crate::storage::build_budget::validate_single(query_bytes.checked_add(bytes)
            .ok_or_else(|| storage("native query memory overflow"))?).map_err(storage)?;
        let memory = crate::storage::build_budget::reserve_memory(bytes).map_err(storage)?;
        let buffer = scope.as_ref().map(|scope| scope.bytes(bytes))
            .transpose().map_err(|_| RecordError::Busy)?;
        for (slot, (shard, active)) in shards.iter().zip(active_shards).enumerate() {
            let compiled = crate::metadata_filter::compile_filters(shard, &filters)
                .map_err(RecordError::Rejected)?;
            let mut matches = vector_matches.get_mut(slot).and_then(Option::as_mut);
            let mut facets = FacetReader::batched(shard, matches.is_some());
            for (local, key) in active.keys.iter().enumerate().filter(|(local, _)| active.is_live(*local)) {
                let (version, revision) = active.revisions[local];
                let identity = Identity { id: key.clone(), version, revision };
                let row = VectorRow {
                    address: local * shards.len() + slot,
                    passes_filter: !FacetMatches::rejects(matches.as_deref_mut(), &mut facets, &shard.facets, &compiled, local)?,
                };
                if vectors.insert(identity, row).is_some() {
                    return Err(storage("duplicate live vector revision identity"));
                }
            }
        }
        Some((memory, buffer))
    };
    let n = root.segments.len();
    let corpus = if let Some(selections) = selections {
        Some(scoring::CorpusView::from_selections(&views, selections, cut)?)
    } else {
        None
    };
    let facet_fields = if has_field_sort {
        config.schema.iter().filter(|field| field.facet).collect::<Vec<_>>()
    } else {
        Vec::new()
    };
    let sorts = resolve_sorts(&sort, &facet_fields);
    // String-set filter expansion can depend on the metadata dictionary.
    // Reserve its workspace before compiling the predicates.
    let mut compiled = Vec::new();
    let _filter_workspace = if pinned_metadata.is_none() && aligned && !filters.is_empty() {
        let mut bytes = (shards.len() as u64) * (size_of::<FacetReader<'_>>() as u64);
        for shard in &shards {
            let facet_bytes = match &work {
                Some(work) => crate::metadata_filter::metered_workspace_bytes(shard, &filters, work)?,
                None => crate::metadata_filter::workspace_bytes(shard, &filters).map_err(RecordError::Rejected)?,
            };
            bytes = bytes.checked_add(facet_bytes)
                .ok_or_else(|| storage("metadata predicate memory overflow"))?;
        }
        let workspace = crate::record::build_budget::admit_memory(bytes, scope.as_ref())?;
        for shard in &shards {
            if let Some(work) = &work { work.charge(0)?; }
            compiled.push(crate::metadata_filter::compile_filters(shard, &filters)
                .map_err(RecordError::Rejected)?);
        }
        Some(workspace)
    } else {
        None
    };
    // Count with a compiled filter can stream directly through the guarded
    // facets. It has no ranking pass that would need to retain match addresses.
    let detached = if count_only {
        compiled.is_empty()
    } else {
        (!hybrid || pinned_metadata.is_some()) && !has_field_sort
    };
    let filtered = if detached && !compiled.is_empty() {
        // Inspect metadata only for posting matches while the component is guarded,
        // then release component guards before native scoring.
        let mut accepted = FilteredMatches::default();
        let mut facets = shards.iter().map(|shard| FacetReader::new(shard)).collect::<Vec<_>>();
        let checks = work.as_ref().map(|_| compiled.iter().map(|filters|
            crate::metadata_filter::filter_work(filters)).collect::<Vec<_>>());
        corpus.as_ref().expect("aligned corpus").visit(plan.predicate.as_ref(), |slot, ordinal, _| {
            if let (Some(work), Some(checks)) = (&work, &checks) {
                work.charge(checks[slot])?;
            }
            if !crate::metadata_filter::is_facet_filter(&mut facets[slot], &shards[slot].facets, &compiled[slot], ordinal)? {
                accepted.insert(ordinal * n + slot, scope.as_ref())?;
            }
            Ok(())
        })?;
        Some(accepted)
    } else {
        None
    };
    let shards = if detached { drop(shards); Vec::new() } else { shards };
    #[cfg(test)]
    if detached {
        if let Some(path) = Path::new(&root.index_path_string).parent() {
            super::super::query::pause(path, ".test-lexical-capture-pause").await?;
        }
    }
    let corpus = match corpus {
        Some(corpus) => corpus,
        // BM25 uses every joined revision. Check the cached facet predicate
        // only when collecting hits.
        None => scoring::CorpusView::select_matching(&views, cut, |identity| vectors.contains_key(identity))?,
    };
    let mut facets = if compiled.is_empty() || detached {
        Vec::new()
    } else {
        shards.iter().enumerate().map(|(slot, shard)| {
            FacetReader::batched(shard, vector_matches.get(slot).is_some_and(Option::is_some))
        }).collect()
    };
    let mut pinned_readers = pinned_metadata.map(|metadata| {
        metadata.facets.iter().map(|facets| facets.as_deref().map(PinnedFacets::reader)).collect::<Vec<_>>()
    });
    let accepts = |slot: usize, ordinal: usize, identity: &Identity| {
        Ok(if let (Some(metadata), Some(readers)) = (pinned_metadata, pinned_readers.as_mut()) {
            if let Some(facets) = &metadata.facets[slot] {
                if let Some(work) = &work {
                    work.charge(facets.cost)?;
                }
                facets.accepts(readers[slot].as_mut().expect("selected facet reader"), ordinal)?
            } else {
                pinned.and_then(|corpus| corpus.wal_tail.as_ref())
                    .and_then(|tail| tail.accepted.get(ordinal).copied())
                    .ok_or_else(|| storage("WAL candidate outside selected tail"))?
            }
        } else if !aligned {
            vectors[identity].passes_filter
        } else if let Some(filtered) = &filtered {
            filtered.addresses.contains(&(ordinal * n + slot))
        } else {
            compiled.is_empty()
                || !FacetMatches::rejects(vector_matches.get_mut(slot).and_then(Option::as_mut),
                    &mut facets[slot], &shards[slot].facets, &compiled[slot], ordinal)?
        })
    };
    let address = |slot: usize, ordinal: usize, identity: &Identity| {
        if aligned { ordinal * n + slot } else { vectors[identity].address }
    };
    // Lexical (including browse) has no score threshold. Hybrid/ANN retains
    // its channel counts, threshold evaluation and existing fusion contract.
    if count_only {
        result.result_count_total = corpus.count_where(plan.predicate.as_ref(), accepts)?;
        return Ok(result);
    }
    let order = |a: &Candidate<'_>, b: &Candidate<'_>| {
        if detached || pinned_metadata.is_some() {
            captured_ordering(&sorts, (b.hit, b.key, &b.metadata), (a.hit, a.key, &a.metadata))
        } else {
            crate::min_heap::result_ordering_root(&shards, browse, &sorts, b.hit, &b.metadata, a.hit, &a.metadata)
        }
    };
    // The same user ordering selects candidates and orders the final result.
    // Hybrid reranks this bounded lexical set by score only before global RRF.
    let window = offset.saturating_add(length);
    let limit = if hybrid { rrf.keyword_candidates.unwrap_or(window) }
        else { window }.min(config.max_candidates);
    let _candidate_workspace = if aligned {
        let vector_candidates = if hybrid { vector_result.results.len() } else { 0 };
        let bytes = (limit as u64).checked_add(vector_candidates as u64)
            .and_then(|candidates| candidates.checked_mul(512))
            .ok_or_else(|| storage("candidate workspace overflow"))?;
        Some(crate::record::build_budget::admit_memory(bytes, scope.as_ref())?)
    } else {
        None
    };
    let mut candidates = std::collections::BinaryHeap::new();
    let mut lexical_counts = if hybrid { vec![0usize; n] } else { Vec::new() };
    result.result_count_total = corpus.collect_scores(
        plan.predicate.as_ref(), &plan.scores, &boosts,
        config.index.field_length_normalization.clone(),
        accepts,
        |slot, ordinal, identity, score| {
            let doc_id = address(slot, ordinal, identity);
            if hybrid {
                lexical_counts[doc_id % n] += 1;
            }
            let hit = SearchHit {
                doc_id,
                score,
                #[cfg(feature = "vb")]
                lexical_score: score,
                #[cfg(feature = "vb")]
                source: crate::vector::ResultSource::Lexical,
                ..Default::default()
            };
            let key = views[slot].identities[ordinal].id.as_str();
            let metadata = if detached {
                Default::default()
            } else {
                prepare_sort_key(wal_tail, &shards, n, &facet_fields, &sorts, doc_id)?
            };
            Candidate { hit, key, metadata, order: &order }.retain(&mut candidates, limit);
            Ok(())
        },
    )?;
    let mut lexical = candidates.into_sorted_vec().into_iter()
        .map(|candidate| candidate.hit).collect::<Vec<_>>();
    if hybrid {
        let mut fused = BTreeMap::<usize, crate::min_heap::Result>::new();
        if let Some(pinned) = pinned {
            lexical = sort_captured_results(pinned, &[], &[], &[], lexical)?;
        } else {
            lexical.sort_by(|a, b| {
                crate::min_heap::rank_with_segments(&shards, b.score, b.doc_id, a.score, a.doc_id)
            });
        }
        for (channel, weight, hits) in [
            ("lexical", rrf.keyword_weight, lexical),
            ("vector", rrf.vector_weight, vector_result.results),
        ] {
            if weight == 0.0 {
                continue;
            }
            for (rank, hit) in hits.into_iter().enumerate() {
                let contribution = rrf_contribution(weight, rrf.constant, rank);
                fused
                    .entry(hit.doc_id)
                    .and_modify(|h| {
                        let score = h.score + contribution;
                        #[cfg(feature = "vb")]
                        if channel == "vector" {
                            *h = crate::min_heap::Result {
                                lexical_score: h.lexical_score,
                                source: crate::vector::ResultSource::Hybrid,
                                ..hit
                            };
                        }
                        h.score = score;
                    })
                    .or_insert(crate::min_heap::Result { score: contribution, ..hit });
                result
                    .explanations
                    .entry(hit.doc_id)
                    .or_default()
                    .push(ChannelExplanation {
                        channel: channel.into(),
                        rank,
                        rank_basis: "score".into(),
                        raw_score: Some(hit.score),
                        rrf_contribution: Some(contribution),
                    });
            }
        }
        if vector_counts.len() != n { return Err(storage("vector count topology mismatch")); }
        result.result_count_total = lexical_counts.into_iter()
            .zip(vector_counts).map(|(lexical, vector)| lexical.max(vector)).sum();
        result.observed_vector_count = vector_result.observed_vector_count;
        result.observed_cluster_count = vector_result.observed_cluster_count;
        let hits = fused.into_values().collect();
        result.results = if let Some(pinned) = pinned {
            sort_captured_results(pinned, &shards, &facet_fields, &sorts, hits)?
        } else {
            crate::min_heap::sort_results(&shards, browse, &sorts, hits)?
        };
    } else {
        result.results = lexical;
    }
    result.results = if result_type == ResultType::Count {
        vec![]
    } else {
        result
            .results
            .into_iter()
            .skip(offset)
            .take(length)
            .collect()
    };
    if !result.explanations.is_empty() {
        let returned = result.results.iter().map(|hit| hit.doc_id).collect::<BTreeSet<_>>();
        result.explanations.retain(|id, _| returned.contains(id));
    }
    result.result_count = result.results.len();
    Ok(result)
}

struct VectorRow {
    address: usize,
    passes_filter: bool,
}

// Each frozen pair was verified at publication. Check each bounded
// mutable prefix, where either consumer may have published further.
fn capture_aligned(
    segments: &[RetrievalSegment],
    snapshots: Option<&[Arc<Snapshot>]>,
    active_shards: &[&crate::active::ActiveStatistics],
    complete: bool,
    work: Option<&QueryWork>,
) -> Result<Option<Vec<LiveSelection>>, RecordError> {
    let mut remaining = runtime::MUTABLE_TAIL_UPDATES;
    let mut selections = Vec::with_capacity(segments.len());
    for (slot, (segment, active)) in segments.iter().zip(active_shards).enumerate() {
        let snapshot = snapshots.map(|snapshots| &snapshots[slot]);
        if complete && snapshot.is_some_and(|snapshot| snapshot.identities.len() != active.keys.len()) {
            return Ok(None);
        }
        let live = match snapshot {
            Some(snapshot) => segment.visibility.capture(snapshot, active.keys.len()),
            None => segment.visibility.capture_vectors(active.keys.len()),
        };
        if let Some(live) = live {
            selections.push(LiveSelection::Published(live));
            continue;
        }
        let rows = snapshot.map_or(active.keys.len(), |snapshot| snapshot.identities.len().max(active.keys.len()));
        let Some(next) = remaining.checked_sub(rows) else { return Ok(None); };
        remaining = next;
        if let Some(work) = work {
            // Pair physical identities, then select live metadata ordinals.
            work.charge(rows * 2)?;
        }
        if snapshot.is_some_and(|snapshot| !visibility::aligned_prefix(snapshot, active)) {
            return Ok(None);
        }
        let common = snapshot.map_or(active.keys.len(), |snapshot| snapshot.identities.len().min(active.keys.len()));
        let mut keys = BTreeSet::new();
        let mut selected = BTreeSet::new();
        for (ordinal, key) in active.keys.iter().enumerate().filter(|(ordinal, _)| active.is_live(*ordinal)) {
            if !keys.insert(key) {
                return Ok(None);
            }
            if ordinal < common {
                selected.insert(ordinal);
            }
        }
        selections.push(LiveSelection::Ordinals(Arc::new(selected)));
    }
    Ok(Some(selections))
}

#[derive(Default)]
struct FilteredMatches {
    addresses: BTreeSet<usize>,
    _memory: Vec<crate::resources::MemoryReservation>,
}
impl FilteredMatches {
    fn insert(&mut self, address: usize, scope: Option<&crate::resources::Scope>) -> Result<(), RecordError> {
        const CHUNK: usize = 64;
        if self.addresses.len().is_multiple_of(CHUNK) {
            self._memory.push(crate::record::build_budget::admit_memory((CHUNK * 128) as u64, scope)?);
        }
        self.addresses.insert(address);
        Ok(())
    }
}

// Each match of a non-browse predicate needs at least one positive
// term in a selected field. A dictionary hit is only evidence to keep
// searching: it may be retired or fail the full Boolean/phrase predicate.
fn has_positive_terms(
    snapshots: &[&Snapshot],
    groups: &[query::ScoreGroup],
    work: Option<&QueryWork>,
) -> Result<bool, RecordError> {
    for snapshot in snapshots {
        for group in groups {
            for field in &group.match_fields {
                let term = Term::from_field_text(*field, &group.matched_term);
                for segment in snapshot.searcher.segment_readers() {
                    if let Some(work) = work {
                        work.charge(1)?;
                    }
                    if segment.inverted_index(*field).map_err(super::native_search_error)?
                        .get_term_info(&term).map_err(super::native_io_error)?.is_some() {
                        return Ok(true);
                    }
                }
                if let Some(work) = work {
                    work.charge(snapshot.overlay.len())?;
                }
                if snapshot.overlay.iter().any(|(_, row)| {
                    !row.positions(&snapshot.fields, *field, &group.matched_term).is_empty()
                }) {
                    return Ok(true);
                }
            }
        }
    }
    Ok(false)
}

fn resolve_sorts(sorts: &[ResultSort], facets: &[&SchemaField]) -> Vec<ResultSortIndex> {
    sorts.iter().filter_map(|sort| {
        let idx = match sort.field.as_str() {
            "_id" => usize::MAX,
            "_score" => usize::MAX - 1,
            name => facets.iter().position(|field| field.field == name)?,
        };
        Some(ResultSortIndex { idx, order: sort.order.clone() })
    }).collect()
}

fn prepare_sort_key<'a>(
    tail: Option<&'a WalTail>,
    shards: &'a [tokio::sync::RwLockReadGuard<'_, VectorSegment>],
    segments: usize,
    facets: &[&SchemaField],
    sorts: &[ResultSortIndex],
    address: usize,
) -> Result<SortKey<'a>, RecordError> {
    if !crate::min_heap::has_metadata(sorts) {
        return Ok(SortKey::default());
    }
    let (slot, ordinal) = (address % segments, address / segments);
    if let Some(tail) = tail.filter(|_| slot == 0) {
        let document = tail.rows[ordinal].document.as_ref()
            .ok_or_else(|| storage("WAL live row has no document"))?;
        crate::min_heap::prepare_document_sort_key(document, facets, sorts)
    } else {
        let shard = &shards[slot - usize::from(tail.is_some())];
        crate::min_heap::prepare_segment_sort_key(shard, sorts, ordinal)
    }
}

fn sort_captured_results(
    pinned: &PinnedCorpus,
    shards: &[tokio::sync::RwLockReadGuard<'_, VectorSegment>],
    facets: &[&SchemaField],
    sorts: &[ResultSortIndex],
    hits: Vec<SearchHit>,
) -> Result<Vec<SearchHit>, RecordError> {
    let bytes = hits.len() * size_of::<(SearchHit, &str, SortKey<'_>)>();
    let _workspace = crate::record::build_budget::admit_memory(bytes as u64, crate::resources::Scope::current().as_ref())?;
    let mut keyed = hits.into_iter().map(|hit| {
        let key = pinned.key_at(hit.doc_id)?;
        let metadata = prepare_sort_key(
            pinned.wal_tail.as_ref(), shards, pinned.snapshots.len(), facets, sorts, hit.doc_id,
        )?;
        Ok((hit, key, metadata))
    }).collect::<Result<Vec<_>, RecordError>>()?;
    keyed.sort_by(|(a, a_key, a_metadata), (b, b_key, b_metadata)| {
        captured_ordering(sorts, (*b, b_key, b_metadata), (*a, a_key, a_metadata))
    });
    Ok(keyed.into_iter().map(|(hit, _, _)| hit).collect())
}

// The frozen index and synthetic WAL slot have the same ordering contract.
fn captured_ordering(
    sorts: &[ResultSortIndex],
    (a, a_key, a_metadata): (SearchHit, &str, &SortKey<'_>),
    (b, b_key, b_metadata): (SearchHit, &str, &SortKey<'_>),
) -> Ordering {
    crate::min_heap::explicit_ordering(sorts, a, a_metadata, b, b_metadata, || a_key.cmp(b_key))
        .unwrap_or_else(|| crate::min_heap::score_ordering(a.score, b.score)
            .then_with(|| b_key.cmp(a_key))
            .then_with(|| b.doc_id.cmp(&a.doc_id)))
}

// An empty selection preserves each channel's default fields. Hybrid selections
// may name either channel; a channel with no selected fields keeps its default.
fn validate_selection(
    schema: &[crate::index::SchemaField],
    mode: &SearchMode,
    fields: &[String],
    sorts: &[ResultSort],
) -> Result<(), RecordError> {
    for name in fields {
        let field = schema.iter().find(|field| &field.field == name)
            .ok_or_else(|| RecordError::Rejected(format!("unknown search field: {name}")))?;
        let applicable = match mode {
            SearchMode::Lexical => field.index_lexical,
            SearchMode::Vector { .. } => field.index_vector,
            SearchMode::Hybrid { .. } => field.index_lexical || field.index_vector,
        };
        if !applicable {
            return Err(RecordError::Rejected(format!("search field is not indexed for this mode: {name}")));
        }
    }
    for sort in sorts {
        if matches!(sort.field.as_str(), "_id" | "_score") { continue; }
        let field = schema.iter().find(|field| field.field == sort.field)
            .ok_or_else(|| RecordError::Rejected(format!("unknown sort field: {}", sort.field)))?;
        if !field.facet {
            return Err(RecordError::Rejected(format!("sort field is not a facet: {}", sort.field)));
        }
    }
    Ok(())
}

// BinaryHeap keeps the worst retained candidate at the root. The ordering is
// the existing final-result comparator (Less means better), including facets
// and stable business IDs; no per-hit identity allocation is needed.
type CandidateOrder<'a> = dyn Fn(&Candidate<'a>, &Candidate<'a>) -> Ordering + 'a;

struct Candidate<'a> {
    hit: SearchHit,
    key: &'a str,
    metadata: crate::min_heap::SortKey<'a>,
    order: &'a CandidateOrder<'a>,
}
impl PartialEq for Candidate<'_> {
    fn eq(&self, other: &Self) -> bool { self.cmp(other).is_eq() }
}
impl Eq for Candidate<'_> {}
impl PartialOrd for Candidate<'_> {
    fn partial_cmp(&self, other: &Self) -> Option<Ordering> { Some(self.cmp(other)) }
}
impl Ord for Candidate<'_> {
    fn cmp(&self, other: &Self) -> Ordering { (self.order)(self, other) }
}

impl<'a> Candidate<'a> {
    fn retain(self, heap: &mut std::collections::BinaryHeap<Self>, limit: usize) {
        if heap.len() < limit {
            heap.push(self);
        } else if let Some(mut worst) = heap.peek_mut() {
            if self.cmp(&worst).is_lt() { *worst = self; }
        }
    }
}

#[cfg(test)]
mod candidate_tests {
    use super::*;
    use crate::search::SortOrder;

    #[tokio::test]
    async fn aligned_lexical_misses_and_hits_skip_corpus_admission() {
        use crate::record::{ExpectedVersion, RecordPartition, tests::{config, write}};
        use crate::resources::{Governor, Lane};

        let temporary = tempfile::tempdir().unwrap();
        let config = config();
        let partition = RecordPartition::create(&temporary.path().join("records"), config.clone())
            .await
            .unwrap();
        for i in 0..32 {
            let id = format!("record-{i}");
            partition.write(write(&id, &id, "alpha", ExpectedVersion::Absent)).await.unwrap();
        }
        let handle = partition.inner.lock().await.index.capture_query(10).await.unwrap();
        let scope = Arc::new(Governor::default())
            .admit("lexical-lookup".into(), Lane::Foreground, 0)
            .unwrap();
        let predicate_bytes = 65536 + config.schema.len() as u64 * 100 * 512;
        let _occupied = scope.bytes(512 * 1024 * 1024 - predicate_bytes - 16 * 1024).unwrap();
        let lookup = |text: &str, result_type| {
            let length = if result_type == ResultType::Count { 0 } else { 10 };
            search(
                &handle.index, text.into(), None, SearchMode::Lexical, QueryType::Union,
                0, length, result_type, vec![], vec![], vec![],
                Cut { sequence: u64::MAX, evaluation_time_ms: u64::MAX },
            )
        };

        for result_type in [ResultType::Count, ResultType::TopkCount] {
            let result = scope.clone().run(lookup("zzqneverlinked", result_type)).await.unwrap();
            assert_eq!(result.result_count_total, 0);
            assert_eq!(result.query_terms, ["zzqneverlinked"]);
            assert!(result.results.is_empty());
        }
        let hit = scope.run(lookup("alpha", ResultType::TopkCount)).await.unwrap();
        assert_eq!(hit.result_count_total, 32);
        assert_eq!(hit.results.len(), 10);
    }

    #[tokio::test]
    async fn captured_order_matches_guarded_order_for_id_and_score() {
        use crate::record::{ExpectedVersion, RecordPartition, tests::{config, write}};
        let temporary = tempfile::tempdir().unwrap();
        let partition = RecordPartition::create(&temporary.path().join("records"), config()).await.unwrap();
        for id in ["z", "a", "m"] {
            partition.write(write(id, id, "alpha", ExpectedVersion::Absent)).await.unwrap();
        }
        let handle = partition.inner.lock().await.index.capture_query(10).await.unwrap();
        let root = handle.index.read().await;
        let shards = futures::future::join_all(root.segments.iter().map(|s| s.vector.read())).await;
        let mut keys = BTreeMap::new();
        for (slot, shard) in shards.iter().enumerate() {
            for (local, key) in shard.active.as_ref().unwrap().keys.iter().enumerate() {
                keys.insert(local * shards.len() + slot, key.as_str());
            }
        }
        let scores = [0.0, -0.0, 1.0, -1.0, f32::INFINITY, f32::NEG_INFINITY, f32::NAN];
        for ordering in [vec![], vec!["_id"], vec!["_score"], vec!["_score", "_id"], vec!["_id", "_score"]] {
            for descending in [false, true] {
                let sorts = ordering.iter().map(|field| ResultSortIndex {
                    idx: if *field == "_id" { usize::MAX } else { usize::MAX - 1 },
                    order: if descending { SortOrder::Descending } else { SortOrder::Ascending },
                }).collect::<Vec<_>>();
                for &a_id in keys.keys() {
                    for &b_id in keys.keys() {
                        for a_score in scores {
                            for b_score in scores {
                                let a = crate::min_heap::Result { doc_id: a_id, score: a_score, ..Default::default() };
                                let b = crate::min_heap::Result { doc_id: b_id, score: b_score, ..Default::default() };
                                for empty in [false, true] {
                                    let metadata = SortKey::default();
                                    assert_eq!(captured_ordering(&sorts, (a, keys[&a_id], &metadata), (b, keys[&b_id], &metadata)),
                                        crate::min_heap::result_ordering_root(&shards, empty, &sorts, a, &Default::default(), b, &Default::default()),
                                        "{ordering:?} descending={descending} a={a:?} b={b:?}");
                                }
                            }
                        }
                    }
                }
            }
        }
    }

    #[test]
    fn bounded_candidates_match_full_sort() {
        let rank = |a: SearchHit, b: SearchHit| {
            crate::min_heap::rank_ordering(b.score, b.doc_id, a.score, a.doc_id)
        };
        let order = |a: &Candidate<'_>, b: &Candidate<'_>| rank(a.hit, b.hit);
        // Reverse identities force replacements at equal scores. Ascending scores
        // force replacements too; neither traversal may grow storage with hits.
        for tied in [false, true] {
            let full = (0..4096).rev().map(|doc_id| crate::min_heap::Result {
                doc_id, score: if tied { 1.0 } else { (4096 - doc_id) as f32 },
                ..Default::default()
            }).collect::<Vec<_>>();
            let mut expected = full.clone();
            expected.sort_by(|a, b| rank(*a, *b));
            for limit in [0, 1, 37] {
                let mut heap = std::collections::BinaryHeap::new();
                for hit in &full {
                    Candidate { hit: *hit, key: "", metadata: Default::default(), order: &order }.retain(&mut heap, limit);
                    assert!(heap.len() <= limit);
                    assert!(heap.capacity() <= (2 * limit).max(4));
                }
                let actual = heap.into_sorted_vec();
                assert_eq!(actual.len(), limit);
                for (actual, expected) in actual.iter().zip(&expected) {
                    assert_eq!((actual.hit.doc_id, actual.hit.score), (expected.doc_id, expected.score));
                }
            }
        }
    }
}
