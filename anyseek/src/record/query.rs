//! Score captured retrieval views, pin candidate sources for readback, and
//! check publication health before returning results.
use super::*;

mod fixed;

pub(super) struct Handle {
    pub index: VectorIndexArc,
    // Keep package pins until the shallow index/shard handles are released.
    _pins: Vec<Arc<lexical::runtime::Runtime>>,
    _memory: crate::storage::build_budget::MemoryLease,
    _scope: Option<crate::resources::Lease>,
}
pub(super) struct Candidate {
    identity: lexical::Identity,
    fingerprint: Option<[u8; 32]>,
    hit: crate::min_heap::Result,
}
impl Candidate {
    async fn is_current(&self, inner: &Inner) -> Result<bool, RecordError> {
        let fingerprint = self.fingerprint
            .ok_or_else(|| storage("WAL candidate cannot resolve through the current index"))?;
        match inner.locations.get(&self.identity.id) {
            Some(&ordinal) => inner.index
                .matches_identity(ordinal, &self.identity, fingerprint).await,
            None => Ok(false),
        }
    }

    pub(super) async fn pin(self, rank: usize, inner: &Inner) -> Result<Option<PinnedCandidate>, RecordError> {
        if !self.is_current(inner).await? {
            return Ok(None);
        }
        let source = inner.state.records.source(&self.identity.id)?
            .ok_or_else(|| storage("published candidate missing from current records"))?;
        Ok(Some(PinnedCandidate { rank, candidate: self, source }))
    }

    pub(super) fn pin_captured(
        self,
        rank: usize,
        corpus: &lexical::runtime_query::PinnedCorpus,
        source: impl FnOnce(&str) -> Result<state_values::RecordSource, RecordError>,
    ) -> Result<PinnedCandidate, RecordError> {
        if !corpus.matches_candidate(self.hit.doc_id, &self.identity) {
            return Err(RecordError::Busy);
        }
        let source = source(&self.identity.id)?;
        Ok(PinnedCandidate { rank, candidate: self, source })
    }
}

pub(super) struct PinnedCandidate {
    rank: usize,
    candidate: Candidate,
    source: state_values::RecordSource,
}
pub(super) struct RetrievalEvidence {
    pub id: String,
    pub version: u64,
    pub expiry: Option<u64>,
    pub score: f32,
}
impl PinnedCandidate {
    fn qualified(&self, evaluation: u64) -> Result<Option<state_values::CurrentRow<'_>>, RecordError> {
        let id = &self.candidate.identity.id;
        let Some(row) = self.source.find(id)? else {
            return Err(storage("published candidate missing from selected records"));
        };
        let version = self.candidate.identity.version;
        let matches = match self.candidate.fingerprint {
            Some(fingerprint) => row.matches_candidate(version, fingerprint),
            None => matches!(&self.source, state_values::RecordSource::Recent(_)) && row.version() == version,
        };
        if !row.visible(evaluation) || !matches {
            return Ok(None);
        }
        Ok(Some(row))
    }

    fn read(&self, fields: Option<&[String]>, evaluation: u64) -> Result<Option<QueryRecord>, RecordError> {
        self.qualified(evaluation)?.map(|row| match row {
            state_values::CurrentRow::Recent(record) => QueryRecord::copy(&record, fields),
            state_values::CurrentRow::Sealed(row) => state_rows::decode(&self.candidate.identity.id, row,
                |record| QueryRecord::copy(&record, fields)),
        }).transpose()
    }

    pub(super) fn strict_evidence(self, evaluation: u64) -> Result<RetrievalEvidence, RecordError> {
        let expiry = self.qualified(evaluation)?.ok_or(RecordError::Busy)?
            .temporal().expire_at_ms;
        Ok(RetrievalEvidence {
            id: self.candidate.identity.id,
            version: self.candidate.identity.version,
            expiry,
            score: self.candidate.hit.score,
        })
    }
}

pub(super) fn observe_busy(request_id: Option<&str>, phase: &'static str, error: RecordError) -> RecordError {
    if matches!(error, RecordError::Busy) && let Some(request_id) = request_id {
        log::debug!("record_query_busy request_id={request_id} phase={phase}");
    }
    error
}

fn trace_readback(request_id: Option<&str>, path: &str, reason: &str) {
    if let Some(request_id) = request_id {
        log::debug!("record_query_readback request_id={request_id} path={path} reason={reason}");
    }
}

fn check_publication(
    inner: &mut Inner, group_revision: u64, indexes_failed: bool, request_id: Option<&str>, phase: &'static str,
) -> Result<(), RecordError> {
    inner.observe_time()?;
    if !inner.healthy || indexes_failed {
        return Err(RecordError::RecoveryRequired);
    }
    // A group replacement cannot be observed as a subset of the old and new
    // membership. Independent updates can instead discard a changed candidate.
    if inner.state.group_publication_revision() != group_revision {
        return Err(observe_busy(request_id, phase, RecordError::Busy));
    }
    Ok(())
}
// Pinned rows already passed identity, revision and fingerprint validation. A stable
// publication and drained consumers prove those validations still apply after I/O.
enum ReadbackCut {
    Pinned { generation: u64, statistics: RecordStatistics },
    Unavailable(&'static str),
}

enum Readback<'a> {
    Locked { inner: tokio::sync::MutexGuard<'a, Inner>, output_revision: u64 },
    Validated(RecordStatistics),
}

impl ReadbackCut {
    fn capture(inner: &Inner, cursors: &index_consumers::Cursors) -> Result<Self, RecordError> {
        use std::sync::atomic::Ordering::Acquire;
        let cut = inner.state.seq;
        if inner.state.records.live_ttl_count() != 0 { return Ok(Self::Unavailable("ttl")); }
        if cursors.lexical.load(Acquire) != cut || cursors.vector.load(Acquire) != cut {
            return Ok(Self::Unavailable("index_lag"));
        }
        let output = inner.output.read().map_err(|_| RecordError::RecoveryRequired)?;
        if output.fenced || output.point_pending.is_some() || output.query_generation == u64::MAX {
            return Ok(Self::Unavailable("pin_unavailable"));
        }
        Ok(Self::Pinned { generation: output.query_generation, statistics: inner.statistics()? })
    }

    async fn validate<'a>(
        self, partition: &'a RecordPartition, group_revision: u64, output_revision: u64, request_id: Option<&str>,
    ) -> Result<Readback<'a>, RecordError> {
        // Wait at most once. Each receiver belongs to one group writer, so a stream
        // of replacements cannot keep this request following new writers.
        let mut waited = false;
        let reason = loop {
            let mut completion = {
                let output = partition.output.read().map_err(|_| RecordError::RecoveryRequired)?;
                if output.fenced {
                    break if matches!(output.point_pending, Some(output::PendingPoint::Independent)) {
                        "independent_pending"
                    } else {
                        "fenced"
                    };
                }
                if output.revision != output_revision { break "output_revision"; }
                match &output.point_pending {
                    Some(output::PendingPoint::Group(completion)) if !waited => completion.clone(),
                    Some(output::PendingPoint::Group(_)) => break "next_group",
                    Some(output::PendingPoint::Independent) => break "independent_pending",
                    None => {
                        let point = output.point.as_ref().ok_or(RecordError::RecoveryRequired)?;
                        if partition.indexes.error().is_some() { return Err(RecordError::RecoveryRequired); }
                        if point.group_revision != group_revision {
                            point.evaluation()?;
                            trace_readback(request_id, "group_changed", if waited { "pending_group" } else { "published" });
                            return Err(observe_busy(request_id, "group_after_readback", RecordError::Busy));
                        }
                        match self {
                            Self::Pinned { generation, mut statistics } if generation == output.query_generation => {
                                statistics.evaluation_time_ms = point.evaluation()?;
                                trace_readback(request_id, "unchanged", if waited { "pending_group" } else { "published" });
                                return Ok(Readback::Validated(statistics));
                            }
                            Self::Pinned { .. } => break "generation_changed",
                            Self::Unavailable(reason) => break reason,
                        }
                    }
                }
            };
            // Closing the channel only wakes the reader. Recheck the selected
            // group, health, clock and generation under the output guard.
            let _ = completion.changed().await;
            waited = true;
        };

        let mut inner = partition.inner.lock().await;
        let check = check_publication(&mut inner, group_revision, partition.indexes.error().is_some(), request_id, "group_after_readback");
        let path = match &check {
            Ok(()) => "locked_revalidate",
            Err(RecordError::Busy) => "locked_group_changed",
            Err(_) => "locked_error",
        };
        trace_readback(request_id, path, if waited { "pending_group" } else { reason });
        check?;
        Ok(Readback::Locked { inner, output_revision })
    }
}

impl Handle {
    pub async fn capture(index: &VectorIndexArc, length: usize) -> Result<Self, RecordError> {
        let root = index.read().await;
        let metadata = checkpoint_codec::json_length(&(&root.meta, &root.schema_map))? as u64;
        // Handle/candidate scaffolding only. Result documents are measured and
        // admitted separately before copying, with leases owned by QueryRecord.
        let buffers = (length as u64)
            .checked_mul(2048)
            .and_then(|n| n.checked_add(65536))
            .ok_or_else(|| storage("query handle budget overflow"))?;
        let quant = (root.turbo_quant.seed_mask.len() as u64)
            .checked_mul(4)
            .ok_or_else(|| storage("query handle budget overflow"))?;
        let bytes = metadata
            .checked_mul(8)
            .and_then(|n| n.checked_add(quant))
            .and_then(|n| n.checked_add(buffers))
            .ok_or_else(|| storage("query handle budget overflow"))?;
        let memory = crate::storage::build_budget::reserve_memory(bytes).map_err(storage)?;
        let scope = crate::resources::Scope::current()
            .map(|scope| scope.bytes(bytes))
            .transpose()
            .map_err(|_| RecordError::Busy)?;
        Ok(Self {
            index: Arc::new(tokio::sync::RwLock::new(root.clone())),
            _pins: root.segments.iter().map(|segment| segment.lexical.clone()).collect(),
            _memory: memory,
            _scope: scope,
        })
    }
    #[cfg(test)]
    pub(super) async fn candidates(
        &self,
        hits: Vec<crate::min_heap::Result>,
    ) -> Result<Vec<Candidate>, RecordError> {
        self.candidates_at_cut(hits, None).await
    }

    pub(super) async fn candidates_at_cut(
        &self,
        hits: Vec<crate::min_heap::Result>,
        wal: Option<&lexical::runtime_query::PinnedCorpus>,
    ) -> Result<Vec<Candidate>, RecordError> {
        let root = self.index.read().await;
        let first = usize::from(wal.is_some());
        let shards =
            futures::future::join_all(root.segments[first..].iter().map(|segment| segment.vector.read())).await;
        if shards.iter().any(|shard| shard.failed) {
            return Err(RecordError::RecoveryRequired);
        }
        let n = root.segments.len();
        let mut candidates = Vec::with_capacity(hits.len());
        for hit in hits {
            let slot = hit.doc_id % n;
            let local = hit.doc_id / n;
            if let Some(wal) = wal.filter(|_| slot == 0) {
                // These identities come directly from the committed Record
                // owners, rather than a physical vector/metadata ordinal.
                let identity = wal.identity_at(hit.doc_id)
                    .ok_or_else(|| storage("WAL candidate outside selected rows"))?.into_owned();
                candidates.push(Candidate { identity, fingerprint: None, hit });
                continue;
            }
            let active = shards[slot - first]
                .active
                .as_ref()
                .ok_or_else(|| storage("query component statistics missing"))?;
            let key = active
                .keys
                .get(local)
                .ok_or_else(|| storage("candidate ordinal outside captured topology"))?;
            candidates.push(Candidate {
                identity: lexical::Identity {
                    id: key.clone(),
                    version: active.revisions.get(local).ok_or_else(|| storage("candidate revision missing"))?.0,
                    revision: active.revisions[local].1,
                },
                fingerprint: Some(*active.fingerprints.get(local)
                    .ok_or_else(|| storage("candidate fingerprint missing"))?),
                hit,
            });
        }
        Ok(candidates)
    }
}

impl RecordPartition {
    pub(super) async fn query_independent(
        &self,
        mut query: RecordQuery,
        output_fields: Option<&[String]>,
        request_id: Option<&str>,
    ) -> Result<(RecordSearch, Option<output::ReadTimeFence>), RecordError> {
        #[cfg(feature = "maintenance-diagnostics")]
        let mut timing = crate::storage::maintenance_timing::Query::new(request_id);
        let time_filters;
        let (handle, evaluation, root, readback_revisions, mut fixed) = {
            let mut inner = self.inner.lock().await;
            #[cfg(feature = "maintenance-diagnostics")]
            timing.stop("capture_wait_us");
            // Retry deferred maintenance during capture so a validated result
            // can leave the query worker without queuing for Inner again.
            self.schedule_maintenance(&mut inner);
            let observed_at = tokio::time::Instant::now();
            inner.observe_time()?;
            if !inner.healthy || self.indexes.error().is_some()
            {
                return Err(RecordError::RecoveryRequired);
            }
            validate(&query, &inner.config)?;
            let handle = inner.index.capture_query(query.length).await
                .map_err(|error| observe_busy(request_id, "capture", error))?;
            let mut filters = query.temporal.take().map(temporal::filters).transpose()?.unwrap_or_default();
            if inner.state.records.live_ttl_count() != 0 {
                filters.push(temporal::expiry_filter(inner.evaluation_time_ms));
            }
            time_filters = filters;
            let fixed = fixed::FixedQuery::capture(self, &inner, &handle, &query, &time_filters, observed_at).await
                .map_err(|error| observe_busy(request_id, "capture", error))?;
            // Only legacy readback needs to detect concurrent changes. A fixed
            // view resolves rows at its cut and carries its own output fence.
            let readback_revisions = if fixed.is_none() {
                let revision = self.output.read().map_err(|_| RecordError::RecoveryRequired)?.healthy_revision()?;
                Some((inner.state.group_publication_revision(), revision))
            } else {
                None
            };
            (
                handle,
                inner.evaluation_time_ms,
                inner.journal.root().to_owned(),
                readback_revisions,
                fixed,
            )
        };
        #[cfg(feature = "maintenance-diagnostics")]
        timing.stop("capture_hold_us");
        #[cfg(test)]
        pause(&root, ".test-query-scoring-pause").await?;
        query.filters.extend(time_filters);
        let channel = match &query.mode {
            SearchMode::Lexical => Some(if query.text.trim().is_empty() {
                "browse"
            } else {
                "lexical"
            }),
            SearchMode::Vector { .. } => Some("vector"),
            _ => None,
        };
        let rank_basis = if !query.sort.is_empty() {
            "requested_order"
        } else if channel == Some("browse") {
            "browse_order"
        } else {
            "score"
        };
        let offset = query.offset;
        // query_output already owns partition admission and the service resource
        // scope. Keep that admission until this one blocking worker joins; do
        // not impose a second process-wide limit across unrelated collections.
        let context = crate::resources::Scope::current();
        let runtime = tokio::runtime::Handle::current();
        let owner = self.clone();
        #[cfg(test)] let scoring_root = root.clone();
        let (handle, result, fixed) = crate::resources::spawn_blocking(move || {
            let _owner = owner;
            let work = async move {
                #[cfg(test)]
                blocking_pause(&scoring_root, ".test-blocking-scoring-pause")?;
                let result = if let Some(view) = &mut fixed {
                    let prepared = if matches!(query.mode, SearchMode::Vector { .. }) {
                        Ok(())
                    } else {
                        view.corpus.materialize_wal_tail(None).await
                    };
                    match prepared {
                        Ok(()) => view.corpus.search_query(query).await,
                        Err(error) => Err(error),
                    }
                } else {
                    lexical::runtime_query::search(
                        &handle.index,
                        query.text,
                        query.vector,
                        query.mode,
                        query.query_type,
                        query.offset,
                        query.length,
                        query.result_type,
                        query.fields,
                        query.filters,
                        query.sort,
                        lexical::Cut {
                            sequence: u64::MAX,
                            evaluation_time_ms: evaluation,
                        },
                    ).await
                };
                Ok::<_, RecordError>((handle, result, fixed))
            };
            runtime.block_on(async move {
                match context {
                    Some(context) => context.run(work).await,
                    None => work.await,
                }
            })
        }).await.map_err(storage)??;
        #[cfg(feature = "maintenance-diagnostics")]
        timing.stop("score_join_us");
        let mut result = result.map_err(|error| observe_busy(request_id, "scoring", error))?;
        let wal = fixed.as_ref().map(|view| &view.corpus).filter(|corpus| corpus.uses_wal_tail());
        let candidates = handle
            .candidates_at_cut(std::mem::take(&mut result.results), wal)
            .await?;
        #[cfg(test)]
        pause(&root, ".test-query-candidates-pause").await?;
        let (cut, records, publication) = if let Some(view) = &fixed {
            let pinned = candidates.into_iter().enumerate().map(|(rank, candidate)| {
                candidate.pin_captured(rank, &view.corpus, |id| view.source(id))
            }).collect::<Result<Vec<_>, _>>()?;
            let selected = pinned.len();
            let records = self.read_candidates(pinned, output_fields, view.statistics.evaluation_time_ms, &root)
                .await.map_err(|error| observe_busy(request_id, "readback", error))?;
            if records.len() != selected {
                return Err(observe_busy(request_id, "readback", RecordError::Busy));
            }
            let reason = if wal.is_some() { "committed_tail" } else { "caught_up" };
            trace_readback(request_id, "fixed", reason);
            (view.statistics.visible_seq, records, Readback::Validated(view.statistics.clone()))
        } else {
            let (group_publication_revision, output_revision) = readback_revisions.expect("legacy readback captured revisions");
            let mut inner = self.inner.lock().await;
            check_publication(&mut inner, group_publication_revision, self.indexes.error().is_some(), request_id, "group_after_scoring")?;
            let (cut, read_time) = (inner.state.seq, inner.evaluation_time_ms);
            let mut pinned = Vec::with_capacity(candidates.len());
            for (rank, candidate) in candidates.into_iter().enumerate() {
                if let Some(candidate) = candidate.pin(rank, &inner).await
                    .map_err(|error| observe_busy(request_id, "candidate_pin", error))? {
                    pinned.push(candidate);
                }
            }
            if pinned.is_empty() {
                (cut, Vec::new(), Readback::Locked { inner, output_revision })
            } else {
                let witness = ReadbackCut::capture(&inner, &self.indexes)?;
                drop(inner);
                let records = self.read_candidates(pinned, output_fields, read_time, &root).await;
                let publication = witness.validate(self, group_publication_revision, output_revision, request_id).await?;
                (cut, records.map_err(|error| observe_busy(request_id, "readback", error))?, publication)
            }
        };
        #[cfg(feature = "maintenance-diagnostics")]
        timing.stop("resolve_candidates_us");
        let mut hits = Vec::with_capacity(records.len());
        for (PinnedCandidate { rank, candidate, source }, record) in records {
            if let Readback::Locked { inner, .. } = &publication
                && (!temporal::visible(&record, inner.evaluation_time_ms)
                    || (inner.state.seq != cut && !source.still_selected(&inner.state.records, &candidate.identity.id)?)
                    || !candidate.is_current(inner).await?)
            {
                continue;
            }
            let channels = if let Some(channel) = channel {
                vec![crate::search::ChannelExplanation {
                    channel: channel.into(),
                    rank: offset + rank,
                    rank_basis: rank_basis.into(),
                    raw_score: if channel == "browse" {
                        None
                    } else {
                        Some(candidate.hit.score)
                    },
                    rrf_contribution: None,
                }]
            } else {
                result
                    .explanations
                    .remove(&candidate.hit.doc_id)
                    .ok_or_else(|| storage("hybrid explanation missing"))?
            };
            hits.push(RecordHit {
                channels,
                record,
                score: candidate.hit.score,
            });
        }
        let statistics = match publication {
            Readback::Validated(statistics) => statistics,
            Readback::Locked { inner, output_revision } => {
                if self.output.read().map_err(|_| RecordError::RecoveryRequired)?.healthy_revision()? != output_revision {
                    return Err(RecordError::RecoveryRequired);
                }
                inner.statistics()?
            }
        };
        let output = RecordSearch {
            evaluation_time_ms: statistics.evaluation_time_ms,
            count_total: result.result_count_total,
            query_terms: result.query_terms,
            visible_seq: statistics.visible_seq,
            hits,
            statistics,
        };
        match fixed {
            Some(view) => view.deliver(output).await,
            None => Ok((output, None)),
        }
    }

    async fn read_candidates(
        &self,
        pinned: Vec<PinnedCandidate>,
        fields: Option<&[String]>,
        evaluation: u64,
        root: &Path,
    ) -> Result<Vec<(PinnedCandidate, QueryRecord)>, RecordError> {
        if pinned.is_empty() {
            return Ok(Vec::new());
        }
        let fields = fields.map(<[String]>::to_vec);
        let owner = self.clone();
        #[cfg(test)]
        let read_root = root.to_owned();
        let _ = root;
        crate::resources::spawn_blocking(move || {
            let _owner = owner;
            #[cfg(test)]
            blocking_pause(&read_root, ".test-blocking-readback-pause")?;
            let mut records = Vec::with_capacity(pinned.len());
            for candidate in pinned {
                if let Some(record) = candidate.read(fields.as_deref(), evaluation)? {
                    records.push((candidate, record));
                }
            }
            Ok(records)
        }).await.map_err(storage)?
    }
}
fn validate(query: &RecordQuery, config: &RecordConfig) -> Result<(), RecordError> {
    if query
        .offset
        .checked_add(query.length)
        .is_none_or(|n| n > config.max_candidates)
    {
        return Err(RecordError::Rejected("candidate budget exceeded".into()));
    }
    if let SearchMode::Hybrid { rrf, .. } = &query.mode {
        if rrf
            .keyword_candidates
            .is_some_and(|n| n > config.max_candidates)
            || rrf
                .vector_candidates
                .is_some_and(|n| n > config.max_candidates)
        {
            return Err(RecordError::Rejected(
                "fusion candidate budget exceeded".into(),
            ));
        }
    }
    Ok(())
}
#[cfg(test)]
pub(super) async fn pause(root: &Path, name: &str) -> Result<(), RecordError> {
    let gate = root.join(name);
    if gate.exists() {
        std::fs::write(root.join(format!("{name}-entered")), b"ready").map_err(storage)?;
        let deadline = std::time::Instant::now() + std::time::Duration::from_secs(20);
        while gate.exists() {
            if std::time::Instant::now() > deadline {
                return Err(storage("query test pause timed out"));
            }
            tokio::time::sleep(std::time::Duration::from_millis(5)).await;
        }
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::super::tests::{config, write};
    use super::*;
    use std::collections::BTreeSet;
    async fn entered(root: &Path, name: &str) {
        tokio::time::timeout(std::time::Duration::from_secs(5), async {
            while !root.join(format!("{name}-entered")).exists() {
                tokio::time::sleep(std::time::Duration::from_millis(5)).await;
            }
        })
        .await
        .unwrap();
    }
    fn replacement(nonce: &str, version: u64, ids: &[&str], body: &str) -> GroupReplace {
        GroupReplace {
            operation_id: OperationId::new(nonce.into()),
            group_id: "group".into(),
            expected_group_version: version,
            records: ids.iter().map(|id| GroupRecord {
                record_id: (*id).into(),
                document: write("unused", id, body, ExpectedVersion::Any).document.unwrap(),
                temporal: None,
            }).collect(),
        }
    }

    #[tokio::test]
    async fn ordinary_queries_read_committed_suffix_with_paused_consumers() {
        for sealed in [false, true] {
            assert_ordinary_reads_committed_suffix(sealed).await;
        }
    }

    #[tokio::test]
    async fn ordinary_queries_use_the_mutable_tail_budget_and_keep_older_bodies() {
        let temporary = tempfile::tempdir().unwrap();
        let root = temporary.path().join("records");
        let mut settings = config();
        settings.max_journal_bytes = 16 * 1024 * 1024;
        let p = RecordPartition::create(&root, settings).await.unwrap();
        for start in [0, 64] {
            let writes = (start..start + 64).map(|n| {
                let id = format!("record-{n:03}");
                write(&id, &id, if n == 0 { "before" } else { "other" }, ExpectedVersion::Absent)
            }).collect::<Vec<_>>();
            let batch = p.write_batch(&writes).await.unwrap();
            assert!(batch.results.iter().all(|item| matches!(item, CommittedItem::Committed(_))));
        }
        p.inner.lock().await.maintain_index_tail().await.unwrap();
        p.write(write("first-tail", "mutable", "before", ExpectedVersion::Absent)).await.unwrap();
        assert!(p.inner.lock().await.state.records.recent_count() > 128);

        let gate = ".test-query-candidates-pause";
        std::fs::write(root.join(gate), b"pause").unwrap();
        let pending = {
            let p = p.clone();
            tokio::spawn(async move { p.search("before".into(), None, SearchMode::Lexical, vec![], 10).await })
        };
        entered(&root, gate).await;
        for lane in ["lexical", "vector"] {
            std::fs::write(root.join(format!(".test-{lane}-consumer-pause")), b"pause").unwrap();
        }
        let mut delete = write("delete-frozen", "record-000", "", ExpectedVersion::Match(1));
        delete.document = None;
        let committed = p.commit_writes(vec![
            write("replace-tail", "mutable", "after", ExpectedVersion::Match(1)),
            delete,
            write("new-tail", "new", "after", ExpectedVersion::Absent),
        ]).await.unwrap();
        assert!(committed.results.iter().all(|item| matches!(item, CommittedItem::Committed(_))));
        let progress = p.committed_progress().await;
        assert_eq!((progress.committed_seq, progress.lexical_seq, progress.vector_seq), (Some(132), 129, 129));
        std::fs::remove_file(root.join(gate)).unwrap();
        let old = pending.await.unwrap().unwrap();
        assert_eq!(old.visible_seq, 129);
        assert_eq!(old.hits.iter().map(|hit| hit.record.record_id.as_str()).collect::<BTreeSet<_>>(),
            BTreeSet::from(["record-000", "mutable"]));
        assert!(old.hits.iter().all(|hit| hit.record.document.as_ref().unwrap()["body"] == "before"));
        let fresh = p.search("after".into(), None, SearchMode::Lexical, vec![], 10).await.unwrap();
        assert_eq!(fresh.visible_seq, 132);
        assert_eq!(fresh.hits.iter().map(|hit| hit.record.record_id.as_str()).collect::<BTreeSet<_>>(),
            BTreeSet::from(["mutable", "new"]));
        assert!(p.search("before".into(), None, SearchMode::Lexical, vec![], 10).await.unwrap().hits.is_empty());
        for lane in ["lexical", "vector"] {
            std::fs::remove_file(root.join(format!(".test-{lane}-consumer-pause"))).unwrap();
        }
        p.inner.lock().await.index.drain_indexes().await.unwrap();
        super::super::tests::wait_maintenance_idle(&p).await;
        p.finish_service_shutdown().await.unwrap();
    }

    #[tokio::test]
    async fn vector_tail_keeps_quantized_threshold_and_selected_field() {
        use crate::search::{ResultSort, SortOrder};
        use crate::vector::{Inference, Quantization};
        use crate::vector_similarity::AnnMode;

        let temp = tempfile::tempdir().unwrap();
        let root = temp.path().join("records");
        let mut settings = config();
        if let Inference::External { quantization, .. } = &mut settings.index.inference {
            *quantization = Quantization::ScalarQuantizationI8;
        }
        settings.schema.push(serde_json::from_value(serde_json::json!({
            "field":"secondary", "field_type":"Json", "store":false, "index_vector":true, "index_lexical":false
        })).unwrap());
        let p = RecordPartition::create(&root, settings).await.unwrap();
        let lanes = ["lexical", "vector"];
        for lane in lanes {
            std::fs::write(root.join(format!(".test-{lane}-consumer-pause")), b"pause").unwrap();
        }
        let writes = [("z", [1.0, 0.0]), ("b", [0.0, 1.0]), ("a", [1.0, 0.0])]
            .into_iter().map(|(id, embedding)| {
                let mut write = write(id, id, "common", ExpectedVersion::Absent);
                write.document.as_mut().unwrap().insert("secondary".into(), serde_json::json!(embedding));
                write
            }).collect();
        let batch = p.commit_writes(writes).await.unwrap();
        assert!(batch.results.iter().all(|item| matches!(item, CommittedItem::Committed(_))));
        let progress = p.committed_progress().await;
        assert_eq!((progress.lexical_seq, progress.vector_seq), (0, 0));
        let query = |ann_mode| RecordQuery {
            temporal: None, text: String::new(), vector: Some(Embedding::F32(vec![1.0, 0.0])),
            mode: SearchMode::Vector { similarity_threshold: Some(0.9), ann_mode },
            query_type: QueryType::Union, offset: 0, length: 2, result_type: ResultType::TopkCount,
            fields: vec!["secondary".into()], filters: vec![],
            sort: vec![ResultSort { field: "_id".into(), order: SortOrder::Descending }],
        };
        let scores = |result: RecordSearch| {
            assert_eq!(result.visible_seq, 3);
            assert_eq!(result.count_total, 2);
            assert_eq!(result.hits.iter().map(|hit| hit.record.record_id.as_str()).collect::<Vec<_>>(), ["z", "a"]);
            result.hits.into_iter().map(|hit| hit.score).collect::<Vec<_>>()
        };
        let tail = scores(p.query(query(AnnMode::All)).await.unwrap());
        assert_eq!(scores(p.query(query(AnnMode::Nprobe(1))).await.unwrap()), tail);
        for lane in lanes {
            std::fs::remove_file(root.join(format!(".test-{lane}-consumer-pause"))).unwrap();
        }
        p.inner.lock().await.index.drain_indexes().await.unwrap();
        assert_eq!(scores(p.query(query(AnnMode::All)).await.unwrap()), tail);
        assert_eq!(scores(p.query(query(AnnMode::Nprobe(1))).await.unwrap()), tail);
        p.finish_service_shutdown().await.unwrap();
    }

    async fn assert_ordinary_reads_committed_suffix(sealed: bool) {
        use crate::search::{ResultSort, SortOrder};
        use std::time::Duration;

        let temporary = tempfile::tempdir().unwrap();
        let root = temporary.path().join("records");
        let mut settings = config();
        settings.schema.push(serde_json::from_value(serde_json::json!({
            "field":"bucket", "field_type":"Int", "store":true, "facet":true, "index_lexical":false
        })).unwrap());
        let p = RecordPartition::create(&root, settings).await.unwrap();
        let row = |nonce, id, body, expected, bucket| {
            let mut request = write(nonce, id, body, expected);
            request.document.as_mut().unwrap().insert("bucket".into(), serde_json::json!(bucket));
            request
        };
        for id in ["a", "b", "c"] {
            p.write(row(id, id, "alpha beta", ExpectedVersion::Absent, 1)).await.unwrap();
        }
        p.write(write("missing-bucket", "e", "alpha beta", ExpectedVersion::Absent)).await.unwrap();
        p.replace_group(replacement("old-group", 0, &["g1", "g2"], "group original"))
            .await.unwrap();
        p.inner.lock().await.index.drain_indexes().await.unwrap();
        if sealed {
            p.compact_journal().await.unwrap();
        }
        assert_eq!(p.inner.lock().await.state.records.has_sealed_base(), sealed);
        let indexed = p.committed_progress().await.committed_seq.unwrap();
        for lane in ["lexical", "vector"] {
            std::fs::write(root.join(format!(".test-{lane}-consumer-pause")), b"pause").unwrap();
        }

        let mut delete = write("delete", "c", "", ExpectedVersion::Match(1));
        delete.document = None;
        let accepted = p.commit_writes(vec![
            row("update", "b", "alpha beta changed", ExpectedVersion::Match(1), 2),
            delete,
            row("insert", "d", "alpha beta new", ExpectedVersion::Absent, 1),
        ]).await.unwrap();
        assert!(accepted.results.iter().all(|item| matches!(item, CommittedItem::Committed(_))));
        tokio::time::timeout(Duration::from_secs(5), async {
            while ["lexical", "vector"].iter().any(|lane| {
                !root.join(format!(".test-{lane}-consumer-started")).exists()
            }) {
                tokio::time::sleep(Duration::from_millis(5)).await;
            }
        }).await.unwrap();
        let progress = p.committed_progress().await;
        assert_eq!((progress.lexical_seq, progress.vector_seq), (indexed, indexed));

        let query = || RecordQuery {
            temporal: None,
            text: "alpha beta".into(),
            vector: None,
            mode: SearchMode::Lexical,
            query_type: QueryType::Intersection,
            offset: 1,
            length: 1,
            result_type: ResultType::TopkCount,
            fields: vec![],
            filters: vec![FacetFilter::Int { field: "bucket".into(), filter: 1..2 }],
            sort: vec![ResultSort { field: "_id".into(), order: SortOrder::Ascending }],
        };
        let lagging = p.query(query()).await.unwrap();
        assert_eq!(lagging.visible_seq, indexed + 3);
        assert_eq!(lagging.count_total, 2);
        assert_eq!(lagging.hits.len(), 1);
        assert_eq!(lagging.hits[0].record.record_id, "d");
        assert_eq!(lagging.hits[0].record.document.as_ref().unwrap()["body"], "alpha beta new");
        assert_eq!(lagging.hits[0].channels[0].rank, 1);
        let mut phrase = query();
        phrase.text = "\"beta new\"".into();
        phrase.offset = 0;
        let phrase = p.query(phrase).await.unwrap();
        assert_eq!(phrase.count_total, 1);
        assert_eq!(phrase.hits[0].record.record_id, "d");
        let sorted = || {
            let mut query = query();
            query.offset = 0;
            query.length = 4;
            query.filters.clear();
            query.sort = vec![
                ResultSort { field: "bucket".into(), order: SortOrder::Descending },
                ResultSort { field: "_id".into(), order: SortOrder::Descending },
            ];
            query
        };
        let ranked = |result: RecordSearch| {
            assert_eq!(result.count_total, 4);
            result.hits.iter().map(|hit| hit.record.record_id.clone()).collect::<Vec<_>>()
        };
        assert_eq!(ranked(p.query(sorted()).await.unwrap()), ["b", "d", "a", "e"]);
        let recall = |mode: SearchMode| {
            let mut query = query();
            if matches!(mode, SearchMode::Vector { .. }) {
                query.text.clear();
                query.fields = vec!["vector".into()];
            }
            query.mode = mode;
            query.vector = Some(Embedding::F32(vec![1.0, 0.0]));
            query.offset = 0;
            query.length = 10;
            query.sort.clear();
            query
        };
        let modes = [
            SearchMode::Vector { similarity_threshold: Some(0.9), ann_mode: crate::vector_similarity::AnnMode::All },
            SearchMode::Hybrid { similarity_threshold: Some(0.9), ann_mode: crate::vector_similarity::AnnMode::Nprobe(1), rrf: Default::default() },
        ];
        let assert_recall = |result: RecordSearch, mode: &SearchMode| {
            assert_eq!(result.count_total, 2);
            assert_eq!(result.hits.iter().map(|hit| hit.record.record_id.as_str()).collect::<BTreeSet<_>>(),
                BTreeSet::from(["a", "d"]));
            assert!(result.hits.iter().all(|hit| hit.channels.iter().any(|channel| channel.channel == "vector")));
            if matches!(mode, SearchMode::Hybrid { .. }) {
                assert!(result.hits.iter().all(|hit| hit.channels.len() == 2));
            }
        };
        for mode in &modes {
            let result = p.query(recall(mode.clone())).await.unwrap();
            assert_eq!(result.visible_seq, indexed + 3);
            assert_recall(result, mode);
        }

        let gate = ".test-query-scoring-pause";
        std::fs::write(root.join(gate), b"pause").unwrap();
        let pending = {
            let p = p.clone();
            tokio::spawn(async move { p.search("group".into(), None, SearchMode::Lexical, vec![], 10).await })
        };
        entered(&root, gate).await;
        for lane in ["lexical", "vector"] {
            std::fs::remove_file(root.join(format!(".test-{lane}-consumer-pause"))).unwrap();
        }
        tokio::time::timeout(Duration::from_secs(10),
            p.replace_group(replacement("new-group", 1, &["g1", "g3"], "group replacement")))
            .await.unwrap().unwrap();
        std::fs::remove_file(root.join(gate)).unwrap();
        let fixed = tokio::time::timeout(Duration::from_secs(5), pending)
            .await.unwrap().unwrap().unwrap();
        assert_eq!(fixed.visible_seq, indexed + 3);
        assert_eq!(fixed.hits.iter().map(|hit| hit.record.record_id.as_str()).collect::<BTreeSet<_>>(),
            BTreeSet::from(["g1", "g2"]));
        assert!(fixed.hits.iter().all(|hit| hit.record.document.as_ref().unwrap()["body"] == "group original"));
        let caught_up = p.query(query()).await.unwrap();
        assert_eq!(caught_up.count_total, lagging.count_total);
        assert_eq!(caught_up.hits[0].record.record_id, lagging.hits[0].record.record_id);
        assert_eq!(ranked(p.query(sorted()).await.unwrap()), ["b", "d", "a", "e"]);
        for mode in &modes {
            assert_recall(p.query(recall(mode.clone())).await.unwrap(), mode);
        }
        p.finish_service_shutdown().await.unwrap();
    }

    #[tokio::test]
    async fn readback_waits_for_group_outcome_without_joining_partition_queue() {
        use std::time::Duration;
        for fail in [false, true] {
            let temporary = tempfile::tempdir().unwrap();
            let root = temporary.path().join("records");
            let mut settings = config();
            settings.max_record_bytes = 1024 * 1024;
            settings.max_journal_bytes = 32 * 1024 * 1024;
            let p = RecordPartition::create(&root, settings).await.unwrap();
            p.replace_group(replacement("old", 0, &["a"], "old")).await.unwrap();
            p.inner.lock().await.index.drain_indexes().await.unwrap();
            let (cut, group, revision) = {
                let inner = p.inner.lock().await;
                (ReadbackCut::capture(&inner, &p.indexes).unwrap(),
                 inner.state.group_publication_revision(), p.output.read().unwrap().revision)
            };
            let gate = root.join(".test-lexical-consumer-pause");
            std::fs::write(&gate, b"pause").unwrap();
            if fail { std::fs::write(root.join(".test-lexical-consumer-fail"), b"fail").unwrap(); }
            let owner = p.clone();
            let writer = tokio::spawn(async move {
                // An oversized group must wait for the index before publication.
                let mut request = replacement("new", 1, &["b", "c", "d"], "new");
                for row in &mut request.records {
                    row.document.insert("not_indexed".into(), "x".repeat(768 * 1024).into());
                }
                owner.replace_group(request).await
            });
            tokio::time::timeout(Duration::from_secs(5), async {
                while !root.join(".test-lexical-consumer-started").exists() {
                    tokio::task::yield_now().await;
                }
            }).await.unwrap();

            // Queue another owner ahead of the reader while the real group is unpublished.
            let other = p.inner.lock();
            tokio::pin!(other);
            assert!(futures::poll!(&mut other).is_pending());
            let validation = cut.validate(&p, group, revision, None);
            tokio::pin!(validation);
            assert!(futures::poll!(&mut validation).is_pending());
            std::fs::remove_file(gate).unwrap();
            let guard = tokio::time::timeout(Duration::from_secs(5), other).await.unwrap();
            if fail {
                drop(guard);
                let result = tokio::time::timeout(Duration::from_secs(5), validation).await.unwrap();
                assert!(matches!(result, Err(RecordError::RecoveryRequired)));
                assert!(writer.await.unwrap().is_err());
            } else {
                let result = tokio::time::timeout(Duration::from_secs(5), validation).await
                    .expect("completed group must be visible while the partition guard is held");
                assert!(matches!(result, Err(RecordError::Busy)));
                drop(guard);
                writer.await.unwrap().unwrap();
            }
            p.finish_service_shutdown().await.unwrap();
        }
    }

    #[tokio::test]
    async fn group_replacement_respects_captured_query_view() {
        fn ids(result: &RecordSearch) -> BTreeSet<String> {
            result.hits.iter().map(|hit| hit.record.record_id.clone()).collect()
        }
        for (gate, sealed) in [
            (".test-query-scoring-pause", false),
            (".test-query-candidates-pause", false),
            (".test-query-scoring-pause", true),
            (".test-blocking-readback-pause", true),
        ] {
            for mode in [
                SearchMode::Lexical,
                SearchMode::Vector { similarity_threshold: None, ann_mode: crate::vector_similarity::AnnMode::All },
                SearchMode::Hybrid { similarity_threshold: None, ann_mode: crate::vector_similarity::AnnMode::All, rrf: Default::default() },
            ] {
                let temporary = tempfile::tempdir().unwrap();
                let root = temporary.path().join("records");
                let p = RecordPartition::create(&root, config()).await.unwrap();
                let group_in_tail = sealed && gate == ".test-query-scoring-pause";
                if group_in_tail {
                    let mut base = write("base", "base", "unrelated", ExpectedVersion::Absent);
                    base.document.as_mut().unwrap().shift_remove("vector");
                    p.write(base).await.unwrap();
                    p.compact_journal().await.unwrap();
                }
                p.replace_group(replacement("old", 0, &["a", "b", "c"], "alpha old")).await.unwrap();
                if sealed && !group_in_tail {
                    p.compact_journal().await.unwrap();
                }
                if sealed {
                    p.inner.lock().await.index.drain_indexes().await.unwrap();
                    let progress = p.committed_progress().await;
                    assert_eq!(Some(progress.lexical_seq), progress.committed_seq);
                    assert_eq!(Some(progress.vector_seq), progress.committed_seq);
                }
                let query = || RecordQuery { temporal: None, text: "alpha".into(),
                    vector: Some(Embedding::F32(vec![1.0, 0.0])), mode: mode.clone(),
                    query_type: QueryType::Union, offset: 0, length: 10,
                    result_type: ResultType::TopkCount, fields: vec![], filters: vec![], sort: vec![] };
                let old_permit = p.output_permit_after_publication().await.unwrap();
                let complete_old = p.query(query()).await.unwrap();
                assert_eq!(ids(&complete_old), BTreeSet::from(["a".into(), "b".into(), "c".into()]));
                std::fs::write(root.join(gate), b"pause").unwrap();
                let pending = { let p = p.clone(); let query = query();
                    tokio::spawn(async move { p.query(query).await }) };
                entered(&root, gate).await;
                tokio::time::timeout(std::time::Duration::from_secs(10),
                    p.replace_group(replacement("new", 1, &["a", "d"], "alpha new")))
                    .await.expect("replacement must finish while retrieval is paused").unwrap();
                std::fs::remove_file(root.join(gate)).unwrap();
                let result = tokio::time::timeout(std::time::Duration::from_secs(5), pending)
                    .await.expect("query must finish after group publication").unwrap();
                let fixed = result.unwrap();
                assert_eq!(fixed.visible_seq, complete_old.visible_seq);
                assert_eq!(fixed.count_total, 3);
                assert_eq!(ids(&fixed), ids(&complete_old));
                assert!(fixed.hits.iter().all(|hit| hit.record.document.as_ref().unwrap()["body"] == "alpha old"));
                let fresh = p.query(query()).await.unwrap();
                assert_eq!(ids(&fresh), BTreeSet::from(["a".into(), "d".into()]));
                assert_eq!(fresh.count_total, 2);
                assert!(fresh.hits.iter().all(|hit| hit.record.document.as_ref().unwrap()["body"] == "alpha new"));
                // A completed response owns its immutable records. A healthy
                // group switch must not invalidate this old complete view.
                old_permit.deliver_after_publication(|| {
                    assert_eq!(ids(&complete_old), BTreeSet::from(["a".into(), "b".into(), "c".into()]));
                    assert!(complete_old.hits.iter().all(|hit| hit.record.document.as_ref().unwrap()["body"] == "alpha old"));
                }).await.unwrap();
                p.inner.lock().await.index.drain_indexes().await.unwrap();
                crate::record::tests::wait_maintenance_idle(&p).await;
                p.finish_service_shutdown().await.unwrap();
            }
        }
    }
    #[tokio::test]
    async fn euclidean_cached_rows_and_rebuild_inputs_require_safe_numbers() {
        use crate::component::{create_index, open_index, Commit};
        use crate::vector::{Inference, Quantization, VectorHeader};
        use crate::vector_similarity::VectorSimilarity;
        for quantization in [Quantization::None, Quantization::ScalarQuantizationI8, Quantization::TurboQuantI8] {
            let root = tempfile::tempdir().unwrap();
            let mut config = crate::record::tests::config();
            if let Inference::External { similarity, quantization: q, .. } = &mut config.index.inference {
                *similarity = VectorSimilarity::Euclidean; *q = quantization;
            }
            let schema = super::super::retrieval_schema(&config);
            let path = root.path().join("component");
            let index = create_index(&path, config.index.clone(), &schema, &config).await.unwrap();
            let component = index.read().await.segments[0].vector.clone();
            let bad = serde_json::from_value(serde_json::json!({"vector":[1e19,0.0]})).unwrap();
            assert!(component.write().await.append(bad).await.is_err());
            assert_eq!(component.read().await.indexed_doc_count, 0);
            component.write().await.append(serde_json::from_value(serde_json::json!({"vector":[1.0,0.0]})).unwrap()).await.unwrap();
            index.commit().await.unwrap();
            // Corrupt only numeric row content, retaining valid file structure.
            // The same lower-level check protects old, authenticated cache data.
            index.read().await.segments[0].lexical.seal().await.unwrap();
            drop(component); drop(index);
            let vector_path = path.join("vectors.bin");
            let original = std::fs::read(&vector_path).unwrap();
            let row = 8; // one level, one cluster, one row
            for value in [f32::INFINITY, 1e19] {
                let mut bytes = original.clone();
                if quantization == Quantization::None {
                    let start = row + size_of::<VectorHeader>();
                    bytes[start..start+4].copy_from_slice(&value.to_ne_bytes());
                } else {
                    let header = bytemuck::pod_read_unaligned::<VectorHeader>(&bytes[row..row+size_of::<VectorHeader>()]);
                    let header = VectorHeader { scale: value, ..header };
                    bytes[row..row+size_of::<VectorHeader>()].copy_from_slice(bytemuck::bytes_of(&header));
                }
                std::fs::write(&vector_path, bytes).unwrap();
                assert!(matches!(open_index(&path, &config).await, Err(RecordError::Rejected(_))));
            }
        }
    }

    #[tokio::test]
    async fn captured_query_fences_failed_components_and_bounds_output() {
        let temporary = tempfile::tempdir().unwrap();
        let mut settings = config();
        settings.max_record_bytes = 1024 * 1024;
        settings.max_journal_bytes = 64 * 1024 * 1024;
        let p = RecordPartition::create(&temporary.path().join("records"), settings).await.unwrap();
        let mut request = write("a", "a", "alpha", ExpectedVersion::Absent);
        request.document.as_mut().unwrap().insert("payload".into(), serde_json::json!("x".repeat(1024 * 1024 - 1024)));
        p.write(request).await.unwrap();
        let inner = p.inner.lock().await;
        let handle = inner.index.capture_query(10).await.unwrap();
        let components = inner.index.components().await;
        components[0].write().await.failed = true;
        let identity = lexical::Identity { id: "a".into(), version: 1, revision: 1 };
        assert!(matches!(inner.index.matches_identity(0, &identity, [0; 32]).await,
            Err(RecordError::RecoveryRequired)));
        assert!(matches!(handle.candidates(vec![]).await,
            Err(RecordError::RecoveryRequired)));
        let failed = lexical::runtime_query::search(&handle.index, String::new(),
            Some(Embedding::F32(vec![1.0, 0.0])), SearchMode::Vector {
                similarity_threshold: None, ann_mode: crate::vector_similarity::AnnMode::All },
            QueryType::Union, 0, 10, ResultType::TopkCount, vec![], vec![], vec![],
            lexical::Cut { sequence: u64::MAX, evaluation_time_ms: inner.evaluation_time_ms }).await;
        assert!(matches!(failed, Err(RecordError::RecoveryRequired)));
        // Exhaust only the caller's byte allowance; the same captured index is healthy.
        components[0].write().await.failed = false;
        let scope = Arc::new(crate::resources::Governor::default())
            .admit("query-bytes".into(), crate::resources::Lane::Foreground, 512 * 1024 * 1024).unwrap();
        assert!(matches!(scope.clone().run(Handle::capture(&handle.index, 10)).await, Err(RecordError::Busy)));
        drop(inner);
        drop(scope);
        let scope = Arc::new(crate::resources::Governor::default())
            .admit("output-bytes".into(), crate::resources::Lane::Foreground, 496 * 1024 * 1024).unwrap();
        let query = || RecordQuery { temporal:None, text:"alpha".into(), vector:None,
            mode:SearchMode::Lexical, query_type:QueryType::Union, offset:0, length:10,
            result_type:ResultType::TopkCount, fields:vec![], filters:vec![], sort:vec![] };
        let projected = scope.clone().run(p.query_output(query(), Some(vec!["body".into()]))).await.unwrap();
        assert_eq!(projected.count_total, 1);
        assert_eq!(projected.hits[0].record.document.as_ref().unwrap().len(), 1);
        assert_eq!(projected.hits[0].record.document.as_ref().unwrap()["body"], "alpha");
        assert!(matches!(scope.clone().run(p.query(query())).await, Err(RecordError::Busy)),
            "full body copy must be rejected by its real output size");
        drop(projected);
        let complete = p.query(query()).await.unwrap();
        assert_eq!(complete.hits[0].record.document.as_ref().unwrap()["payload"].as_str().unwrap().len(), 1024 * 1024 - 1024);


    }

    #[tokio::test]
    async fn independent_lexical_order_joins_by_revision() {
        let temporary = tempfile::tempdir().unwrap();
        let root = temporary.path().join("records");
        let p = RecordPartition::create(&root, config()).await.unwrap();
        for id in ["a", "b"] {
            p.write(write(id, id, "alpha", ExpectedVersion::Absent)).await.unwrap();
        }
        let handle = p.inner.lock().await.index.capture_query(10).await.unwrap();
        let one = lexical::runtime::Runtime::create(&temporary.path().join("lexical-one"), &config()).unwrap();
        let doc = write("unused", "unused", "alpha", ExpectedVersion::Absent).document.unwrap();
        one.append(lexical::Identity { id: "b".into(), version: 1, revision: 2 }, &doc, true).await.unwrap();
        // Same body version, stale enrichment revision must not join the live row.
        one.append(lexical::Identity { id: "a".into(), version: 1, revision: 0 }, &doc, true).await.unwrap();
        one.append(lexical::Identity { id: "a".into(), version: 1, revision: 1 }, &doc, true).await.unwrap();
        one.seal().await.unwrap();
        // Open immutable packages again to exercise persisted identity addresses.
        let one = lexical::runtime::Runtime::open(&temporary.path().join("lexical-one"), &config()).unwrap();
        assert_eq!(one.snapshot().await.unwrap().identities.len(), 3,
            "the stale lexical revision remains present for join validation");
        handle.index.write().await.segments[0].lexical = one;
        let result = lexical::runtime_query::search(&handle.index, "alpha".into(),
            Some(Embedding::F32(vec![1.0, 0.0])), SearchMode::Hybrid {
                similarity_threshold: None, ann_mode: crate::vector_similarity::AnnMode::All, rrf: Default::default() },
            QueryType::Intersection, 0, 10, ResultType::TopkCount, vec![], vec![], vec![],
            lexical::Cut { sequence: u64::MAX, evaluation_time_ms: u64::MAX }).await.unwrap();
        assert_eq!(result.result_count_total, 2);
        let identities = handle.candidates(result.results).await.unwrap().into_iter()
            .map(|candidate| candidate.identity.id).collect::<BTreeSet<_>>();
        assert_eq!(identities, BTreeSet::from(["a".into(), "b".into()]));

        let result = lexical::runtime_query::search(&handle.index, "alpha".into(), None, SearchMode::Lexical,
            QueryType::Intersection, 0, 10, ResultType::TopkCount, vec![], vec![],
            vec![ResultSort { field: "_id".into(), order: crate::search::SortOrder::Descending }],
            lexical::Cut { sequence: u64::MAX, evaluation_time_ms: u64::MAX }).await.unwrap();
        assert_eq!(result.result_count_total, 2);
        let ids = handle.candidates(result.results).await.unwrap().into_iter()
            .map(|candidate| candidate.identity.id).collect::<Vec<_>>();
        assert_eq!(ids, ["b", "a"]);
    }

    #[tokio::test]
    async fn native_join_accepts_lag_but_rejects_unselected_vector_duplicates() {
        let temporary = tempfile::tempdir().unwrap();
        let p = RecordPartition::create(&temporary.path().join("records"), config()).await.unwrap();
        for id in ["a", "b"] {
            p.write(write(id, id, "alpha", ExpectedVersion::Absent)).await.unwrap();
        }
        let handle = p.inner.lock().await.index.capture_query(10).await.unwrap();
        let native = lexical::runtime::Runtime::create(&temporary.path().join("lagging"), &config()).unwrap();
        let doc = write("unused", "unused", "alpha", ExpectedVersion::Absent).document.unwrap();
        native.append(lexical::Identity {id:"a".into(), version:1, revision:1}, &doc, true).await.unwrap();
        native.seal().await.unwrap();
        handle.index.write().await.segments[0].lexical = native;
        for (keys, revisions, duplicate) in [
            (["a", "b"], [(1,1), (1,2)], false),
            (["a", "a"], [(1,1), (1,2)], false),
            (["z", "z"], [(1,7), (1,7)], true),
        ] {
            {
                let root = handle.index.read().await;
                let mut shard = root.segments[0].vector.write().await;
                let active = shard.active.as_mut().unwrap();
                active.keys = keys.into_iter().map(str::to_owned).collect();
                active.revisions = revisions.to_vec();
            }
            let result = lexical::runtime_query::search(&handle.index, "alpha".into(), None,
                SearchMode::Lexical, QueryType::Union, 0, 10, ResultType::Count,
                vec![], vec![], vec![], lexical::Cut {sequence:u64::MAX, evaluation_time_ms:u64::MAX}).await;
            if duplicate {
                assert!(matches!(result, Err(RecordError::Storage(message))
                    if message == "duplicate live vector revision identity"));
            } else { assert_eq!(result.unwrap().result_count_total, 1); }
        }
        // Restore the test-mutated metadata before ordinary shutdown.
        {
            let root = handle.index.read().await;
            let mut shard = root.segments[0].vector.write().await;
            let active = shard.active.as_mut().unwrap();
            active.keys = vec!["a".into(), "b".into()];
            active.revisions = vec![(1,1), (1,2)];
        }
        drop(handle);
        p.finish_service_shutdown().await.unwrap();
    }

    #[tokio::test]
    async fn candidate_deadline_is_rechecked_after_readback_without_persistence() {
        for lagging in [false, true] {
            assert_candidate_deadline_is_rechecked(lagging).await;
        }
    }

    async fn assert_candidate_deadline_is_rechecked(lagging: bool) {
        use std::time::Duration;
        struct Clock(std::sync::atomic::AtomicU64);
        impl temporal::Clock for Clock {fn now_ms(&self)->Result<u64,RecordError>{Ok(self.0.load(std::sync::atomic::Ordering::SeqCst))}}
        let temporary=tempfile::tempdir().unwrap();let root=temporary.path().join("records");
        let p=RecordPartition::create(&root,config()).await.unwrap();
        let clock=Arc::new(Clock(std::sync::atomic::AtomicU64::new(1000)));
        p.inner.lock().await.set_clock(clock.clone());
        let expiring = |id, expire_at_ms| {
            let mut request = write(id, id, "alpha", ExpectedVersion::Absent);
            request.temporal = Some(TemporalMetadata { expire_at_ms, ..Default::default() });
            request
        };
        let writes = vec![expiring("a", Some(61_000)), expiring("b", Some(31_000)), expiring("c", None)];
        let lanes = ["lexical", "vector"];
        if lagging {
            for lane in lanes {
                std::fs::write(root.join(format!(".test-{lane}-consumer-pause")), b"pause").unwrap();
            }
            let batch = p.commit_writes(writes).await.unwrap();
            assert!(batch.results.iter().all(|item| matches!(item, CommittedItem::Committed(_))));
            let progress = p.committed_progress().await;
            assert_eq!((progress.lexical_seq, progress.vector_seq), (0, 0));
        } else {
            for request in writes { p.write(request).await.unwrap(); }
            p.compact_journal().await.unwrap();
        }
        // Keep background reclamation out of this test. TTL filtering itself
        // must leave the committed sequence and durable rows untouched.
        let writer = p.writer.lock().await;
        clock.0.store(31_000, std::sync::atomic::Ordering::SeqCst);
        let before = p.search("alpha".into(), None, SearchMode::Lexical, vec![], 10).await.unwrap();
        assert_eq!(before.visible_seq, 3);
        assert_eq!(before.statistics.active_records, 2);
        assert_eq!(before.count_total, 2);
        assert_eq!(before.hits.iter().map(|hit| hit.record.record_id.as_str()).collect::<BTreeSet<_>>(), BTreeSet::from(["a", "c"]));
        let gate=".test-blocking-readback-pause";std::fs::write(root.join(gate),b"pause").unwrap();
        let pending={let p=p.clone();tokio::spawn(async move {p.search("alpha".into(),None,SearchMode::Lexical,vec![],10).await})};
        entered(&root,gate).await;
        clock.0.store(61_000,std::sync::atomic::Ordering::SeqCst);
        std::fs::remove_file(root.join(gate)).unwrap();
        let result=tokio::time::timeout(Duration::from_secs(3),pending)
            .await.expect("final TTL revalidation must not wait for writer").unwrap().unwrap();
        assert_eq!(result.evaluation_time_ms, 61_000);
        assert_eq!(result.visible_seq, 3);
        assert_eq!(result.count_total, 2);
        assert_eq!(result.statistics.active_records, 2);
        assert_eq!(result.hits.len(), 1);
        assert_eq!(result.hits[0].record.record_id, "c");
        assert_eq!(p.statistics().await.unwrap().active_records, 1);
        let inner = p.inner.lock().await;
        assert_eq!(inner.state.seq,3,"deadline revalidation is read-only");
        assert_eq!(inner.state.time_watermark_ms,1000);
        assert!(inner.state.records.load("a").unwrap().unwrap().document.is_some());
        assert!(inner.state.records.load("a").unwrap().unwrap().expired_at_ms.is_none());
        drop(inner);
        if lagging {
            for lane in lanes {
                std::fs::remove_file(root.join(format!(".test-{lane}-consumer-pause"))).unwrap();
            }
        }
        drop(writer);
        super::super::tests::settle_maintenance(&p).await;
        p.finish_service_shutdown().await.unwrap();
    }

    #[tokio::test]
    async fn captured_candidates_survive_cache_rebuild_with_new_physical_rows() {
        let temporary = tempfile::tempdir().unwrap();
        let root = temporary.path().join("records");
        let p = RecordPartition::create(&root, config()).await.unwrap();
        p.write(write("a", "a", "alpha", ExpectedVersion::Absent)).await.unwrap();
        p.write(write("b", "b", "beta", ExpectedVersion::Absent)).await.unwrap();
        let gate = ".test-query-candidates-pause";
        std::fs::write(root.join(gate), b"pause").unwrap();
        let pending = { let p = p.clone(); tokio::spawn(async move {
            p.search("alpha".into(), None, SearchMode::Lexical, vec![], 10).await
        }) };
        entered(&root, gate).await;
        {
            let mut inner = p.inner.lock().await;
            // Rebuild uses sequence 2, while a's captured indexing revision is 1.
            let (index, ordinals) = build(&root, &inner.config, &inner.state).await.unwrap();
            inner.index = index;
            inner.locations = ordinals.iter().enumerate().map(|(i, id)| (id.clone(), i)).collect();
            inner.ordinals = ordinals;
        }
        std::fs::remove_file(root.join(gate)).unwrap();
        let result = pending.await.unwrap().unwrap();
        assert_eq!(result.hits.len(), 1);
        assert_eq!(result.hits[0].record.record_id, "a");
    }

    #[tokio::test]
    async fn captured_candidate_respects_same_body_version_vector_patch() {
        for fixed in [false, true] {
            assert_candidate_respects_vector_patch(fixed).await;
        }
    }

    async fn assert_candidate_respects_vector_patch(fixed: bool) {
        let temporary = tempfile::tempdir().unwrap();
        let root = temporary.path().join("records");
        let p = query_test_partition(&root, fixed).await;
        let mut initial = write("initial", "a", "alpha", ExpectedVersion::Absent);
        initial.document.as_mut().unwrap().shift_remove("vector");
        let initial_seq = p.write(initial).await.unwrap().seq;
        let gate = ".test-query-candidates-pause";
        std::fs::write(root.join(gate), b"pause").unwrap();
        let pending = { let p = p.clone(); tokio::spawn(async move {
            p.search("alpha".into(), None, SearchMode::Lexical, vec![], 10).await
        }) };
        entered(&root, gate).await;
        let mut patch = write("patch", "a", "", ExpectedVersion::Match(1));
        patch.document = None;
        patch.vector_patch = Some(serde_json::from_value(serde_json::json!({"vector": [1.0, 0.0]})).unwrap());
        let receipt = p.write(patch).await.unwrap();
        assert_eq!(receipt.version, 1);
        std::fs::remove_file(root.join(gate)).unwrap();
        let prior = pending.await.unwrap().unwrap();
        if fixed {
            assert_eq!(prior.visible_seq, 1);
            assert_eq!(prior.hits.len(), 1);
            assert!(!prior.hits[0].record.document.as_ref().unwrap().contains_key("vector"));
        } else {
            assert!(prior.hits.is_empty());
        }
        let fresh = p.search("alpha".into(), None, SearchMode::Lexical, vec![], 10).await.unwrap();
        assert_eq!(fresh.visible_seq, initial_seq + 1);
        assert_eq!(fresh.hits[0].record.document.as_ref().unwrap()["vector"], serde_json::json!([1.0, 0.0]));
    }

    #[tokio::test]
    async fn scoring_releases_record_guard_and_keeps_the_captured_view() {
        let temporary = tempfile::tempdir().unwrap();
        let root = temporary.path().join("records");
        let p = RecordPartition::create(&root, config()).await.unwrap();

        p
            .commit_writes(vec![write("first", "a", "alpha", ExpectedVersion::Absent)])
            .await
            .unwrap();
        p.inner.lock().await.index.drain_indexes().await.unwrap();
        let gate = ".test-query-scoring-pause";
        std::fs::write(root.join(gate), b"pause").unwrap();
        let pending = {
            let p = p.clone();
            tokio::spawn(async move {
                p.search(
                    "alpha".into(),
                    Some(Embedding::F32(vec![1.0, 0.0])),
                    SearchMode::Hybrid {
                        similarity_threshold: None,
                        ann_mode: crate::vector_similarity::AnnMode::All,
                        rrf: Default::default(),
                    },
                    vec![],
                    10,
                )
                .await
            })
        };
        entered(&root, gate).await;
        // Check the mutex directly: durable commit/native flush time is not a
        // mutex latency assertion. Initial consumers have already been drained.
        drop(p.inner.try_lock().expect("paused scoring must not own the Record mutex"));
        // Publication must still complete within the query
        // pause window, before releasing the query to finish its captured view.
        tokio::time::timeout(std::time::Duration::from_secs(10), async {
            p
                .commit_writes(vec![write("second", "b", "alpha", ExpectedVersion::Absent)])
                .await
                .unwrap();
            p.inner.lock().await.index.drain_indexes().await.unwrap();
        })
        .await
        .expect("write and index publication must finish while scoring is paused");
        std::fs::remove_file(root.join(gate)).unwrap();
        let result = pending.await.unwrap().unwrap();
        assert_eq!(result.visible_seq, 1);
        assert_eq!(result.hits.len(), 1);
        assert_eq!(result.hits[0].record.record_id, "a");
        assert_eq!(p.search("alpha".into(), None, SearchMode::Lexical, vec![], 10).await.unwrap().hits.len(), 2);
    }
    #[tokio::test]
    async fn unchanged_readback_finishes_while_partition_guard_is_held() {
        let temporary = tempfile::tempdir().unwrap();
        let root = temporary.path().join("records");
        let p = RecordPartition::create(&root, config()).await.unwrap();
        p.write(write("a", "a", "alpha", ExpectedVersion::Absent)).await.unwrap();
        p.compact_journal().await.unwrap();
        let gate = ".test-blocking-readback-pause";
        std::fs::write(root.join(gate), b"pause").unwrap();
        let owner = p.clone();
        let query = tokio::spawn(async move {
            owner.query(RecordQuery {
                temporal: None, text: "alpha".into(), vector: None, mode: SearchMode::Lexical,
                query_type: QueryType::Union, offset: 0, length: 10, result_type: ResultType::TopkCount,
                fields: vec![], filters: vec![], sort: vec![],
            }).await
        });
        entered(&root, gate).await;
        let guard = p.inner.lock().await;
        let mut expected = guard.statistics().unwrap();
        std::fs::remove_file(root.join(gate)).unwrap();
        let found = tokio::time::timeout(std::time::Duration::from_secs(3), query)
            .await.expect("query could not return a validated result while Inner was held").unwrap().unwrap();
        assert!(found.evaluation_time_ms >= expected.evaluation_time_ms);
        expected.evaluation_time_ms = found.evaluation_time_ms;
        assert_eq!(found.statistics, expected);
        assert_eq!(found.visible_seq, 1);
        assert_eq!(found.hits.len(), 1);
        assert_eq!(found.hits[0].record.record_id, "a");
        drop(guard);
        p.finish_service_shutdown().await.unwrap();
    }

    #[tokio::test]
    async fn candidate_revalidation_drops_updated_and_deleted_rows_without_full_state_clone() {
        let temporary = tempfile::tempdir().unwrap();
        let root = temporary.path().join("records");
        let p = query_test_partition(&root, false).await;

        p
            .commit_writes(vec![
                write("a", "a", "alpha", ExpectedVersion::Absent),
                write("b", "b", "alpha", ExpectedVersion::Absent),
                write("c", "c", "alpha intact", ExpectedVersion::Absent),
            ])
            .await
            .unwrap();
        p.inner.lock().await.index.drain_indexes().await.unwrap();
        p.compact_journal().await.unwrap();
        let gate = ".test-blocking-readback-pause";
        std::fs::write(root.join(gate), b"pause").unwrap();
        let pending = {
            let p = p.clone();
            tokio::spawn(async move {
                p.search("alpha".into(), None, SearchMode::Lexical, vec![], 10)
                    .await
            })
        };
        entered(&root, gate).await;
        drop(p.inner.try_lock().expect("sealed readback must not hold the Record guard"));
        let mut delete = write("delete", "b", "", ExpectedVersion::Match(1));
        delete.document = None;
        tokio::time::timeout(std::time::Duration::from_secs(3), async {
            p
                .commit_writes(vec![
                    write("update", "a", "beta", ExpectedVersion::Match(1)),
                    delete,
                ])
                .await
                .unwrap();
            p.inner.lock().await.index.drain_indexes().await.unwrap();
        })
        .await
        .unwrap();
        std::fs::remove_file(root.join(gate)).unwrap();
        let result = pending.await.unwrap().unwrap();
        assert_eq!(result.hits.len(), 1);
        assert_eq!(result.hits[0].record.record_id, "c");
        assert_eq!(result.hits[0].record.document.as_ref().unwrap()["body"], "alpha intact");
        assert_eq!(
            result.count_total, 3,
            "count describes the observed index candidates"
        );
        assert_eq!(result.visible_seq, 5);
        p.finish_service_shutdown().await.unwrap();
    }
}

#[cfg(test)]
pub(super) fn blocking_pause(root: &Path, name: &str) -> Result<(), RecordError> {
    let marker = root.join(name);
    if marker.exists() {
        std::fs::write(root.join(format!("{name}-entered")), b"ready").map_err(storage)?;
        let deadline = std::time::Instant::now() + std::time::Duration::from_secs(15);
        while marker.exists() {
            if std::time::Instant::now() >= deadline {
                return Err(storage("blocking query pause timed out"));
            }
            std::thread::sleep(std::time::Duration::from_millis(2));
        }
    }
    Ok(())
}

#[cfg(test)]
pub(super) async fn query_test_partition(root: &Path, fixed: bool) -> RecordPartition {
    let settings = super::tests::config();
    let budget = settings.max_journal_bytes;
    let p = RecordPartition::create(root, settings).await.unwrap();
    if fixed { return p; }
    // Archive-backed reads still require legacy revalidation.
    let backup = root.with_extension("backup");
    let medium = root.with_extension("archive");
    std::fs::create_dir(&medium).unwrap();
    p.finish_service_shutdown().await.unwrap();
    drop(p);
    RecordPartition::export_local_archive_base(root, &backup, budget).await.unwrap();
    RecordPartition::enroll_local_archive(root, &backup, &medium, budget, budget * 4, 4, false).await.unwrap();
    RecordPartition::open(root, budget).await.unwrap()
}

#[cfg(test)]
#[tokio::test(flavor = "current_thread")]
async fn blocking_scoring_keeps_single_thread_timer_and_small_task_responsive() {
    use super::tests::{config, write};
    let temporary = tempfile::tempdir().unwrap();
    let root = temporary.path().join("records");
    let p = RecordPartition::create(&root, config()).await.unwrap();
    p.write(write("timer", "row", "alpha", ExpectedVersion::Absent)).await.unwrap();
    let marker = root.join(".test-blocking-scoring-pause");
    std::fs::write(&marker, b"pause").unwrap();
    let task = { let p = p.clone(); tokio::spawn(async move {
        p.query_independent(RecordQuery {
            text: "alpha".into(), vector: None, query_type: QueryType::Intersection,
            mode: SearchMode::Lexical, offset: 0, length: 10, result_type: ResultType::TopkCount,
            fields: vec![], filters: vec![], sort: vec![], temporal: None,
        }, None, None).await
    }) };
    tokio::time::timeout(std::time::Duration::from_secs(2), async {
        while !root.join(".test-blocking-scoring-pause-entered").exists() { tokio::task::yield_now().await; }
        let start = std::time::Instant::now();
        tokio::time::sleep(std::time::Duration::from_millis(10)).await;
        assert!(start.elapsed() < std::time::Duration::from_secs(1));
        assert_eq!(tokio::spawn(async { 42 }).await.unwrap(), 42);
        assert!(!task.is_finished());
    }).await.unwrap();
    std::fs::remove_file(marker).unwrap();
    assert_eq!(task.await.unwrap().unwrap().0.hits.len(), 1);
}

#[cfg(test)]
#[tokio::test(flavor = "current_thread")]
async fn cancelled_scoring_retains_request_slot_until_worker_finishes() {
    use super::tests::{config, write};
    let temporary = tempfile::tempdir().unwrap();
    let root = temporary.path().join("records");
    let p = RecordPartition::create(&root, config()).await.unwrap();
    p.write(write("cancel", "row", "alpha", ExpectedVersion::Absent)).await.unwrap();
    let available = p.admission.available_permits();
    let marker = root.join(".test-blocking-scoring-pause");
    std::fs::write(&marker, b"pause").unwrap();
    let caller = { let p = p.clone(); tokio::spawn(async move {
        p.search("alpha".into(), None, SearchMode::Lexical, vec![], 10).await
    }) };
    tokio::time::timeout(std::time::Duration::from_secs(2), async {
        while !root.join(".test-blocking-scoring-pause-entered").exists() { tokio::task::yield_now().await; }
    }).await.unwrap();
    caller.abort();
    assert!(caller.await.unwrap_err().is_cancelled());
    assert_eq!(p.admission.available_permits(), available - 1);
    std::fs::remove_file(marker).unwrap();
    tokio::time::timeout(std::time::Duration::from_secs(5), async {
        while p.admission.available_permits() != available { tokio::task::yield_now().await; }
    }).await.unwrap();
    assert_eq!(p.search("alpha".into(), None, SearchMode::Lexical, vec![], 10).await.unwrap().hits.len(), 1);
}
