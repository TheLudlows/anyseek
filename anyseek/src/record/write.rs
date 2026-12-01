//! Shared bounded Record execution. Successful results are durable business decisions.
//! Index publication can be synchronous or asynchronous; both use the same canonical commit path.
use super::*;
use crate::record::lexical::runtime_query::{MAX_OVERLAY_BYTES, MAX_OVERLAY_ROWS};
use futures::FutureExt;
mod planning;
mod persistence;
pub(super) use persistence::{RemoteUpload, UploadedBatch};
use planning::PlanningView;

/// Only the completed prefix has definite outcomes. Busy and uncertain
/// outcomes keep their original identity and leave the suffix pending.
pub(super) struct BatchResult {
    pub results: Vec<Result<WriteReceipt, RecordError>>,
    pub stop: Option<RecordError>,
}

/// In-memory scope only: entering publication is not proof of commitment.
#[derive(Default, Debug)]
pub(super) struct AttemptScope {
    pub persistence_attempted: Vec<usize>,
    pub replayed: Vec<(usize, WriteReceipt)>,
}

#[derive(Debug)]
pub(super) struct BatchFailure {
    pub error: RecordError,
    /// None means task infrastructure failed before returning its scope.
    pub scope: Option<AttemptScope>,
}
impl From<RecordError> for BatchFailure {
    fn from(error: RecordError) -> Self {
        Self {
            error,
            scope: Some(AttemptScope::default()),
        }
    }
}
pub(super) fn requires_recovery(error: &RecordError) -> bool {
    matches!(
        error,
        RecordError::RecoveryRequired
            | RecordError::OutcomeUnknown(_)
            | RecordError::DurablePending(_)
    )
}

pub(super) fn definite(error: &RecordError) -> bool {
    matches!(
        error,
        RecordError::Rejected(_) | RecordError::Conflict(_) | RecordError::OperationExpired
    )
}

const MAX_BATCH_RECORDS: usize = 64;
const MAX_BATCH_BYTES: usize = 4 * 1024 * 1024;

/// Immutable request windows share one measured byte prefix. Advancing after a
/// definite decision must not clone or reserialize the unattempted suffix.
pub(super) struct BoundedInputs<'a> {
    requests: &'a [RecordWrite],
    ends: [usize; MAX_BATCH_RECORDS + 1],
    offset: usize,
}
impl<'a> BoundedInputs<'a> {
    pub fn new(requests: &'a [RecordWrite]) -> Result<Self, RecordError> {
        if requests.is_empty() || requests.len() > MAX_BATCH_RECORDS {
            return Err(RecordError::Rejected("invalid Record batch size".into()));
        }
        let mut ends = [0usize; MAX_BATCH_RECORDS + 1];
        for (i, request) in requests.iter().enumerate() {
            ends[i + 1] = ends[i].checked_add(checkpoint_codec::json_length(request)?)
                .filter(|total| *total <= MAX_BATCH_BYTES)
                .ok_or_else(|| RecordError::Rejected("Record batch byte budget exceeded".into()))?;
        }
        Ok(Self { requests, ends, offset: 0 })
    }
    fn requests(&self) -> &[RecordWrite] { &self.requests[self.offset..] }
    fn bytes(&self) -> usize { self.ends[self.requests.len()] - self.ends[self.offset] }
    pub fn offset(&self) -> usize { self.offset }
    pub fn advance(&mut self, count: usize) {
        assert!(count <= self.requests.len() - self.offset);
        self.offset += count;
    }
}

#[derive(Clone, Copy, PartialEq, Eq)]
pub(super) enum IndexDelivery {
    Synchronous,
    Asynchronous,
}

/// Capacity held by the writer for a complete queryable publication.
#[derive(Default)]
pub(super) struct TailBudget {
    bytes: usize,
    rows: usize,
}

impl TailBudget {
    pub(super) fn fits(&self, bytes: usize, rows: usize) -> bool {
        self.bytes.saturating_add(bytes) <= MAX_OVERLAY_BYTES
            && self.rows.saturating_add(rows) <= MAX_OVERLAY_ROWS
    }

    fn add(&mut self, bytes: usize, rows: usize) {
        self.bytes += bytes;
        self.rows += rows;
    }
}

// This borrow is the ordinary write's basis proof. The owned writer was acquired
// before capture and cannot be released until this batch is consumed/discarded.
// All live canonical mutators use this same mutex; see the write proof in docs/record-model.md.
struct PreparedBatch<'writer> {
    _writer: &'writer tokio::sync::OwnedMutexGuard<()>,
    plans: Vec<mutation::PreparedWrite>,
    publication: Vec<Option<state_memory::Prepared>>,
    result: BatchResult,
    base_seq: u64,
    expires_at: Option<u64>,
}


impl RecordPartition {
    /// Run an admitted prefix in order, deciding each command against preceding
    /// planned state. The admitted prefix shares a durable publication; it is
    /// not an all-or-nothing business batch.
    /// A definite rejection ends the prefix; an unprocessed suffix has no result.
    #[cfg(test)]
    pub(super) async fn execute_writes(
        &self,
        requests: Vec<RecordWrite>,
        delivery: IndexDelivery,
    ) -> Result<BatchResult, RecordError> {
        // Low-level cancellation probes need the owner supplied by public
        // write/commit_writes in production; the executor itself is now inline.
        let partition = self.clone();
        crate::resources::spawn(async move {
            partition.execute_writes_detailed(&requests, delivery).await
        }).await
            .map_err(|error| RecordError::OutcomeUnknown(error.to_string()))?
            .map_err(|failure| {
                // Low-level tests inspect the original recovery error contract.
                let BatchFailure {
                    error,
                    scope: _scope,
                } = failure;
                error
            })
    }

    // Test adapter for low-level fault probes without an existing input window.
    #[cfg(test)]
    pub(super) async fn execute_writes_detailed(
        &self,
        requests: &[RecordWrite],
        delivery: IndexDelivery,
    ) -> Result<BatchResult, BatchFailure> {
        let input = BoundedInputs::new(requests)?;
        self.execute_input(&input, delivery).await
    }

    /// Execute within an already-owned write task. The caller must not drop this
    /// future on client cancellation: synchronous delivery and run_queue own it.
    pub(super) async fn execute_input(
        &self,
        input: &BoundedInputs<'_>,
        delivery: IndexDelivery,
    ) -> Result<BatchResult, BatchFailure> {
        let requests = input.requests();
        let bytes = input.bytes();
        // Retain queue/planner ownership until the owned task finishes, even if
        // the caller cancels. The existing admission semaphore bounds waiters.
        // The input stays with its owner. Admit one bounded planning window
        // before cloning individual commands, never a repeated suffix Vec.
        let memory = crate::storage::build_budget::reserve_memory((bytes as u64) * 32)
            .map_err(|_| RecordError::Busy)?;
        let permit = self
            .admission
            .clone()
            .try_acquire_owned()
            .map_err(|_| RecordError::Busy)?;
        let partition = self;
        // Preserve the old JoinError boundary around writer acquisition and
        // cleanup. Publication panics below retain their attempted-item scope;
        // a panic outside it has no trustworthy scope, just like task failure.
        std::panic::AssertUnwindSafe(async move {
            let _permit = permit;
            let _memory = memory;
            let writer = partition.writer.clone().lock_owned().await;
            #[cfg(test)]
            if partition.inner.lock().await.journal.root().join(".test-write-owner-panic").exists() {
                panic!("injected owner panic outside publication scope");
            }
            let mut scope = AttemptScope::default();
            let result = std::panic::AssertUnwindSafe(async {
                let mut inner = partition.inner.lock().await;
                if !inner.healthy {
                    return Err(RecordError::RecoveryRequired);
                }
                inner.observe_time()?;
                let base_seq = inner.state.seq;
                let synchronous = !matches!(delivery, IndexDelivery::Asynchronous);
                if synchronous {
                    inner.index.drain_indexes().await?;
                }
                inner
                    .index
                    .begin_batch(partition.indexes.clone(), Arc::downgrade(&partition.inner))
                    .await?;
                drop(inner);
                let prepared = partition.prepare_batch(&writer, requests, delivery).await;
                inner = partition.inner.lock().await;
                if let Ok(prepared) = &prepared {
                    scope.replayed = prepared
                        .result
                        .results
                        .iter()
                        .enumerate()
                        .filter_map(|(i, result)| {
                            result
                                .as_ref()
                                .ok()
                                .filter(|r| r.seq <= prepared.base_seq)
                                .map(|r| (i, r.clone()))
                        })
                        .collect();
                    if let Some(error) = prepared
                        .result
                        .stop
                        .as_ref()
                        .filter(|e| requires_recovery(e))
                    {
                        return Err(error.clone());
                    }
                }
                let result = match prepared {
                    Ok(prepared) => {
                        let result;
                        (inner, result) = partition.persist_prepared(inner, prepared, &mut scope).await;
                        result
                    }
                    Err(error) => Err(error),
                };
                let stop = match &result {
                    Ok(batch) => batch.stop.as_ref(),
                    Err(error) => Some(error),
                };
                if stop.is_some_and(requires_recovery) {
                    inner.fence_failed_write();
                }
                if !inner.healthy {
                    inner.index.abort_batch();
                    return Err(match result {
                        Err(error) => error,
                        Ok(batch) => batch.stop.unwrap_or(RecordError::RecoveryRequired),
                    });
                }
                // Preserve sparse known replays when publication never starts (e.g.
                // TTL revalidation or Busy). The scoped failure carries their receipts.
                let interrupted = result.as_ref().err().cloned();
                let batch = match result {
                    Ok(batch) => batch,
                    Err(error) => BatchResult {
                        results: Vec::new(),
                        stop: Some(error),
                    },
                };
                let sequence = inner.state.seq;
                if sequence == base_seq {
                    // Replays and refused writes already have a submitted cut.
                    if partition.indexes.error().is_some() {
                        inner.fence_failed_write();
                        return Err(RecordError::RecoveryRequired);
                    }
                    inner.index.abort_batch();
                } else {
                    // Synchronous callers join the same publication that local
                    // queryable writes let the consumers complete in the background.
                    inner.output.write().map_err(|_| RecordError::RecoveryRequired)?.fenced = true;
                    if let Err(error) = inner.index.finish_batch(sequence, synchronous).await {
                        inner.fence_failed_write();
                        log::error!("Record batch publication failed at sequence {sequence}: {error:?}");
                        return Err(RecordError::DurablePending(sequence));
                    }
                    inner.publish_point_view(Some(false))?;
                }
                interrupted.map_or(Ok(batch), Err)
            })
            .catch_unwind()
            .await;
            let result = result.unwrap_or_else(|_| {
                Err(RecordError::OutcomeUnknown(
                    "Record batch task unwound".into(),
                ))
            });
            if result.as_ref().err().is_some_and(requires_recovery) {
                // Keep writer ownership through cleanup, including unwind during upload.
                partition.inner.lock().await.fence_failed_write();
            }
            drop(writer);
            partition.kick_maintenance().await;
            result.map_err(|error| BatchFailure {
                error,
                scope: Some(scope),
            })
        })
        .catch_unwind()
        .await
        .map_err(|_| BatchFailure {
            error: RecordError::OutcomeUnknown("Record batch executor unwound".into()),
            scope: None,
        })?
    }
}

impl Inner {
    pub(super) fn supports_queryable_tail(&self) -> bool {
        self.remote.is_none() && self.archive.is_none()
    }

    pub(super) async fn tail_budget(&self) -> Result<TailBudget, RecordError> {
        let rows = self.index.submitted_tail_rows();
        if rows > MAX_OVERLAY_ROWS {
            // A cold rebuild can fill the initial component. Seal it before
            // admitting new work against a bounded tail.
            return Ok(TailBudget { bytes: 0, rows });
        }
        let segments = self.index.component_count().await;
        let recent = self.state.records.recent_rows()?;
        let bytes = self.ordinary_tail_rows(&recent, segments).try_fold(0usize, |total, row| {
            total.checked_add(row?.wire_bytes()).ok_or(RecordError::Busy)
        })?;
        Ok(TailBudget { bytes, rows })
    }

    pub(super) async fn admit_write_tail(
        &mut self,
        cursors: &index_consumers::Cursors,
        tail: &mut Option<TailBudget>,
        (component_bytes, component_rows): (u64, usize),
        (record_bytes, record_rows): (usize, usize),
        may_rotate: bool,
    ) -> Result<(), RecordError> {
        let fits = |tail: &Option<TailBudget>| tail.as_ref().is_none_or(|tail| tail.fits(record_bytes, record_rows));
        if fits(tail) && self.index.can_admit(component_bytes, component_rows).await {
            return Ok(());
        }
        if may_rotate {
            // Never stall a tail admission refusal on an unindexed prefix.
            if tail.is_some() && !cursors.caught_up(self.state.seq) {
                return Err(RecordError::Busy);
            }
            self.maintain_index_tail().await?;
            if let Some(tail) = tail {
                *tail = TailBudget::default();
            }
        }
        if fits(tail) && self.index.can_admit(component_bytes, component_rows).await {
            Ok(())
        } else {
            Err(RecordError::Busy)
        }
    }

    pub(super) async fn reserve_write_index(
        &self,
        record: &Record,
        growth: u64,
    ) -> Result<Option<(lexical::memory::Admission, index_consumers::ComponentCredit)>, RecordError> {
        let Some(document) = &record.document else { return Ok(None) };
        let component = self.index.reserve_component(record, &self.config).await?;
        let owner = self.journal.owner_guard();
        let lexical = if growth <= crate::storage::build_budget::EXPLICIT_BUFFERS {
            lexical::memory::Admission::Visible(
                self.index.reserve_visible(document, &self.config, &record.record_id, owner).await?,
            )
        } else {
            // Reserve native progress even while earlier work owns visible credits.
            lexical::memory::Admission::Fallback(self.index.reserve_fallback(record, owner).await?)
        };
        Ok(Some((lexical, component)))
    }

    pub(super) fn fence_failed_write(&mut self) {
        self.healthy = false;
        self.index.abort_batch();
        if let Ok(mut output) = self.output.write() {
            output.fenced = true;
        }
    }
}

impl RecordPartition {
    async fn prepare_batch<'writer>(
        &self,
        writer: &'writer tokio::sync::OwnedMutexGuard<()>,
        requests: &[RecordWrite],
        delivery: IndexDelivery,
    ) -> Result<PreparedBatch<'writer>, RecordError> {
        // A guard from another partition cannot authorize this captured basis.
        if !Arc::ptr_eq(tokio::sync::OwnedMutexGuard::mutex(writer), &self.writer) {
            return Err(RecordError::RecoveryRequired);
        }
        // Keep helper calls here canonical-read-only: index rotation, admission
        // and checkpoint requests may change derived state, never install State.
        let inner = self.inner.lock().await;
        let config = inner.config.clone();
        let evaluation_time_ms = inner.evaluation_time_ms;
        #[cfg(test)]
        let root = inner.journal.root().to_path_buf();
        let base_seq = inner.state.seq;
        let mut candidate = PlanningView::new(&inner.state)?;
        if inner.supports_queryable_tail() {
            candidate.checkpoint_storage = checkpoint_codec::storage_bound(&inner.state, inner.snapshot_bytes)?;
        }
        let mut snapshot = inner.snapshot_bytes;
        let mut plans = Vec::new();
        let mut publication = Vec::new();
        let mut result = BatchResult {
            results: Vec::new(),
            stop: None,
        };
        let mut growth_total = 0u64;
        let mut updates_total = 0usize;
        let mut journal_bytes = 0usize;
        let mut expires_at:Option<u64>=None;
        let mut container_bound = inner.state.container_bytes(snapshot)?;
        let mut tail = if matches!(delivery, IndexDelivery::Asynchronous) && inner.supports_queryable_tail() {
            Some(inner.tail_budget().await?)
        } else {
            None
        };
        drop(inner);
        for request in requests {
            let plan = async {
                let mut inner = self.inner.lock().await;
                if !inner.healthy {
                    return Err(RecordError::RecoveryRequired);
                }
                if inner.state.groups.as_ref().is_some_and(|g|g.owners.contains_key(&request.record_id) || g.receipt(&request.operation_id).is_some()) {
                    return Err(RecordError::Conflict("record or operation belongs to a group".into()));
                }
                let (previous, operation) = candidate.read(&inner.state, &request)?;
                let input = candidate.input(previous.as_deref(), operation.as_deref());
                if input.operation.is_none() {
                    if inner.maintenance_requested.is_some_and(|cause| cause != cache_merge::EARLY_CAUSE) {
                        return Err(RecordError::Busy);
                    }
                    // New prefix decisions are above the fixed history floor;
                    // only the unchanged canonical prefix can require GC.
                    if maintenance::has_expired_operations(&inner.state, current_epoch().max(candidate.epoch_watermark)) {
                        return Err(inner.request_checkpoint("expired_operation_receipts"));
                    }
                }
                drop(inner);
                #[cfg(test)]
                pause_write(&root, "encode").await;
                let plan = mutation::prepare_input(
                    &input,
                    &config,
                    snapshot,
                    request.clone(),
                    current_epoch(),
                    evaluation_time_ms,
                )?;
                let mut inner = self.inner.lock().await;
                #[cfg(test)]
                pause_write(&root, "admission").await;
                let mutation::PreparedWrite::Append {
                    applied,
                    bytes,
                    snapshot_bytes,
                    reserve_bytes,
                    ..
                } = &plan
                else {
                    return Ok(plan);
                };
                let mut prepared = state_memory::Prepared::from_previous(input.previous, applied)?;
                let (growth, updates) = build_budget::document_write_estimate(
                    &inner.config, &prepared.record.record_id, prepared.record.document.as_ref(),
                )?;
                if growth > 0 {
                    let fresh = (inner.config.schema.len() as u64)
                        .checked_mul(65536 * 32)
                        .and_then(|n| n.checked_add(growth))
                        .ok_or_else(|| storage("batch admission overflow"))?;
                    crate::storage::build_budget::validate_single(fresh)
                        .map_err(|e| RecordError::Rejected(e.to_string()))?;
                    if updates > 128 {
                        return Err(RecordError::Rejected(
                            "operation exceeds mutable native update bound".into(),
                        ));
                    }
                }
                let total = growth_total
                    .checked_add(growth)
                    .ok_or_else(|| storage("batch growth overflow"))?;
                let native = updates_total
                    .checked_add(updates)
                    .ok_or_else(|| storage("batch native bound overflow"))?;
                let record_bytes = prepared.record.document.as_ref().map_or(0, |_| prepared.record.wire_bytes());
                inner.admit_write_tail(&self.indexes, &mut tail, (total, native),
                    (record_bytes, updates), plans.is_empty()).await?;
                // One physical frame per decision; account for every 24-byte header.
                let physical = journal_bytes
                    .checked_add(bytes.len())
                    .and_then(|n| n.checked_add(24))
                    .ok_or_else(|| storage("batch journal bound overflow"))?;
                if let Err(error) = inner
                    .ensure_journal_room(physical - 24, *reserve_bytes)
                    .await
                {
                    // Aggregate pressure must not durably reject a valid item.
                    return Err(if plans.is_empty() || !definite(&error) {
                        error
                    } else {
                        RecordError::Busy
                    });
                }
                if let Some(remote) = inner.remote.as_ref() {
                    let mut entries: Vec<_> = plans
                        .iter()
                        .filter_map(|plan| match plan {
                            mutation::PreparedWrite::Append { applied, bytes, .. } => Some((
                                applied.receipt.seq,
                                format!(
                                    "{}:{}",
                                    applied.request.operation_id.epoch,
                                    applied.request.operation_id.nonce
                                ),
                                bytes.as_slice(),
                            )),
                            _ => None,
                        })
                        .collect();
                    entries.push((
                        applied.receipt.seq,
                        format!(
                            "{}:{}",
                            applied.request.operation_id.epoch, applied.request.operation_id.nonce
                        ),
                        bytes,
                    ));
                    match remote.batch_tail_needs_checkpoint(&entries).await {
                        Ok(false) => {}
                        Ok(true) => return Err(inner.request_checkpoint("remote_tail_room")),
                        Err(error) => {
                            return Err(if plans.is_empty() || !definite(&error) {
                                error
                            } else {
                                RecordError::Busy
                            });
                        }
                    }
                }
                // Only this command's read/constructed rows can affect its
                // TTL decision. Unrelated expired bodies await background GC.
                let prior_deadline=input.previous
                    .filter(|r|temporal::visible(r,evaluation_time_ms)).and_then(|r|r.temporal.expire_at_ms);
                if let Some((lexical, component)) = inner.reserve_write_index(&prepared.record, growth).await? {
                    prepared.lexical = Some(lexical);
                    prepared.component = Some(component);
                }
                let next_deadline=Some(&*prepared.record)
                    .filter(|r|r.document.is_some()).and_then(|r|r.temporal.expire_at_ms);
                let container = candidate.advance(&input, applied, &prepared, *snapshot_bytes)?;
                expires_at=[expires_at,prior_deadline,next_deadline].into_iter().flatten().min();
                snapshot = *snapshot_bytes;
                container_bound = container_bound.max(container);
                growth_total = total;
                updates_total = native;
                // This writer owns the admitted prefix until WAL and publication.
                // Count new live rows conservatively even when they replace a
                // row in the same prefix. Retirements use the existing masks.
                if let Some(tail) = &mut tail {
                    tail.add(record_bytes, updates);
                }
                journal_bytes = physical;
                publication.push(Some(prepared));
                Ok(plan)
            }
            .await;
            match plan {
                Ok(mutation::PreparedWrite::Replay(receipt)) => result.results.push(Ok(receipt)),
                Ok(plan) => {
                    if let mutation::PreparedWrite::Append { applied, .. } = &plan {
                        result.results.push(Ok(applied.receipt.clone()));
                    }
                    plans.push(plan);
                }
                Err(error) if definite(&error) => {
                    result.results.push(Err(error));
                    break;
                }
                Err(error) => {
                    result.stop = Some(error);
                    break;
                }
            }
        }
        let mut inner = self.inner.lock().await;
        if plans.is_empty() {
            return Ok(PreparedBatch {
                _writer: writer,
                plans,
                publication: Vec::new(),
                result,
                base_seq,
                expires_at: None,
            });
        }
        // Admit live container growth before persistence. Values are separately owned.
        inner.state.admit_containers(container_bound)?;
        drop(candidate);
        Ok(PreparedBatch {
            _writer: writer,
            plans,
            publication,
            result,
            base_seq,
            expires_at,
        })
    }
}

impl RecordPartition {
    async fn commit_batch(
        &self,
        guard: &mut tokio::sync::MutexGuard<'_, Inner>,
        prepared: PreparedBatch<'_>,
        scope: &mut AttemptScope,
        persistence: persistence::Prepared,
    ) -> Result<BatchResult, RecordError> {
        // Bind both borrowed guards to this partition before touching authority.
        // A held writer for another partition, or another Inner, is insufficient.
        if !Arc::ptr_eq(tokio::sync::OwnedMutexGuard::mutex(prepared._writer), &self.writer)
            || !std::ptr::eq(tokio::sync::MutexGuard::mutex(guard), self.inner.as_ref()) {
            return Err(RecordError::RecoveryRequired);
        }
        let inner=&mut **guard;
        if !inner.healthy || inner.state.seq != prepared.base_seq {
            return Err(RecordError::RecoveryRequired);
        }
        // Wall time can move while uploading even though this task owns the writer.
        // Reobserve time before selecting the candidate, then discard any
        // candidate whose captured basis or own TTL has become stale.
        inner.observe_time()?;
        // The borrowed writer excludes canonical basis changes, including
        // same-sequence trim/GC/install. This is ownership, not seq equality or
        // a cached validity claim. Time and independent failure fences can move.
        if prepared.expires_at.is_some_and(|deadline| deadline <= inner.evaluation_time_ms) {
            return Err(RecordError::Busy);
        }
        let PreparedBatch {
            plans,
            publication,
            result,
            base_seq,
            ..
        } = prepared;
        if plans.is_empty() {
            return Ok(result);
        }
        let payloads: Vec<_> = plans
            .iter()
            .map(|plan| match plan {
                mutation::PreparedWrite::Append { bytes, .. } => bytes.as_slice(),
                _ => unreachable!(),
            })
            .collect();
        let sequence = match plans.last().unwrap() {
            mutation::PreparedWrite::Append { applied, .. } => applied.receipt.seq,
            _ => unreachable!(),
        };
        #[cfg(feature="fault-injection")]
        let injected = std::env::var("ANYSEEK_RECORD_FAULT_NONCE").ok().filter(|nonce| plans.iter().any(|plan|
            matches!(plan, mutation::PreparedWrite::Append { applied, .. } if &applied.request.operation_id.nonce == nonce)))
            .and_then(|_|std::env::var("ANYSEEK_RECORD_FAULT").ok());
        #[cfg(feature = "fault-injection")]
        if injected.as_deref() == Some("crash_before_append") {std::process::exit(86);}
        #[cfg(feature = "fault-injection")]
        if injected.as_deref() == Some("busy_before_append") {
            return Err(RecordError::Busy);
        }
        #[cfg(feature = "fault-injection")]
        if injected.as_deref() == Some("before_append") {
            return Err(RecordError::Rejected("injected before append".into()));
        }
        inner.healthy = false;
        {
            let mut output = inner
                .output
                .write()
                .map_err(|_| RecordError::RecoveryRequired)?;
            output.fenced = true;
            output.point_pending = Some(output::PendingPoint::Independent);
        }
        scope.persistence_attempted = result
            .results
            .iter()
            .enumerate()
            .filter_map(|(i, result)| result.as_ref().ok().filter(|r| r.seq > base_seq).map(|_| i))
            .collect();
        persistence.commit(inner, &payloads, sequence).await?;
        #[cfg(feature = "fault-injection")]
        if let Some(path) = std::env::var_os("ANYSEEK_RECORD_BATCH_TRACE") {
            use std::io::Write;
            let mut trace = std::fs::OpenOptions::new()
                .create(true)
                .append(true)
                .open(path)
                .map_err(storage)?;
            writeln!(trace, "{} {}", sequence, payloads.len()).map_err(storage)?;
        }
        #[cfg(feature = "fault-injection")]
        match injected.as_deref() {
            Some("after_append_unknown") => {
                return Err(RecordError::OutcomeUnknown(
                    "injected uncertain batch append".into(),
                ));
            }
            Some("after_durable") => return Err(RecordError::DurablePending(sequence)),
            Some("crash_after_durable") => std::process::exit(86),
            _ => {}
        }
        #[cfg(test)]
        if inner.fail_after_durable {
            return Err(RecordError::DurablePending(sequence));
        }
        for (plan, prepared) in plans.into_iter().zip(publication) {
            if let mutation::PreparedWrite::Append {
                applied,
                snapshot_bytes,
                ..
            } = plan
            {
                inner.publish_prepared(&applied, snapshot_bytes, prepared)
                    .await?;
            }
        }
        inner.healthy = true;
        inner.output
            .write()
            .map_err(|_| RecordError::RecoveryRequired)?
            .fenced = false;
        #[cfg(feature = "fault-injection")]
        if injected.as_deref() == Some("crash_after_visible") {
            std::process::exit(86);
        }
        #[cfg(test)]
        if std::env::var("ANYSEEK_RECORD_CRASH").as_deref() == Ok("published") {
            std::process::exit(74);
        }
        Ok(result)
    }
}

#[cfg(test)]
async fn pause_write(root: &std::path::Path, stage: &str) {
    let pause = root.join(format!(".test-write-{stage}-pause"));
    if pause.exists() {
        std::fs::write(root.join(format!(".test-write-{stage}-started")), b"started").unwrap();
        tokio::time::timeout(std::time::Duration::from_secs(20), async {
            while pause.exists() {
                tokio::time::sleep(std::time::Duration::from_millis(5)).await;
            }
        })
        .await
        .expect("write test gate released");
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::record::tests::{config, write};
    use std::collections::BTreeSet;
    use std::sync::atomic::Ordering;

    #[tokio::test]
    async fn receipt_replays_and_full_cursor_queues_leave_the_partition_queryable() {
        use std::time::Duration;

        let directory = tempfile::tempdir().unwrap();
        let root = directory.path().join("records");
        let mut settings = config();
        settings.max_operations = 512;
        settings.max_journal_bytes = 32 * 1024 * 1024;
        let p = RecordPartition::create(&root, settings).await.unwrap();
        let lanes = ["lexical", "vector"];
        let gates = lanes.map(|lane| root.join(format!(".test-{lane}-consumer-pause")));
        for gate in &gates {
            std::fs::write(gate, b"pause").unwrap();
        }
        let seed = write("seed", "live", "alpha", ExpectedVersion::Absent);
        let first = p.write_independent_batch(vec![seed.clone()]).await.unwrap();
        let [IndependentItem::Applied(receipt)] = first.as_slice() else { panic!("{first:?}") };
        tokio::time::timeout(Duration::from_secs(5), async {
            for lane in lanes {
                while !root.join(format!(".test-{lane}-consumer-started")).exists() {
                    tokio::time::sleep(Duration::from_millis(5)).await;
                }
            }
        }).await.unwrap();

        let capacity = index_consumers::MAX_PENDING_BATCHES;
        for _ in 0..=capacity {
            let replay = p.write_independent_batch(vec![seed.clone()]).await.unwrap();
            assert!(matches!(&replay[..], [IndependentItem::Applied(replayed)] if replayed == receipt));
        }
        let delete = |i| {
            let mut row = write(&format!("delete-{i}"), "deleted", "", ExpectedVersion::Any);
            row.document = None;
            row
        };
        for i in 0..capacity {
            let result = p.write_independent_batch(vec![delete(i)]).await.unwrap();
            assert!(matches!(&result[..], [IndependentItem::Applied(_)]), "{result:?}");
        }
        let next = delete(capacity);
        let result = p.write_independent_batch(vec![next.clone()]).await.unwrap();
        assert!(matches!(&result[..], [IndependentItem::Failed(RecordError::Busy)]), "{result:?}");
        assert!(p.operation(&next.operation_id).await.unwrap().is_none());
        let group = GroupReplace {
            operation_id: OperationId::new("empty-group".into()),
            group_id: "empty".into(),
            expected_group_version: 0,
            records: vec![],
        };
        assert_eq!(p.replace_group(group.clone()).await, Err(RecordError::Busy));
        assert_eq!(p.group_version("empty").await.unwrap(), None);
        let cut = capacity as u64 + 1;
        let progress = p.committed_progress().await;
        assert_eq!((progress.committed_seq, progress.lexical_seq, progress.vector_seq), (Some(cut), 0, 0));
        let found = p.search("alpha".into(), None, SearchMode::Lexical, vec![], 10).await.unwrap();
        assert_eq!((found.visible_seq, found.count_total), (cut, 1));

        for gate in &gates {
            std::fs::remove_file(gate).unwrap();
        }
        p.inner.lock().await.index.drain_indexes().await.unwrap();
        let result = p.write_independent_batch(vec![next]).await.unwrap();
        assert!(matches!(&result[..], [IndependentItem::Applied(receipt)] if receipt.seq == cut + 1));
        assert_eq!(p.replace_group(group).await.unwrap().seq, cut + 2);
        p.inner.lock().await.index.drain_indexes().await.unwrap();
        super::super::tests::wait_maintenance_idle(&p).await;
        p.finish_service_shutdown().await.unwrap();
    }

    #[tokio::test]
    async fn local_ingest_refuses_full_tail_before_wal_and_retries_after_index_publication() {
        let directory = tempfile::tempdir().unwrap();
        let root = directory.path().join("records");
        let mut settings = config();
        settings.max_record_bytes = 1024 * 1024;
        settings.max_journal_bytes = 32 * 1024 * 1024;
        let p = RecordPartition::create(&root, settings).await.unwrap();
        let gates = ["lexical", "vector"].map(|lane| root.join(format!(".test-{lane}-consumer-pause")));
        for gate in &gates {
            std::fs::write(gate, b"pause").unwrap();
        }
        let request = |id| {
            let mut row = write(id, id, "alpha", ExpectedVersion::Absent);
            row.document.as_mut().unwrap().insert("payload".into(), "x".repeat(768 * 1024).into());
            row
        };
        for (id, seq) in [("first", 1), ("second", 2)] {
            let result = p.commit_writes(vec![request(id)]).await.unwrap();
            assert!(matches!(&result.results[..], [CommittedItem::Committed(receipt)] if receipt.seq == seq), "{result:?}");
        }
        let third = request("third");
        let refused = tokio::time::timeout(std::time::Duration::from_secs(5), p.commit_writes(vec![third.clone()]))
            .await.unwrap().unwrap();
        assert!(matches!(&refused.results[..], [CommittedItem::NotAttempted])
            && matches!(refused.stop, Some(RecordError::Busy)), "{refused:?}");
        let progress = p.committed_progress().await;
        assert_eq!((progress.committed_seq, progress.lexical_seq, progress.vector_seq), (Some(2), 0, 0));
        assert!(p.operation(&third.operation_id).await.unwrap().is_none());
        assert!(p.get("third").await.unwrap().is_none());

        for gate in &gates { std::fs::remove_file(gate).unwrap(); }
        p.inner.lock().await.index.drain_indexes().await.unwrap();
        for gate in &gates { std::fs::write(gate, b"pause").unwrap(); }
        let accepted = p.commit_writes(vec![third.clone()]).await.unwrap();
        assert!(matches!(&accepted.results[..], [CommittedItem::Committed(receipt)] if receipt.seq == 3), "{accepted:?}");
        let progress = p.committed_progress().await;
        assert_eq!((progress.committed_seq, progress.lexical_seq, progress.vector_seq), (Some(3), 2, 2));
        let found = p.search("alpha".into(), None, SearchMode::Lexical, vec![], 10).await.unwrap();
        assert_eq!(found.visible_seq, 3);
        assert_eq!(found.hits.iter().map(|hit| hit.record.record_id.as_str()).collect::<BTreeSet<_>>(),
            BTreeSet::from(["first", "second", "third"]));
        for gate in &gates { std::fs::remove_file(gate).unwrap(); }
        p.inner.lock().await.index.drain_indexes().await.unwrap();
        assert_eq!(p.operation(&third.operation_id).await.unwrap().unwrap().seq, 3);
        super::super::tests::wait_maintenance_idle(&p).await;
        p.finish_service_shutdown().await.unwrap();
    }

    #[tokio::test]
    async fn planning_requires_the_same_partition_writer() {
        let root=tempfile::tempdir().unwrap();
        let a=RecordPartition::create(&root.path().join("a"),config()).await.unwrap();
        let b=RecordPartition::create(&root.path().join("b"),config()).await.unwrap();
        let wrong=b.writer.clone().lock_owned().await;
        let request=write("new","r","alpha",ExpectedVersion::Absent);
        assert!(matches!(a.prepare_batch(&wrong,std::slice::from_ref(&request),IndexDelivery::Synchronous).await,Err(RecordError::RecoveryRequired)));
        drop(wrong);
        let writer=a.writer.clone().lock_owned().await;
        let mut target=b.inner.lock().await;
        let mut scope=AttemptScope::default();
        let prepared=a.prepare_batch(&writer,std::slice::from_ref(&request),IndexDelivery::Synchronous).await.unwrap();
        assert!(matches!(a.commit_batch(&mut target,prepared,&mut scope,persistence::Prepared::Local).await,Err(RecordError::RecoveryRequired)),"wrong Inner guard");
        let prepared=a.prepare_batch(&writer,std::slice::from_ref(&request),IndexDelivery::Synchronous).await.unwrap();
        assert!(matches!(b.commit_batch(&mut target,prepared,&mut scope,persistence::Prepared::Local).await,Err(RecordError::RecoveryRequired)),"wrong writer guard");
        drop(target);drop(writer);
        assert_eq!(a.write(request).await.unwrap().seq,1);
        assert_eq!(b.write(write("other","r","beta",ExpectedVersion::Absent)).await.unwrap().seq,1);
    }

    #[tokio::test]
    async fn planning_excludes_history_install_but_allows_read_time() {
        struct Clock(std::sync::atomic::AtomicU64);
        impl temporal::Clock for Clock {fn now_ms(&self)->Result<u64,RecordError>{Ok(self.0.load(Ordering::SeqCst))}}
        let root=tempfile::tempdir().unwrap();let path=root.path().join("records");
        let settings=config();let p=RecordPartition::create(&path,settings.clone()).await.unwrap();
        let clock=Arc::new(Clock(std::sync::atomic::AtomicU64::new(1000)));
        p.inner.lock().await.set_clock(clock.clone());
        p.write(write("first","a","alpha",ExpectedVersion::Absent)).await.unwrap();
        std::fs::write(path.join(".test-write-encode-pause"),b"pause").unwrap();
        let request=write("second","b","beta",ExpectedVersion::Absent);
        let pending={let p=p.clone();let request=request.clone();tokio::spawn(async move {p.write(request).await})};
        tokio::time::timeout(std::time::Duration::from_secs(5),async {
            while !path.join(".test-write-encode-started").exists(){tokio::task::yield_now().await;}
        }).await.unwrap();
        clock.0.store(1001+settings.history.retention_ms,Ordering::SeqCst);
        assert_eq!(p.statistics().await.unwrap().visible_seq,1);
        p.maintenance_tick().await;
        {let inner=p.inner.lock().await;assert_eq!(inner.state.history.floor,0);assert!(inner.maintenance_scheduled);}
        assert!(p.writer.try_lock().is_err());
        std::fs::remove_file(path.join(".test-write-encode-pause")).unwrap();
        let receipt=pending.await.unwrap().unwrap();assert_eq!(receipt.seq,2);
        crate::record::tests::wait_maintenance_idle(&p).await;
        {let inner=p.inner.lock().await;assert_eq!(inner.state.seq,2);assert_eq!(inner.state.history.floor,2);}
        drop(p);let p=RecordPartition::open(&path,settings.max_journal_bytes).await.unwrap();
        assert_eq!(p.write(request).await.unwrap(),receipt);
    }

    // Exercise cancellation at the Record ownership boundary, after the actual
    // native add, rather than cancelling Runtime's own result receiver.
    async fn owned_fallback_caller_cancellation(asynchronous:bool) {
        let directory=tempfile::tempdir().unwrap();let root=directory.path().join("records");
        let mut settings=config();settings.max_record_bytes=512*1024;settings.max_journal_bytes=16*1024*1024;
        let p=RecordPartition::create(&root,settings.clone()).await.unwrap();
        let native=p.inner.lock().await.index.test_index().read().await.segments[0].lexical.clone();
        let gate=native.package_path().join(".test-fallback-native-block");
        let vector_pause=root.join(".test-vector-consumer-pause");
        std::fs::write(&gate,b"pause").unwrap();std::fs::write(&vector_pause,b"pause").unwrap();
        let request=write("owned-large","large",&"alpha ".repeat(50_000),ExpectedVersion::Absent);
        assert!(build_budget::document_estimate(request.document.as_ref().unwrap(),&settings.schema).unwrap()
            >crate::storage::build_budget::EXPLICIT_BUFFERS);
        let delivery=if asynchronous {IndexDelivery::Asynchronous}else{IndexDelivery::Synchronous};
        let caller={let owner=p.clone();let request=request.clone();tokio::spawn(async move {
            owner.execute_writes(vec![request],delivery).await
        })};
        let (caller,ack)=if asynchronous {
            let batch=tokio::time::timeout(std::time::Duration::from_secs(5),caller).await.unwrap().unwrap().unwrap();
            assert_eq!(batch.stop,None);assert_eq!(batch.results.len(),1);
            (None,Some(batch.results.into_iter().next().unwrap().unwrap()))
        }else{(Some(caller),None)};
        tokio::time::timeout(std::time::Duration::from_secs(5),async {
            while !gate.with_extension("started").exists(){tokio::task::yield_now().await;}
        }).await.unwrap();
        assert_eq!(p.indexes.lexical.load(Ordering::Acquire),0,"native add is not yet published");
        let cancelled=if let Some(caller)=caller {caller}else{
            let (ready,started)=tokio::sync::oneshot::channel();let owner=p.clone();
            let waiter=tokio::spawn(async move {
                let inner=owner.inner.lock().await;
                let mut drain=Box::pin(inner.index.drain_indexes());
                assert!(futures::poll!(drain.as_mut()).is_pending(),"waiter must actually reach the running worker");
                ready.send(()).unwrap();drain.await.unwrap();
                // Match execute_writes' result type without invoking another write.
                Ok::<BatchResult,RecordError>(BatchResult{results:vec![],stop:None})
            });
            started.await.unwrap();waiter
        };
        let occupied=crate::storage::build_budget::used_memory_for_test();
        cancelled.abort();assert!(matches!(cancelled.await,Err(error) if error.is_cancelled()));
        assert_eq!(crate::storage::build_budget::used_memory_for_test(),occupied,
            "caller cancellation cannot refund the running native/component workspace");
        assert!(gate.exists());assert_eq!(p.indexes.lexical.load(Ordering::Acquire),0);
        let pressure=crate::storage::build_budget::fill_memory_for_test();
        std::fs::remove_file(&gate).unwrap();std::fs::remove_file(&vector_pause).unwrap();
        // A cancelled drain waiter relinquishes its JoinHandle; cursor progress
        // AND released Inner ownership prove the detached service worker exited.
        tokio::time::timeout(std::time::Duration::from_secs(5),async {
            while p.indexes.lexical.load(Ordering::Acquire)<1 || p.indexes.vector.load(Ordering::Acquire)<1
                || Arc::strong_count(&p.inner)!=1 {tokio::task::yield_now().await;}
            let inner=p.inner.lock().await;
            inner.index.drain_indexes().await.unwrap();inner.index.join_materializers().await.unwrap();
            assert!(inner.healthy);assert!(!inner.output.read().unwrap().fenced);assert_eq!(inner.state.seq,1);
            assert!(p.indexes.error().is_none());
        }).await.unwrap();
        assert_eq!(native.snapshot().await.unwrap().identities.len(),1,"exactly one native add despite cancellation");
        drop(pressure);
        let receipt=p.write(request.clone()).await.unwrap();assert_eq!(receipt.seq,1);
        if let Some(ack)=ack {assert_eq!(receipt,ack);}
        assert_eq!(p.write(request.clone()).await.unwrap(),receipt);
        assert_eq!(p.search("alpha".into(),None,crate::search::SearchMode::Lexical,vec![],10).await.unwrap().count_total,1);
        let next=write("after-cancel","next","beta",ExpectedVersion::Absent);
        let next_receipt=p.write(next.clone()).await.unwrap();assert_eq!(next_receipt.seq,2);
        {let inner=p.inner.lock().await;inner.index.drain_indexes().await.unwrap();inner.index.join_materializers().await.unwrap();}
        p.finish_service_shutdown().await.unwrap();drop(native);drop(p);
        let reopened=RecordPartition::open(&root,settings.max_journal_bytes).await.unwrap();
        assert_eq!(reopened.write(request).await.unwrap(),receipt);assert_eq!(reopened.write(next).await.unwrap(),next_receipt);
        assert_eq!(reopened.search("alpha".into(),None,crate::search::SearchMode::Lexical,vec![],10).await.unwrap().count_total,1);
        assert_eq!(reopened.get("next").await.unwrap().unwrap().version,1);
        reopened.finish_service_shutdown().await.unwrap();
    }

    #[tokio::test]
    async fn synchronous_batch_caller_cancel_keeps_running_fallback_owned() {
        owned_fallback_caller_cancellation(false).await;
    }

    #[tokio::test]
    async fn acknowledged_async_index_waiter_cancel_keeps_running_fallback_owned() {
        owned_fallback_caller_cancellation(true).await;
    }

    #[tokio::test]
    async fn synchronous_fallback_temporal_patch_uses_exact_indexed_workspace() {
        let directory=tempfile::tempdir().unwrap();let root=directory.path().join("records");
        let mut settings=config();settings.max_record_bytes=512*1024;settings.max_journal_bytes=16*1024*1024;
        let p=RecordPartition::create(&root,settings.clone()).await.unwrap();
        struct Clock(std::sync::atomic::AtomicU64);
        impl temporal::Clock for Clock {fn now_ms(&self)->Result<u64,RecordError>{Ok(self.0.load(std::sync::atomic::Ordering::SeqCst))}}
        let now=SystemTime::now().duration_since(UNIX_EPOCH).unwrap().as_millis() as u64;
        let clock=Arc::new(Clock(std::sync::atomic::AtomicU64::new(now)));p.inner.lock().await.set_clock(clock.clone());
        let mut initial=write("temporal-large","large",&"alpha ".repeat(50_000),ExpectedVersion::Absent);
        initial.document.as_mut().unwrap().remove("vector");
        initial.temporal=Some(TemporalMetadata{event_time_ms:Some(now as i64-1_000),valid_from_ms:Some(now as i64-2_000),
            valid_to_ms:Some(now as i64+86_400_000),expire_at_ms:Some(now+86_400_000)});
        let first=p.write(initial.clone()).await.unwrap();
        clock.0.store(now+1_000,std::sync::atomic::Ordering::SeqCst);
        let mut patch=write("temporal-patch","large","",ExpectedVersion::Match(1));patch.document=None;
        patch.vector_patch=Some(serde_json::from_value(serde_json::json!({"vector":[2.0,0.0]})).unwrap());
        let second=p.write(patch.clone()).await.unwrap();
        {let inner=p.inner.lock().await;assert!(inner.healthy);assert_eq!(inner.state.seq,2);
            assert_eq!(inner.state.records.load("large").unwrap().unwrap().ingested_at_ms,now);
            assert_eq!(inner.state.records.load("large").unwrap().unwrap().temporal.expire_at_ms,Some(now+86_400_000));}
        p.finish_service_shutdown().await.unwrap();drop(p);
        let reopened=RecordPartition::open(&root,settings.max_journal_bytes).await.unwrap();
        assert_eq!(reopened.write(initial).await.unwrap(),first);assert_eq!(reopened.write(patch).await.unwrap(),second);
        reopened.finish_service_shutdown().await.unwrap();
    }

    #[tokio::test]
    async fn fallback_and_mixed_prefixes_finish_at_full_memory_with_old_snapshots() {
        let directory=tempfile::tempdir().unwrap();let root=directory.path().join("records");
        let mut settings=config();settings.max_record_bytes=512*1024;settings.max_journal_bytes=16*1024*1024;
        let p=RecordPartition::create(&root,settings.clone()).await.unwrap();
        let native=p.inner.lock().await.index.test_index().read().await.segments[0].lexical.clone();
        let mut pinned=Vec::new();let mut accepted=Vec::new();let mut total=0;
        for prefix in 0..3 {
            for lane in ["lexical","vector"] {std::fs::write(root.join(format!(".test-{lane}-consumer-pause")),b"pause").unwrap();}
            let id=format!("large-{prefix}");let large=write(&id,&id,&"alpha ".repeat(50_000),ExpectedVersion::Absent);
            assert!(build_budget::document_estimate(large.document.as_ref().unwrap(),&settings.schema).unwrap()>crate::storage::build_budget::EXPLICIT_BUFFERS);
            let small_id=format!("small-{prefix}");let small=write(&small_id,&small_id,"beta",ExpectedVersion::Absent);
            let requests=match prefix {0=>vec![large],1=>vec![large,small],_=>vec![small,large]};
            let result=tokio::time::timeout(std::time::Duration::from_secs(5),
                p.execute_writes(requests.clone(),IndexDelivery::Asynchronous)).await.unwrap().unwrap();
            assert_eq!(result.stop,None);assert_eq!(result.results.len(),requests.len());total+=requests.len();
            for (request,result) in requests.into_iter().zip(result.results) {accepted.push((request,result.unwrap()));}
            // The ACK precedes consumer work, and no memory headroom remains.
            let pressure=crate::storage::build_budget::fill_memory_for_test();
            for lane in ["lexical","vector"] {std::fs::remove_file(root.join(format!(".test-{lane}-consumer-pause"))).unwrap();}
            tokio::time::timeout(std::time::Duration::from_secs(10),async {
                let inner=p.inner.lock().await;inner.index.drain_indexes().await.unwrap();inner.index.join_materializers().await.unwrap();
                assert!(inner.healthy);assert!(!inner.output.read().unwrap().fenced);
            }).await.unwrap();
            let snapshot=native.snapshot().await.unwrap();assert_eq!(snapshot.identities.len(),total);
            pinned.push(snapshot);drop(pressure);
        }
        for (request,receipt) in &accepted {assert_eq!(p.write(request.clone()).await.unwrap(),*receipt);}
        p.finish_service_shutdown().await.unwrap();drop(pinned);drop(native);drop(p);
        let reopened=RecordPartition::open(&root,settings.max_journal_bytes).await.unwrap();
        for (request,receipt) in accepted {assert_eq!(reopened.write(request).await.unwrap(),receipt);}
        reopened.finish_service_shutdown().await.unwrap();
    }

    #[tokio::test]
    async fn fallback_and_visible_escrows_cover_mixed_and_async_queued_prefixes() {
        for (delivery,cross_batch) in [(IndexDelivery::Synchronous,false),
            (IndexDelivery::Asynchronous,false),
            (IndexDelivery::Asynchronous,true)] {
            let delivery_name=match delivery {IndexDelivery::Synchronous=>"synchronous",IndexDelivery::Asynchronous=>"asynchronous"};
            eprintln!("fallback escrow case delivery={delivery_name} cross_batch={cross_batch} phase=start");
            let directory=tempfile::tempdir().unwrap();let root=directory.path().join("records");
            let mut settings=config();settings.max_record_bytes=512*1024;settings.max_journal_bytes=16*1024*1024;
            // 50k legal tokens select the real >64MiB estimate fallback while
            // remaining within wire, token, per-reservation and batch bounds.
            let large=write("large","large",&"alpha ".repeat(50_000),ExpectedVersion::Absent);
            assert!(build_budget::document_estimate(large.document.as_ref().unwrap(),&settings.schema).unwrap()
                >crate::storage::build_budget::EXPLICIT_BUFFERS);
            let small=write("small","small","beta",ExpectedVersion::Absent);
            let p=RecordPartition::create(&root,settings.clone()).await.unwrap();
            let requests=vec![large.clone(),small.clone()];
            let receipts=if cross_batch {
                // Force the next planner to run before the fallback can publish
                // a new base. Async ACK must remain independent of this worker.
                let pause=root.join(".test-lexical-consumer-pause");std::fs::write(&pause,b"pause").unwrap();
                let first=tokio::time::timeout(std::time::Duration::from_secs(5),
                    p.execute_writes(vec![large.clone()],delivery)).await.unwrap().unwrap();
                assert_eq!(first.stop,None);assert_eq!(first.results.len(),1);
                let second=tokio::time::timeout(std::time::Duration::from_secs(5),
                    p.execute_writes(vec![small.clone()],delivery)).await.unwrap().unwrap();
                assert_eq!(second.stop,None);assert_eq!(second.results.len(),1);
                std::fs::remove_file(pause).unwrap();
                vec![first.results[0].as_ref().unwrap().clone(),second.results[0].as_ref().unwrap().clone()]
            }else{
                let batch=p.execute_writes(requests.clone(),delivery).await.unwrap();
                assert_eq!(batch.stop,None);assert_eq!(batch.results.len(),2);
                batch.results.into_iter().map(Result::unwrap).collect::<Vec<_>>()
            };
            {let inner=p.inner.lock().await;inner.index.drain_indexes().await.unwrap();inner.index.join_materializers().await.unwrap();
                assert!(inner.healthy);assert!(!inner.output.read().unwrap().fenced);assert_eq!(inner.state.seq,2);}
            let native=p.inner.lock().await.index.test_index().read().await.segments[0].lexical.clone();
            assert_eq!(native.snapshot().await.unwrap().identities.len(),2,"no repeated native append");
            let retry=p.execute_writes(requests.clone(),delivery).await.unwrap();
            assert_eq!(retry.stop,None);assert_eq!(retry.results,receipts.iter().cloned().map(Ok).collect::<Vec<_>>());
            eprintln!("fallback escrow case delivery={delivery_name} cross_batch={cross_batch} phase=retry_complete inner_owners={}",Arc::strong_count(&p.inner));
            // An async receipt replay still submits empty consumer batches.
            // Service teardown requires those owned tasks to have drained.
            {let inner=p.inner.lock().await;inner.index.drain_indexes().await.unwrap();inner.index.join_materializers().await.unwrap();}
            assert_eq!(Arc::strong_count(&p.inner),1,"teardown must follow consumer joins");
            eprintln!("fallback escrow case delivery={delivery_name} cross_batch={cross_batch} phase=shutdown");
            p.finish_service_shutdown().await.unwrap();drop(native);drop(p);
            let reopened=RecordPartition::open(&root,settings.max_journal_bytes).await.unwrap();
            for (request,receipt) in requests.into_iter().zip(receipts) {assert_eq!(reopened.write(request).await.unwrap(),receipt);}
            assert_eq!(reopened.get("large").await.unwrap().unwrap().version,1);
            assert_eq!(reopened.get("small").await.unwrap().unwrap().version,1);
            reopened.finish_service_shutdown().await.unwrap();
            eprintln!("fallback escrow case delivery={delivery_name} cross_batch={cross_batch} phase=complete");
        }
    }

    #[tokio::test]
    async fn batch_reuses_ordered_values_across_vector_patch_and_body_updates() {
        let dir = tempfile::tempdir().unwrap();
        let root = dir.path().join("records");
        let settings = config();
        let p = RecordPartition::create(&root, settings.clone()).await.unwrap();
        let mut initial = crate::record::tests::write("initial","s","plain original",ExpectedVersion::Absent);
        initial.document.as_mut().unwrap().remove("vector");
        let mut patch = write("patch", "s", "", ExpectedVersion::Match(1));
        patch.document = None;
        patch.vector_patch = Some(serde_json::from_value(serde_json::json!({"vector":[2.0,0.0]})).unwrap());
        let update = write("update", "s", "updated", ExpectedVersion::Match(1));
        let other = crate::record::tests::write("peer","d","plain original",ExpectedVersion::Absent);
        let conflict = write("conflict", "s", "bad", ExpectedVersion::Match(1));
        let suffix = write("suffix", "unused", "unused", ExpectedVersion::Absent);
        let requests = vec![initial, patch, update, other, conflict, suffix];

        // Compare every retained value with an independent sequential projection,
        // including the vector-only revision followed by an ordinary body update.
        let writer=p.writer.clone().lock_owned().await;
        let mut oracle=p.inner.lock().await.state.try_clone().unwrap();
        let prepared = p.prepare_batch(&writer, &requests, IndexDelivery::Synchronous).await.unwrap();
        assert_eq!(prepared.publication.len(), 4);
        for (plan, retained) in prepared.plans.iter().zip(&prepared.publication) {
            let mutation::PreparedWrite::Append { applied, .. } = plan else { panic!("append expected") };
            apply(&mut oracle, applied).unwrap();
            let retained = retained.as_ref().unwrap();
            assert_eq!(serde_json::to_value(&retained.record).unwrap(),
                serde_json::to_value(oracle.records.get(&applied.request.record_id).unwrap()).unwrap());
            assert_eq!(serde_json::to_value(&retained.operation).unwrap(), serde_json::to_value(oracle.operations.last().unwrap()).unwrap());
        }
        drop(prepared);drop(writer);
        let result = p.execute_writes(requests.clone(), IndexDelivery::Asynchronous).await.unwrap();
        assert_eq!(result.results.len(), 5);
        assert!(matches!(result.results[4], Err(RecordError::Conflict(_))));
        assert_eq!(result.results[..4].iter().map(|r| r.as_ref().unwrap().version).collect::<Vec<_>>(), [1, 1, 2, 1]);
        p.inner.lock().await.index.drain_indexes().await.unwrap();
        p.finish_service_shutdown().await.unwrap();drop(p);
        let p = RecordPartition::open(&root, settings.max_journal_bytes).await.unwrap();
        assert_eq!(p.get("s").await.unwrap().unwrap().document.unwrap()["body"], "updated");
        assert!(p.get("d").await.unwrap().is_some());
        assert!(p.get("unused").await.unwrap().is_none());
        for (request, receipt) in requests[..4].iter().zip(&result.results) {
            assert_eq!(p.write(request.clone()).await.unwrap(), *receipt.as_ref().unwrap());
        }
    }

    #[tokio::test]
    async fn failed_batch_retains_only_attempted_prefix_and_prior_replays() {
        let dir = tempfile::tempdir().unwrap();
        let root = dir.path().join("records");
        let settings = config();
        let p = RecordPartition::create(&root, settings.clone())
            .await
            .unwrap();
        let old = write("scope-old", "old", "alpha", ExpectedVersion::Absent);
        let receipt = p.write(old.clone()).await.unwrap();
        let new = write("scope-new", "r", "beta", ExpectedVersion::Absent);
        let conflict = write("scope-conflict", "r", "bad", ExpectedVersion::Absent);
        let suffix = write("scope-suffix", "s", "gamma", ExpectedVersion::Absent);
        p.inner.lock().await.fail_after_durable = true;
        let failure = p
            .execute_writes_detailed(
                &[
                    old,
                    new.clone(),
                    new.clone(),
                    conflict.clone(),
                    suffix.clone(),
                ],
                IndexDelivery::Asynchronous,
            )
            .await
            .err()
            .unwrap();
        assert!(matches!(failure.error, RecordError::DurablePending(2)));
        let scope = failure.scope.unwrap();
        assert_eq!(scope.persistence_attempted, vec![1, 2]);
        assert_eq!(scope.replayed, vec![(0, receipt)]);
        p.finish_service_shutdown().await.unwrap();drop(p);
        let p = RecordPartition::open(&root, settings.max_journal_bytes)
            .await
            .unwrap();
        assert_eq!(p.write(new).await.unwrap().seq, 2);
        assert!(p.operation(&conflict.operation_id).await.unwrap().is_none());
        assert!(p.operation(&suffix.operation_id).await.unwrap().is_none());
        assert!(p.get("s").await.unwrap().is_none());
    }

    #[tokio::test]
    async fn durable_batch_unknown_reopens_all_decisions_and_replays_original_ids() {
        let dir = tempfile::tempdir().unwrap();
        let root = dir.path().join("records");
        let settings = config();
        let p = RecordPartition::create(&root, settings.clone())
            .await
            .unwrap();
        let requests = vec![
            write("batch-a", "r", "alpha", ExpectedVersion::Absent),
            write("batch-b", "r", "beta", ExpectedVersion::Match(1)),
        ];
        p.inner.lock().await.fail_after_durable = true;
        assert!(matches!(
            p.execute_writes(requests.clone(), IndexDelivery::Asynchronous)
                .await,
            Err(RecordError::DurablePending(2))
        ));
        assert!(!p.inner.lock().await.healthy);
        drop(p);
        let p = RecordPartition::open(&root, settings.max_journal_bytes)
            .await
            .unwrap();
        assert_eq!(p.get("r").await.unwrap().unwrap().version, 2);
        let retry = p
            .execute_writes(requests, IndexDelivery::Asynchronous)
            .await
            .unwrap();
        assert_eq!(
            retry
                .results
                .iter()
                .map(|r| r.as_ref().unwrap().seq)
                .collect::<Vec<_>>(),
            vec![1, 2]
        );
        assert_eq!(p.inner.lock().await.state.seq, 2);
    }

    #[tokio::test]
    async fn committed_prefix_decides_versions_before_reply_without_waiting_for_indexes() {
        let directory = tempfile::tempdir().unwrap();
        let root = directory.path().join("records");
        let settings = config();
        let p = RecordPartition::create(&root, settings.clone())
            .await
            .unwrap();
        for lane in ["lexical", "vector"] {
            std::fs::write(root.join(format!(".test-{lane}-consumer-pause")), b"pause").unwrap();
        }
        let first = write("first", "r", "alpha", ExpectedVersion::Absent);
        let second = write("second", "r", "beta", ExpectedVersion::Match(1));
        let conflict = write("conflict", "r", "bad", ExpectedVersion::Match(1));
        let suffix = write("suffix", "s", "suffix", ExpectedVersion::Absent);
        let result = tokio::time::timeout(
            std::time::Duration::from_secs(5),
            p.execute_writes(
                vec![
                    first.clone(),
                    second.clone(),
                    conflict.clone(),
                    suffix.clone(),
                ],
                IndexDelivery::Asynchronous,
            ),
        )
        .await
        .unwrap()
        .unwrap();
        assert_eq!(result.results.len(), 3);
        let receipts: Vec<_> = result.results[..2]
            .iter()
            .map(|r| r.clone().unwrap())
            .collect();
        assert_eq!((receipts[0].version, receipts[1].version), (1, 2));
        assert!(matches!(result.results[2], Err(RecordError::Conflict(_))));
        assert!(result.stop.is_none());
        assert_eq!(p.indexes.lexical.load(Ordering::Acquire), 0);
        assert_eq!(p.indexes.vector.load(Ordering::Acquire), 0);
        assert_eq!(
            p.get("r").await.unwrap().unwrap().document.unwrap()["body"],
            "beta"
        );
        assert!(p.get("s").await.unwrap().is_none());
        assert!(p.operation(&conflict.operation_id).await.unwrap().is_none());
        assert!(p.operation(&suffix.operation_id).await.unwrap().is_none());
        assert!(!root.join("intake").exists());
        for lane in ["lexical", "vector"] {
            std::fs::remove_file(root.join(format!(".test-{lane}-consumer-pause"))).unwrap();
        }
        p.inner.lock().await.index.drain_indexes().await.unwrap();
        p.finish_service_shutdown().await.unwrap();drop(p);
        let p = RecordPartition::open(&root, settings.max_journal_bytes)
            .await
            .unwrap();
        for (request, receipt) in [first, second].into_iter().zip(receipts) {
            assert_eq!(p.write(request).await.unwrap(), receipt);
        }
        assert!(matches!(
            p.write(conflict).await,
            Err(RecordError::Conflict(_))
        ));
        assert_eq!(p.get("r").await.unwrap().unwrap().version, 2);
        assert!(p.get("s").await.unwrap().is_none());
    }

    #[tokio::test]
    async fn committed_executor_retains_durable_unknown_outcome_for_original_retry() {
        let directory = tempfile::tempdir().unwrap();
        let root = directory.path().join("records");
        let settings = config();
        let p = RecordPartition::create(&root, settings.clone())
            .await
            .unwrap();
        let request = write("unknown", "r", "alpha", ExpectedVersion::Absent);
        p.inner.lock().await.fail_after_durable = true;
        let result = p
            .execute_writes(vec![request.clone()], IndexDelivery::Asynchronous)
            .await;
        assert!(matches!(result, Err(RecordError::DurablePending(1))));
        drop(p);
        let p = RecordPartition::open(&root, settings.max_journal_bytes)
            .await
            .unwrap();
        let receipt = p.operation(&request.operation_id).await.unwrap().unwrap();
        assert_eq!(p.write(request).await.unwrap(), receipt);
        assert_eq!(p.get("r").await.unwrap().unwrap().version, 1);
    }

    #[test]
    fn bounded_input_windows_preserve_borrowed_storage_and_exact_byte_counts() {
        let requests: Vec<_> = (0..MAX_BATCH_RECORDS).map(|i|
            write(&format!("window-{i}"), "same", &"x".repeat(i + 1), ExpectedVersion::Any)).collect();
        let mut input = BoundedInputs::new(&requests).unwrap();
        for offset in 0..requests.len() {
            assert_eq!(input.offset(), offset);
            assert_eq!(input.requests().as_ptr(), requests[offset..].as_ptr());
            assert_eq!(input.bytes(), requests[offset..].iter()
                .map(|request| checkpoint_codec::json_length(request).unwrap()).sum::<usize>());
            input.advance(1);
        }
        assert!(input.requests().is_empty());
        assert_eq!(input.bytes(), 0);
    }

    #[tokio::test]
    async fn committed_executor_bounds_and_cancelled_waiter_do_not_change_commit_contract() {
        let directory = tempfile::tempdir().unwrap();
        let p = RecordPartition::create(&directory.path().join("records"), config())
            .await
            .unwrap();
        let request = write("kept", "r", "alpha", ExpectedVersion::Absent);
        for requests in [
            vec![],
            vec![request.clone(); MAX_BATCH_RECORDS + 1],
            vec![write(
                "oversized",
                "big",
                &"x".repeat(MAX_BATCH_BYTES),
                ExpectedVersion::Absent,
            )],
        ] {
            assert!(matches!(
                p.execute_writes(requests, IndexDelivery::Asynchronous)
                    .await,
                Err(RecordError::Rejected(_))
            ));
        }
        assert_eq!(p.inner.lock().await.state.seq, 0);
        let guard = p.inner.lock().await;
        let available = p.admission.available_permits();
        let worker = p.clone();
        let command = request.clone();
        let task = tokio::spawn(async move {
            worker
                .execute_writes(
                    vec![
                        command,
                        write("kept-second", "r", "beta", ExpectedVersion::Match(1)),
                    ],
                    IndexDelivery::Asynchronous,
                )
                .await
        });
        tokio::time::timeout(std::time::Duration::from_secs(5), async {
            while p.admission.available_permits() == available {
                tokio::task::yield_now().await;
            }
        })
        .await
        .unwrap();
        task.abort();
        let _ = task.await;
        drop(guard);
        tokio::time::timeout(std::time::Duration::from_secs(5), async {
            while p.admission.available_permits() != available {
                tokio::task::yield_now().await;
            }
        })
        .await
        .unwrap();
        let receipt = p.operation(&request.operation_id).await.unwrap().unwrap();
        assert_eq!(p.write(request).await.unwrap(), receipt);
        assert_eq!(p.get("r").await.unwrap().unwrap().version, 2);
    }
}
