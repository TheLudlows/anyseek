//! Validate a Record command without touching authority or derived indexes.
//!
//! This is the single live-write planner. It runs under the partition executor's
//! writer ownership against one record/receipt and global admission counters.
//! Publication retains that writer and revalidates deadlines. Recovery
//! consumes Applied decisions, not this admission path (wall time and current
//! retry windows must not reinterpret previously durable commands).
use super::*;

pub(super) enum PreparedWrite {
    Replay(WriteReceipt),
    Append {
        applied: Applied,
        bytes: Vec<u8>,
        snapshot_bytes: usize,
        reserve_bytes: usize,
        _planning: Vec<crate::storage::build_budget::MemoryLease>,
    },
}

/// The complete read set for a single command. Counts describe the whole
/// candidate, even when only this batch's changed rows are retained locally.
pub(super) struct Input<'a> {
    pub checkpoint_storage: Option<usize>,
    pub previous: Option<&'a Record>,
    pub operation: Option<&'a Applied>,
    pub seq: u64,
    pub epoch_watermark: u64,
    pub time_watermark_ms: u64,
    pub record_count: usize,
    /// Ordinary receipts only, also used for exact operations-array wire sizing.
    pub operation_count: usize,
    pub ttl_count: usize,
}
impl<'a> Input<'a> {
    fn from_state(state: &'a State, request: &RecordWrite, previous: Option<&'a Record>) -> Self {
        Self {
            checkpoint_storage: None,
            previous,
            operation: state.operation_lookup.get(&request.operation_id).map(|&i| &state.operations[i]),
            seq: state.seq, epoch_watermark: state.epoch_watermark, time_watermark_ms: state.time_watermark_ms,
            record_count: state.records.len(), operation_count: state.operations.len(),
            ttl_count: state.records.live_ttl_count(),
        }
    }
}

#[cfg(test)]
pub(super) fn prepare(
    state: &State,
    config: &RecordConfig,
    current_snapshot_bytes: usize,
    request: RecordWrite,
    wall_epoch: u64,
) -> Result<PreparedWrite, RecordError> {
    prepare_at(state,config,current_snapshot_bytes,request,wall_epoch,state.time_watermark_ms)
}
#[cfg(test)]
pub(super) fn prepare_at(state:&State, config:&RecordConfig, current_snapshot_bytes:usize, request:RecordWrite, wall_epoch:u64, evaluation_time_ms:u64)->Result<PreparedWrite,RecordError> {
    let previous = state.records.load(&request.record_id)?;
    prepare_input(&Input::from_state(state, &request, previous.as_deref()), config, current_snapshot_bytes, request, wall_epoch, evaluation_time_ms)
}
pub(super) fn prepare_input(input: &Input<'_>, config:&RecordConfig, current_snapshot_bytes:usize, request:RecordWrite, wall_epoch:u64, evaluation_time_ms:u64)->Result<PreparedWrite,RecordError> {
    let epoch = wall_epoch.max(input.epoch_watermark);
    if request.operation_id.epoch > epoch || request.operation_id.epoch.saturating_add(1) < epoch {
        return Err(RecordError::OperationExpired);
    }
    if request.record_id.is_empty()
        || request.operation_id.nonce.is_empty()
    {
        return Err(RecordError::Rejected("empty identity".into()));
    }
    if let Some(document) = &request.document {
        validate_document_depth(document)?;
        crate::index::validate_field_values(config.schema.iter(), document).map_err(RecordError::Rejected)?;
    }
    // Own temporary planner copies before cloning request/prior document data.
    // The caller's incoming request and the retained old value are separate owners.
    let _request_plan=reserve_request(&request)?;
    // serde_json::Value equality ignores object insertion order; the
    // whole semantic request is compared, not a collision-prone digest.
    if let Some(old) = input.operation
    {
        let comparison=(checkpoint_codec::json_length(&old.request)? as u64).checked_mul(32).ok_or_else(||storage("retry comparison estimate overflow"))?;
        let _comparison=crate::storage::build_budget::reserve_memory(comparison).map_err(storage)?;
        return if serde_json::to_value(&old.request).map_err(storage)? == serde_json::to_value(&request).map_err(storage)?
        {
            Ok(PreparedWrite::Replay(old.receipt.clone()))
        } else {
            Err(RecordError::Conflict(
                "operation identity reused with another request".into(),
            ))
        };
    }
    let PlannedRecord { applied, record: next_record, reserve_bytes, _planning: _prior_plan } =
        prepare_record(input, config, request, epoch, evaluation_time_ms)?;
    let snapshot_bytes = snapshot_after_input(input, current_snapshot_bytes, &applied, &next_record)?;
    let projected_storage = input.checkpoint_storage.map(|base| {
        let row = checkpoint_codec::record_storage_bound(checkpoint_codec::json_length(&next_record)?, &next_record)?;
        let op = checkpoint_codec::operation_storage_bound(checkpoint_codec::json_length(&applied)?, &applied.request)?;
        base.checked_add(row).and_then(|n| n.checked_add(op)).ok_or_else(|| storage("planned checkpoint storage overflow"))
    }).transpose()?;
    if checkpoint_codec::validate_referenced_size(snapshot_bytes, projected_storage, reserve_bytes, config.max_journal_bytes)
        .is_err()
    {
        return Err(RecordError::Rejected(
            "complete checkpoint budget exceeded".into(),
        ));
    }
    let bytes = encode_entry(&Entry::Applied(applied.clone()))?;
    Ok(PreparedWrite::Append {
        applied,
        bytes,
        snapshot_bytes,
        reserve_bytes,
        _planning: vec![_request_plan,_prior_plan],
    })
}

pub(super) fn reserve_request(request: &RecordWrite) -> Result<crate::storage::build_budget::MemoryLease, RecordError> {
    let bytes = checkpoint_codec::json_length(request)? as u64;
    crate::storage::build_budget::reserve_memory(bytes.checked_mul(32)
        .ok_or_else(|| storage("planner request estimate overflow"))?).map_err(storage)
}

/// Validated record projection shared by ordinary and whole-group writes.
/// Receipt persistence and checkpoint sizing belong to their respective callers.
pub(super) struct PlannedRecord {
    pub applied: Applied,
    pub record: Record,
    pub reserve_bytes: usize,
    pub _planning: crate::storage::build_budget::MemoryLease,
}
pub(super) fn prepare_record(input: &Input<'_>, config: &RecordConfig, request: RecordWrite,
    epoch: u64, evaluation_time_ms: u64) -> Result<PlannedRecord, RecordError> {
    // Replay compares the retained request; it must not reserve the current
    // record body, which may have grown since that operation was committed.
    let prior_bytes=input.previous.map(checkpoint_codec::json_length).transpose()?.unwrap_or(0) as u64;
    let _prior_plan=crate::storage::build_budget::reserve_memory(prior_bytes.checked_mul(32).ok_or_else(||storage("planner prior estimate overflow"))?).map_err(storage)?;
    if request.vector_patch.is_some() {
        enrichment::validate(input.previous, config, &request, evaluation_time_ms)?;
    }
    let temporal = temporal::retained(input.previous, &request, evaluation_time_ms)?;
    let next_document = enrichment::document(input.previous, &request)?;
    if let Some(document) = &next_document {
        validate_document_depth(document)?;
        crate::index::validate_field_values(config.schema.iter(), document).map_err(RecordError::Rejected)?;
        if serde_json::to_vec(document).map_err(storage)?.len() > config.max_record_bytes {
            return Err(RecordError::Rejected("enriched record byte budget exceeded".into()));
        }
    }
    let previous_ttl=input.previous.is_some_and(temporal::live_ttl);
    let next_ttl=next_document.is_some() && temporal.expire_at_ms.is_some();
    let reserve_bytes = input.ttl_count * 8192 + usize::from(next_ttl)*8192 - usize::from(previous_ttl)*8192;
    if checkpoint_codec::json_length(&request)? > config.max_record_bytes {
        return Err(RecordError::Rejected("record operation byte budget exceeded".into()));
    }
    let previous = input.previous;
    let matches = match request.expected {
        ExpectedVersion::Any => true,
        ExpectedVersion::Absent => previous.is_none_or(|r| !temporal::visible(r,evaluation_time_ms)),
        ExpectedVersion::Match(v) => previous.is_some_and(|r| r.version == v),
    };
    if !matches {
        return Err(RecordError::Conflict("version precondition failed".into()));
    }
    if let Some(document) = &next_document {
        crate::vector::validate_vectors_in_schema(
            &config.index.inference,
            config.schema.iter(),
            document,
        )
        .map_err(RecordError::Rejected)?;
    }
    let receipt = WriteReceipt {
        seq: input.seq
            .checked_add(1)
            .ok_or_else(|| storage("sequence exhausted"))?,
        version: previous
            .map_or(Some(1), |r| if request.vector_patch.is_some() { Some(r.version) } else { r.version.checked_add(1) })
            .ok_or_else(|| storage("version exhausted"))?,
        record_id: request.record_id.clone(),
    };
    if next_ttl && receipt.version == u64::MAX { return Err(RecordError::Rejected("TTL requires a reserved tombstone version".into())); }
    let applied = Applied { request,
        receipt,
        observed_epoch: epoch,
        observed_time_ms: evaluation_time_ms,
    };
    let next_record = projected_record(input.previous, &applied, next_document, temporal);
    Ok(PlannedRecord { applied, record: next_record, reserve_bytes, _planning: _prior_plan })
}

// Shared arithmetic only: recovery never re-runs admission, wall-clock policy,
// expected-version planning or operation-ID generation for a durable decision.
pub(super) fn projected_record(previous: Option<&Record>, applied: &Applied, document: Option<Document>, temporal: TemporalMetadata) -> Record {
    Record {
        record_id: applied.request.record_id.clone(),
        version: applied.receipt.version,
        document,
        temporal, ingested_at_ms: if applied.request.document.is_none() { previous.map_or(applied.observed_time_ms, |r| r.ingested_at_ms) } else { applied.observed_time_ms }, expired_at_ms: None,
    }
}

pub(super) fn snapshot_after(state: &State, before: usize, applied: &Applied, next: &Record) -> Result<usize, RecordError> {
    let previous = state.records.load(&applied.request.record_id)?;
    snapshot_after_input(&Input::from_state(state, &applied.request, previous.as_deref()), before, applied, next)
}
fn snapshot_after_input(input: &Input<'_>, before: usize, applied: &Applied, next: &Record) -> Result<usize, RecordError> {
    let old = input.previous;
    let old_bytes = old.map(checkpoint_codec::json_length).transpose()?.unwrap_or(0);
    let key = if old.is_none() { checkpoint_codec::json_length(&next.record_id)?.checked_add(1+usize::from(input.record_count != 0)).ok_or_else(||storage("snapshot key size overflow"))? } else { 0 };
    let delta = |new:u64, old:u64| new.to_string().len().checked_sub(old.to_string().len()).ok_or_else(||storage("snapshot scalar regressed"));
    let additions = [key,checkpoint_codec::json_length(next)?,checkpoint_codec::json_length(applied)?,usize::from(input.operation_count != 0),
        delta(applied.receipt.seq,input.seq)?,delta(applied.observed_epoch.max(input.epoch_watermark),input.epoch_watermark)?,delta(applied.observed_time_ms.max(input.time_watermark_ms),input.time_watermark_ms)?];
    additions.into_iter().try_fold(before.checked_sub(old_bytes).ok_or_else(||storage("snapshot size underflow"))?, |sum,n|sum.checked_add(n).ok_or_else(||storage("snapshot size overflow")))
}

#[cfg(test)]
pub(super) fn replay_checkpoint_size(state: &State, before: usize, applied: &Applied) -> Result<usize, RecordError> {
    if state.seq.checked_add(1)!=Some(applied.receipt.seq) || applied.receipt.record_id!=applied.request.record_id || applied.observed_time_ms<state.time_watermark_ms {
        return Err(storage("invalid ordinary replay size transition"));
    }
    let previous=state.records.get(&applied.request.record_id);
    let previous=previous.as_deref();
    let document=enrichment::document(previous,&applied.request)?;
    let temporal=temporal::retained(previous,&applied.request,applied.observed_time_ms)?;
    snapshot_after(state,before,applied,&projected_record(previous,applied,document,temporal))
}


#[cfg(test)]
mod replay_size_tests {
    #[test]
    fn durable_counter_retains_higher_epoch_watermark() {
        let config=super::super::tests::config();let mut state=State::default();
        let mut before=checkpoint_codec::length(&config,&state).unwrap();
        for (i,epoch) in [100,99].into_iter().enumerate() {
            let mut request=super::super::tests::write(&format!("epoch-{i}"),"r","alpha",ExpectedVersion::Any);
            request.operation_id.epoch=epoch;
            let applied=Applied{receipt:WriteReceipt{seq:i as u64+1,version:i as u64+1,record_id:"r".into()},
                request,observed_epoch:epoch,observed_time_ms:99+i as u64};
            let bytes=replay_checkpoint_size(&state,before,&applied).unwrap();
            apply(&mut state,&applied).unwrap();
            assert_eq!(bytes,encode_entry(&Entry::Checkpoint{config:config.clone(),state:state.clone()}).unwrap().len());
            assert_eq!(state.epoch_watermark,100);before=bytes;
        }
        assert_eq!(state.operations.len(),2);
    }

    use super::*;
    #[test]
    fn durable_size_matches_full_wire_with_tombstones_and_digit_boundaries() {
        let mut config=super::super::tests::config();config.max_record_bytes=1024*1024;config.max_journal_bytes=16*1024*1024;
        let mut state=State::default();let mut before=checkpoint_codec::length(&config,&state).unwrap();
        for i in 0..104 {
            let id=if i<100{format!("id-\"{i}繁")}else{"id-\"0繁".into()};
            let mut request=super::super::tests::write(&format!("op-{i}"),&id,"alpha",ExpectedVersion::Any);
            request.operation_id.epoch=9+i/10;
            if i==0 {request.document.as_mut().unwrap().insert("opaque".into(),serde_json::json!("large\n繁體".repeat(8192)));}
            if i==102 {request.document=None;}
            let previous=state.records.get(&id);
            let applied=Applied{receipt:WriteReceipt{seq:state.seq+1,version:previous.map_or(1,|r|r.version+1),record_id:id},request,observed_epoch:9+i/10,observed_time_ms:99+i};
            let bytes=replay_checkpoint_size(&state,before,&applied).unwrap();
            apply(&mut state,&applied).unwrap();
            let wire=encode_entry(&Entry::Checkpoint{config:config.clone(),state:state.clone()}).unwrap();
            assert_eq!(bytes,wire.len(),"operation {i}");before=bytes;
        }
        assert_eq!(state.operations.len(),104);
    }
    #[test]
    fn malformed_replay_sequence_and_size_fail_closed() {
        let mut state=State::default();let request=super::super::tests::write("op","id","alpha",ExpectedVersion::Any);
        let mut applied=Applied{receipt:WriteReceipt{seq:1,version:1,record_id:"id".into()},request,observed_epoch:1,observed_time_ms:1};
        apply(&mut state,&applied).unwrap();assert!(replay_checkpoint_size(&state,0,&applied).is_err());
        applied.receipt.seq=2;applied.receipt.version=2;applied.request.operation_id=OperationId::new("next".into());assert!(replay_checkpoint_size(&state,0,&applied).is_err());
    }
}

/// Reserve durable TTL reclamation decisions.
pub(super) fn reserve_bytes(state: &State) -> usize {
    temporal::reserve_bytes(state)
}
