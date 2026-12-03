//! A private replay context cannot access journal authority, remote CAS, output
//! fences, or the background task slot. Live callers supply their guarded view;
//! background callers supply an independently owned candidate.
use super::*;

pub(super) struct Context<'a> {
    pub root:&'a Path,
    pub config:&'a RecordConfig,
    pub state:&'a mut State,
    pub index:&'a mut view::RetrievalView,
    pub ordinals:&'a mut Vec<String>,
    pub locations:&'a mut BTreeMap<String,usize>,
    pub snapshot_bytes:&'a mut usize,
    #[cfg(test)] pub fail_publication_stage:u8,
}
impl Inner {
    pub(super) fn replay_context(&mut self)->Context<'_> {
        Context {root:self.journal.root(),config:&self.config,state:&mut self.state,
            index:&mut self.index,ordinals:&mut self.ordinals,locations:&mut self.locations,
            snapshot_bytes:&mut self.snapshot_bytes,
            #[cfg(test)] fail_publication_stage:self.fail_publication_stage}
    }
}
/// The existing per-frame cold replay decode reservation covers the shape
/// preflight as well as actual replay. Authentication happened when opening
/// the selected journal; a decode error is not an unsupported fast-path shape.
pub(super) fn decode_cold_entry(bytes:&[u8])->Result<(Entry,crate::storage::build_budget::MemoryLease),RecordError>{
    let size=(bytes.len() as u64).checked_mul(32).ok_or_else(||storage("tail decode estimate overflow"))?;
    let lease=crate::storage::build_budget::reserve_memory(size).map_err(memory_error)?;
    Ok((serde_json::from_slice(bytes).map_err(storage)?,lease))
}

pub(super) async fn can_bulk_creates(config:&RecordConfig,state:&State,prefix:&VectorIndexArc,
    pending:&[Vec<u8>])->Result<bool,RecordError> {
    if pending.is_empty() || state.records.event_time_base().is_some() || state.records.entity_base().is_some() {
        return Ok(false);
    }
    let identities=state.records.len().checked_add(pending.len()).ok_or_else(||storage("recovery identity count overflow"))?;
    let packages=pending.len().div_ceil(capacity::PACKAGE_RECORDS);
    // Leave the existing empty successor and one subsequent foreground seal
    // within the normal package limit; never alter a steady-state limit.
    {
        let certified=prefix.read().await;
        let prefix_count=certified.segments.len();
        let width=prefix_count.checked_add(packages).and_then(|n|n.checked_add(1))
            .filter(|&n|n<=capacity::package_target(identities));
        let Some(width)=width else {return Ok(false);};
        let address_limit=capacity::address_slots()?;
        let fits=|slot:usize,rows:usize|rows.checked_sub(1).is_none_or(|last|
            last.checked_mul(width).and_then(|n|n.checked_add(slot+1)).is_some_and(|n|n<address_limit));
        for (slot,segment) in certified.segments.iter().enumerate() {
            let shard=segment.vector.read().await;
            let active=shard.active.as_ref().ok_or_else(||storage("missing certified recovery statistics"))?;
            if !fits(slot,active.keys.len()) {return Ok(false);}
        }
        for (slot,chunk) in pending.chunks(capacity::PACKAGE_RECORDS).enumerate() {
            if !fits(prefix_count+slot,chunk.len()) {return Ok(false);}
        }
    }
    let limit=crate::storage::build_budget::single_memory_limit().map_err(storage)?;
    for chunk in pending.chunks(capacity::PACKAGE_RECORDS) {
        let mut estimate=retrieval_schema(config).len() as u64 * 65536 * 32;
        for bytes in chunk {
            let (entry,_decode)=decode_cold_entry(bytes)?;
            let Entry::Applied(op)=entry else {return Ok(false);};
            let Some(document)=op.request.document.as_ref() else {return Ok(false);};
            if !matches!(op.request.expected,ExpectedVersion::Absent) || op.receipt.version!=1
                || op.request.vector_patch.is_some() || op.request.temporal.is_some() {
                return Ok(false);
            }
            let input=build_budget::document_estimate(document,&config.schema)?
                .checked_add(build_budget::identity_estimate(&op.request.record_id)?)
                .and_then(|n|n.checked_add(1024))
                .ok_or_else(||storage("cold package input estimate overflow"))?;
            let Some(next)=estimate.checked_add(input).filter(|&n|n<=limit) else {return Ok(false);};
            estimate=next;
        }
    }
    Ok(true)
}

fn admit_replayed(config:&RecordConfig,state:&mut State,snapshot_bytes:usize,op:&Applied,
    prepared:&state_memory::Prepared)->Result<usize,RecordError> {
    if matches!(config.index.inference, crate::vector::Inference::External { precision: crate::vector::Precision::F32,
        similarity: crate::vector_similarity::VectorSimilarity::Euclidean, .. })
        && let Some(document)=&prepared.record.document {
        crate::vector::validate_vectors_in_schema(&config.index.inference,config.schema.iter(),document)
            .map_err(RecordError::Rejected)?;
    }
    let bytes=mutation::snapshot_after(state,snapshot_bytes,op,&prepared.record)?;
    prepared.admit_containers(state,bytes)?;
    Ok(bytes)
}

pub(super) fn apply_manifest_prefix(
    config: &RecordConfig, state: &mut State, frames: &[Vec<u8>],
) -> Result<(), RecordError> {
    let mut bytes = checkpoint_codec::length(config, state)?;
    for frame in frames {
        let (entry, _decode) = decode_cold_entry(frame)?;
        let Entry::Applied(op) = entry else {
            return Err(storage("non-create frame in index manifest prefix"));
        };
        if !matches!(op.request.expected, ExpectedVersion::Absent) || op.receipt.version != 1
            || op.request.document.is_none() || op.request.vector_patch.is_some()
            || op.request.temporal.is_some() {
            return Err(storage("non-create entry in index manifest prefix"));
        }
        let prepared = state_memory::Prepared::new(state, &op)?;
        if prepared.previous.is_some() {
            return Err(storage("repeated identity in index manifest prefix"));
        }
        bytes = admit_replayed(config, state, bytes, &op, &prepared)?;
        apply_prepared(state, &op, Some(prepared))?;
    }
    Ok(())
}

pub(super) async fn replay_bulk_creates(root:&Path,config:&RecordConfig,state:&mut State,snapshot_bytes:&mut usize,
    prefix:VectorIndexArc,pending:Vec<Vec<u8>>)->Result<(view::RetrievalView,Vec<String>,BTreeMap<String,usize>),RecordError> {
    let _phase=maintenance::Phase::new("cold_bulk_create_suffix",state.seq);
    let mut packages=Vec::with_capacity(pending.len().div_ceil(capacity::PACKAGE_RECORDS));
    let slots=pending.len().min(capacity::PACKAGE_RECORDS) as u64
        *(size_of::<state_memory::Shared<Record>>()+size_of::<&Record>()) as u64;
    let _slots=crate::storage::build_budget::reserve_memory(slots).map_err(memory_error)?;
    let mut remaining=pending.into_iter();
    while remaining.len()>0 {
        let mut records=Vec::with_capacity(remaining.len().min(capacity::PACKAGE_RECORDS));
        for bytes in remaining.by_ref().take(capacity::PACKAGE_RECORDS) {
            let (entry,_decode)=decode_cold_entry(&bytes)?;
            let Entry::Applied(op)=entry else {return Err(storage("cold create replay shape changed"));};
            let prepared=state_memory::Prepared::new(state,&op)?;
            // Includes repeated suffix IDs: every applied create immediately
            // enters State before the next frame is allowed to reuse its ID.
            if prepared.previous.is_some() {
                return Err(storage("committed cold create identity already exists"));
            }
            let next=admit_replayed(config,state,*snapshot_bytes,&op,&prepared)?;
            records.push(prepared.record.clone());
            apply_prepared(state,&op,Some(prepared))?;
            *snapshot_bytes=next;
        }
        packages.push(cache_merge::build_recovery_package(root,config,state.seq,&records).await?);
        #[cfg(test)]
        if root.join(".test-recovery-after-derived-seal").exists() {
            return Err(storage("injected recovery interruption after derived seal"));
        }
    }
    #[cfg(test)]
    checkpoint_codec::assert_full_length(config,state,*snapshot_bytes).await?;
    cache_merge::assemble_recovery_view(Some(prefix),packages).await
}

impl Context<'_> {
    pub(super) async fn stage_stable_tail(&mut self)->Result<(),RecordError> {
        #[cfg(test)] let _phase=maintenance::Phase::new("replay_stage_tail",self.state.seq);
        let disk_limit=self.config.max_journal_bytes.checked_mul(64).and_then(|n|n.checked_add(32*1024*1024))
            .ok_or_else(||storage("recovery cache disk budget overflow"))?;
        // Catch-up may already own a build scope. Ordinary cold recovery starts
        // a fresh scope per maintenance round after reclaiming obsolete caches.
        cache_merge::reclaim_recovery_caches(self.root,self.index).await?;
        let _disk=crate::storage::build_budget::ensure_scope(self.root,disk_limit).map_err(storage)?;
        let limit=capacity::package_target(self.state.records.len())+1;
        if self.index.component_count().await>=limit {
            let compacted=async {
                let Some(sources)=self.index.capture_merge(cache_merge::MAX_ROWS).await? else{return Ok(false);};
                let snapshot=match cache_merge::Snapshot::capture(self.state,self.config,&sources) {
                    Ok(snapshot)=>snapshot,Err(RecordError::Busy)=>return Ok(false),Err(error)=>return Err(error),
                };
                let merged=match cache_merge::build_candidate(self.root,self.config,&snapshot,false).await {
                    Ok((merged,_))=>merged,Err(RecordError::Busy)=>return Ok(false),Err(error)=>return Err(error),
                };
                self.index.install_merge(&sources,merged,self.ordinals,self.locations,capacity::address_slots()?).await
            }.await?;
            if !compacted {
                let (index,ordinals,locations)=cache_merge::rebuild_recovery_view(self.root,self.config,self.state).await?;
                *self.index=index;*self.ordinals=ordinals;*self.locations=locations;
            }
            cache_merge::reclaim_recovery_caches(self.root,self.index).await?;
        }
        let target=self.root.join(format!("cache-{:032x}",rand::random::<u128>()));
        let (successor,_)=build_at(self.root,&target,self.config,&State::default()).await?;
        successor.read().await.segments[0].lexical.admit_writer().await?;
        let budget=view::RotationBudget{max_segments:limit,
            max_address_slots:capacity::address_slots()?};
        self.index.seal_cache_into_successor(successor,self.ordinals,self.locations,budget,self.state.seq).await
    }
}
impl Context<'_> {
    /// Replay certified tail decisions into the selected index view. Never
    /// append WAL or generate another operation/owner identity during recovery.
    #[cfg(test)]
    pub(super) async fn replay(&mut self,entry:Entry)->Result<(),RecordError>{
        self.replay_with_native(entry,true).await
    }
    /// Only unpublished views may defer readers. Callers flush before exposure.
    pub(super) async fn replay_private(&mut self,entry:Entry)->Result<(),RecordError>{
        self.replay_with_native(entry,false).await
    }
    async fn replay_with_native(&mut self,entry:Entry,publish_native:bool)->Result<(),RecordError>{
        match entry {
            Entry::Applied(applied)=>{
                #[cfg(test)] let _phase=(applied.receipt.seq%128==0).then(||maintenance::Phase::new("replay_applied",applied.receipt.seq));
                let prepared=state_memory::Prepared::new(&*self.state,&applied)?;
                let (index_bytes, updates) = build_budget::document_write_estimate(
                    self.config, &prepared.record.record_id, prepared.record.document.as_ref(),
                )?;
                if index_bytes>0 && !self.index.can_admit(index_bytes,updates).await {
                    if !publish_native {self.index.flush_replayed_native().await?;}
                    self.stage_stable_tail().await?;
                }
                let bytes=admit_replayed(self.config,self.state,*self.snapshot_bytes,&applied,&prepared)?;
                self.publish_prepared_with_native(&applied,bytes,Some(prepared),publish_native).await?;
                return Ok(());
            },
            Entry::GroupApplied(decision) => {
                let prepared = group_plan::Prepared::new(self.state, decision, *self.snapshot_bytes)?;
                return self.replay_group(prepared, publish_native).await;
            },
            Entry::GroupWithdrawal(decision) => {
                let prepared = group_plan::Prepared::withdrawal(self.state, decision, *self.snapshot_bytes)?;
                return self.replay_group(prepared, publish_native).await;
            },
            Entry::Expired(event)=>{
                let prepared = temporal::PreparedExpiration::prepare(self.state, &event, *self.snapshot_bytes)?;
                prepared.admit(self.state)?;
                self.retire_expired(&event).await?;
                *self.snapshot_bytes = prepared.snapshot_bytes;
                prepared.install(self.state, event)?;
                return Ok(());
            },
            Entry::HistoryTrim(event)=>history::apply_trim(&mut *self.state,&self.config.history,&event)?,
            Entry::Checkpoint{..}|Entry::Anchor(_)=>return Err(storage("unexpected anchor in operation stream")),
        }
        *self.snapshot_bytes=checkpoint_codec::length(&self.config, &*self.state)?;
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::record::tests::{config,write};
    #[tokio::test]
    async fn cold_bulk_create_rejects_reuse_of_certified_or_suffix_identity() {
        let temp=tempfile::tempdir().unwrap();
        let cfg=config();
        // Both cases have valid physical WAL witnesses and valid create-shaped
        // frames. Neither may replace an authoritative identity with version 1.
        for reused in ["seed","new"] {
            let path=temp.path().join(reused);
            let p=RecordPartition::create(&path,cfg.clone()).await.unwrap();
            p.write(write("seed","seed","alpha",ExpectedVersion::Absent)).await.unwrap();
            p.compact_journal().await.unwrap();
            p.write(write("new","new","beta",ExpectedVersion::Absent)).await.unwrap();
            let generation=p.inner.lock().await.journal.generation();
            p.finish_service_shutdown().await.unwrap();drop(p);
            let (mut journal,_)=PartitionJournal::open(&path,cfg.max_journal_bytes).unwrap();
            journal.append(&encode_entry(&Entry::Applied(Applied{
                request:write("reuse",reused,"invalid create",ExpectedVersion::Absent),
                receipt:WriteReceipt{seq:3,record_id:reused.into(),version:1},
                observed_epoch:current_epoch(),observed_time_ms:u64::MAX,
            })).unwrap()).unwrap();drop(journal);
            let result=RecordPartition::open(&path,cfg.max_journal_bytes).await;
            assert!(matches!(result,Err(RecordError::Storage(message)) if message=="committed cold create identity already exists"));
            let (journal,_)=PartitionJournal::open(&path,cfg.max_journal_bytes).unwrap();
            assert_eq!(journal.generation(),generation);
        }
    }

    #[tokio::test(flavor="multi_thread",worker_threads=2)]
    async fn cold_anchor_replay_batches_native_publication_and_keeps_receipts() {
        let temp=tempfile::tempdir().unwrap();let root=temp.path().join("records");
        let mut cfg=config();cfg.max_journal_bytes=16*1024*1024;
        let p=RecordPartition::create(&root,cfg.clone()).await.unwrap();
        for i in 0..8 {let id=format!("r{i}");p.write(write(&id,&id,"alpha base",ExpectedVersion::Absent)).await.unwrap();}
        p.compact_journal().await.unwrap();
        let mut receipts=Vec::new();
        for i in 0..300 {
            let mut request=write(&format!("pending-{i}"),&format!("r{}",i%8),&format!("alpha term{i}"),ExpectedVersion::Any);
            if i%11==0 {request.document=None;}
            let receipt=p.write(request.clone()).await.unwrap();receipts.push((request,receipt));
        }
        let before=p.search("alpha".into(),None,crate::search::SearchMode::Lexical,vec![],32).await.unwrap();
        let expected=before.hits.iter().map(|h|(h.record.record_id.clone(),h.record.document.clone(),h.score)).collect::<Vec<_>>();
        p.finish_service_shutdown().await.unwrap();drop(before);drop(p);
        let p=RecordPartition::open(&root,cfg.max_journal_bytes).await.unwrap();
        let index=p.inner.lock().await.index.test_index().clone();
        let root_index=index.read().await;let mut replayed_rows=0;
        for segment in &root_index.segments {
            let snapshot=segment.lexical.snapshot().await.unwrap();
            assert!(snapshot.overlay.is_empty());
            if snapshot.cut.sequence>8 {
                replayed_rows+=snapshot.identities.len();
                assert!(snapshot.native_segment_count()<=1,"private replay must not commit once per row");
            }
        }
        assert!(replayed_rows>256);drop(root_index);drop(index);
        let after=p.search("alpha".into(),None,crate::search::SearchMode::Lexical,vec![],32).await.unwrap();
        assert_eq!(expected.len(),after.count_total);
        assert_eq!(expected,after.hits.iter().map(|h|(h.record.record_id.clone(),h.record.document.clone(),h.score)).collect::<Vec<_>>());
        for (request,receipt) in receipts {assert_eq!(p.write(request).await.unwrap(),receipt);}
        p.finish_service_shutdown().await.unwrap();
    }
}
