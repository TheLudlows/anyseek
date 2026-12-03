//! Bounded owned index jobs. Snapshot and candidate construction are separated
//! from the short, fenced publication phase. Dropping a caller does not cancel
//! accepted work or release the partition's reader/build protection early.
use super::*;
use crate::storage::disk_records::event_time;
use futures::FutureExt;
use std::{sync::LazyLock, time::{Duration, Instant}};

pub(super) static WORKERS: LazyLock<Arc<Semaphore>> = LazyLock::new(|| Arc::new(Semaphore::new(2)));
const MAX_DEADLINE: Duration = Duration::from_secs(300);

#[derive(Clone,Copy,Eq,PartialEq)]
enum JobMode { VectorIndex, Automatic, Compact, EventTime(event_time::BuildLimits), Entity }

fn crash_boundary(point:&str) {
    #[cfg(test)]
    if std::env::var("ANYSEEK_INDEXER_TEST_CRASH").as_deref()==Ok(point) { std::process::exit(93); }
    #[cfg(feature="fault-injection")]
    if std::env::var("ANYSEEK_INDEXER_FAULT").as_deref()==Ok(point) { std::process::exit(93); }
    let _=point;
}

pub(super) struct Tail {
    pub(super) id: u128,
    pub entries: Vec<Vec<u8>>,
    pub bytes:u64,
    pub max_bytes:u64,
    pub overflowed:bool,
    // Counts committed append identities, including same-sequence maintenance.
    pub revision:u64,
}
struct Plan {
    root: PathBuf, config:RecordConfig, snapshot:State,
    prior:crate::storage::payload_pool::Closure, base:Vec<u8>,
    disk:crate::storage::build_budget::DiskScope,
    memory:crate::storage::build_budget::MemoryLease,
    resources: crate::resources::Lease,
    source:Option<maintenance::SourceCapture>,
    native:Option<anchor::NativeReuse>,
    pressure:Option<anchor::PressureReuse>,
    intent:maintenance::Intent,
    remote:Option<remote_checkpoint::RemoteBuild>,
    archive: Option<(local_archive::Policy, u64)>,
}
struct Candidate {
    state: State,
    index: view::RetrievalView,
    ordinals: Vec<String>,
    locations: BTreeMap<String, usize>,
    snapshot_bytes: usize,
}
impl Candidate {
    fn swap(&mut self, inner: &mut Inner) {
        std::mem::swap(&mut self.state, &mut inner.state);
        std::mem::swap(&mut self.index, &mut inner.index);
        std::mem::swap(&mut self.ordinals, &mut inner.ordinals);
        std::mem::swap(&mut self.locations, &mut inner.locations);
        std::mem::swap(&mut self.snapshot_bytes, &mut inner.snapshot_bytes);
    }
}
/// An accepted cancellation-safe maintenance job. Dropping this handle leaves
/// its bounded owned worker running; `finish` waits for the indexed cut.
pub struct IndexJob {
    pub(super) handle: crate::resources::Task<Result<u64,RecordError>>,
}
impl IndexJob {
    /// Wait for publication. Output still requires the service authorization permit.
    pub async fn finish(self) -> Result<u64,RecordError> {
        self.handle.await.map_err(|e|RecordError::OutcomeUnknown(e.to_string()))?
    }
}
impl RecordPartition {
    /// Index a fixed committed cut while allowing foreground reads and writes.
    /// At most two jobs run process-wide and one per partition; excess requests
    /// return Busy without spawning queued tasks. The maximum deadline is 5 min.
    /// The returned sequence is the indexed cut; visible state may be newer.
    pub async fn index_committed(&self, timeout: Duration) -> Result<u64, RecordError> {
        self.start_index_committed(timeout)?.finish().await
    }

    /// Admit and start a job without holding a service authorization lock during
    /// construction. The caller checks authorization for admission and for output.
    pub fn start_index_committed(&self, timeout: Duration) -> Result<IndexJob, RecordError> {
        let job=self.start_index_job(timeout,false)?;
        let partition=self.clone();
        Ok(IndexJob{handle:crate::resources::spawn_background(async move {
            let result=job.finish().await;
            partition.kick_maintenance().await;
            result
        })})
    }
    pub(super) fn start_index_job(&self,timeout:Duration,automatic:bool)->Result<IndexJob,RecordError> {
        self.start_owned_index_job(timeout,if automatic {JobMode::Automatic}else{JobMode::VectorIndex})
    }
    pub(super) fn start_compact_job(&self)->Result<IndexJob,RecordError> {
        self.start_owned_index_job(MAX_DEADLINE,JobMode::Compact)
    }
    // Explicit local opt-in for one full base. The caller sees any optional
    // build refusal. No foreground or scheduled maintenance calls this path.
    pub(crate) fn start_event_time_checkpoint(&self, timeout: Duration) -> Result<IndexJob, RecordError> {
        self.start_owned_index_job(timeout, JobMode::EventTime(event_time::BuildLimits::DEFAULT))
    }
    /// Explicitly build the optional adjacency sidecar at a local Record cut.
    /// Available to embedded partition owners with no remote storage or archive.
    pub async fn build_entity_adjacency(&self, timeout: Duration) -> Result<u64, RecordError> {
        self.start_entity_checkpoint(timeout)?.finish().await
    }
    pub(crate) fn start_entity_checkpoint(&self, timeout: Duration) -> Result<IndexJob, RecordError> {
        self.start_owned_index_job(timeout, JobMode::Entity)
    }
    fn start_owned_index_job(&self,timeout:Duration,mode:JobMode)->Result<IndexJob,RecordError> {
        if timeout.is_zero() || timeout > MAX_DEADLINE {
            return Err(RecordError::Rejected("index build deadline must be within 1ns..=300s".into()));
        }
        let worker = WORKERS.clone().try_acquire_owned().map_err(|_| RecordError::Busy)?;
        self.start_index_job_with_worker(timeout,mode,worker)
    }
    pub(super) fn start_automatic_with_worker(&self,worker:tokio::sync::OwnedSemaphorePermit)->Result<IndexJob,RecordError> {
        self.start_index_job_with_worker(MAX_DEADLINE,JobMode::Automatic,worker)
    }
    fn start_index_job_with_worker(&self,timeout:Duration,mode:JobMode,worker:tokio::sync::OwnedSemaphorePermit)->Result<IndexJob,RecordError> {
        let automatic=mode==JobMode::Automatic;
        let admission = self.admission.clone().try_acquire_owned().map_err(|_| RecordError::Busy)?;
        let writer = self.writer.clone();
        let recovery_writer = writer.clone();
        let owner = self.inner.clone();
        let recovery = owner.clone();
        let cursors = self.indexes.clone();
        let handle = crate::resources::spawn_background(async move {
          #[cfg(test)]
          let _worker_phase=maintenance::Phase::new("background_worker",0);
          let outcome = std::panic::AssertUnwindSafe(async move {
            let _worker = worker;
            let _admission = admission;
            let started = Instant::now();
            let id = rand::random::<u128>();
            let plan = {
                #[cfg(test)]
                let waiting=maintenance::Phase::new("background_capture_writer_wait",0);
                let _writer = writer.lock().await;
                #[cfg(test)]
                drop(waiting);
                #[cfg(test)]
                let waiting=maintenance::Phase::new("background_capture_inner_wait",0);
                let mut inner = owner.lock().await;
                #[cfg(test)]
                drop(waiting);
                let _capture_phase=maintenance::Phase::new("background_capture_locked",inner.state.seq);
                if !inner.healthy { return Err(RecordError::RecoveryRequired); }
                if inner.background.is_some() || inner.index_manifest_active { return Err(RecordError::Busy); }
                if matches!(mode, JobMode::EventTime(_)) && (inner.remote.is_some() || inner.archive.is_some()) {
                    return Err(RecordError::Rejected("event-time checkpoint requires local-only storage without archive".into()));
                }
                if mode == JobMode::Entity && (inner.remote.is_some() || inner.archive.is_some()) {
                    return Err(RecordError::Rejected("entity adjacency requires local-only storage without archive".into()));
                }
                inner.index.drain_indexes().await?;
                inner.index.join_materializers().await?;
                if automatic {
                    let evaluation=inner.observe_time()?;
                    match inner.trim_history(evaluation).await {
                        Ok(())=>{},
                        Err(RecordError::Busy) if inner.maintenance_trim.is_some()=>{},
                        Err(error)=>return Err(error),
                    }
                    if inner.maintenance_trim.is_none() {
                        match inner.expire_due().await {
                            Ok(())=>{},
                            // A full WAL/remote tail needs this checkpoint before
                            // it can admit an expiry command. Only a healthy,
                            // pre-persistence Busy can defer expiry to the next sweep.
                            Err(RecordError::Busy) if inner.healthy=>{},
                            Err(error)=>return Err(error),
                        }
                    }
                }

                if mode==JobMode::VectorIndex {inner.observe_time()?;}
                inner.reclaim_anchor_objects().await?;
                let containers = inner.state.clone_container_charge(0)?;
                let tail_bytes = inner.config.max_journal_bytes.min(crate::storage::build_budget::EXPLICIT_BUFFERS);
                let resources = crate::resources::io_scope(crate::resources::Lane::Background)
                    .bytes(containers.checked_add(tail_bytes).ok_or_else(|| RecordError::Busy)?)
                    .map_err(|_| RecordError::Busy)?;
                // The clone shares immutable body/receipt owners. Charge the
                // same new containers as its process lease, plus the raw WAL
                // suffix. Streaming State I/O has its own actual leases.
                log::info!("record_maintenance event=checkpoint_work_admission seq={} container_bytes={containers} wal_suffix_limit={tail_bytes}", inner.state.seq);
                let memory = crate::storage::build_budget::reserve_memory(tail_bytes).map_err(storage)?;
                let root = inner.journal.root().to_path_buf();
                let limit = inner.config.max_journal_bytes.checked_mul(64).and_then(|n|n.checked_add(32*1024*1024))
                    .ok_or_else(||storage("index disk budget overflow"))?;
                let disk = crate::storage::build_budget::DiskScope::begin(&root,limit).map_err(storage)?;
                let native=if mode==JobMode::Compact {
                    if let Some(admission)=anchor::NativeReuse::admit(&inner).await? {
                        if inner.anchor.as_ref().is_some_and(|previous|
                            previous.retained_packages().len()+inner.index.pending_seals.len()+1<capacity::package_target(inner.state.records.len()))
                            && inner.index.stable_tail_path(&root).await.is_some()
                            && inner.index.has_tail_rows().await? {
                            let _phase=maintenance::Phase::new("compact_tail_handoff_locked",inner.state.seq);
                            inner.stage_stable_tail().await?;
                        }
                        Some(anchor::NativeReuse::capture(&inner,admission).await?)
                    }else{None}
                }else{None};
                let pressure=if automatic {anchor::PressureReuse::capture(&inner).await?}else{None};
                let archive = inner.archive.clone().map(|policy| (policy, inner.journal.generation()));
                let source=if matches!(mode, JobMode::Automatic | JobMode::Compact) || archive.is_some() {Some(maintenance::SourceCapture::capture(&inner)?)}else{None};
                // Complete fallible local capture before acquiring the remote pin.
                let snapshot={let _phase=maintenance::Phase::new("snapshot_clone_locked",inner.state.seq);
                    inner.state.try_clone().map_err(|e|storage(format!("stage=index_snapshot_clone {e}")))?};
                let base=serde_json::to_vec(&inner.anchor).map_err(storage)?;
                let intent=maintenance::Intent::capture(&inner,automatic)?;
                let remote = match inner.remote.as_mut() {
                    Some(remote) => Some(remote.begin_background_build(timeout).await?),
                    None => None,
                };
                if remote.as_ref().is_some_and(|r|r.build.cut_seq!=inner.state.seq) {
                    if let (Some(active),Some(captured))=(inner.remote.as_mut(),remote.as_ref()) {
                        if let Err(error)=active.authority.lock().await.cancel_index_build(&captured.build) {
                            log::warn!("index build pin cleanup pending: {error}");
                        }
                    }
                    inner.healthy=false;
                    inner.output.write().map_err(|_|RecordError::RecoveryRequired)?.fenced=true;
                    return Err(RecordError::RecoveryRequired);
                }
                let result = Plan {source,native,pressure,intent,root,config:inner.config.clone(),snapshot,prior:inner.payloads.clone(),
                    base,disk,memory,resources,
                    remote,archive};
                inner.background = Some(Tail{id,entries:Vec::new(),bytes:0,max_bytes:tail_bytes,overflowed:false,revision:0});
                result
            };
            let Plan{source,native,pressure,intent,root,config,mut snapshot,prior,base,disk,memory,resources:_resources,
                remote,archive} = plan;
            let cut = snapshot.seq;
            #[cfg(any(test,feature="fault-injection"))]
            pause(&root,timeout).await;
            let result = async {
                if started.elapsed() >= timeout { return Err(RecordError::Busy); }
                let source=if let Some(source)=source {
                    let source=source.collect(&owner,id,started+timeout).await?;
                    // Authentication only reads ordinary files and validates
                    // state; it must not mistake a live materializer's permit
                    // for corrupt authority and permanently fence the owner.
                    #[cfg(test)]
                    anchor::pause_file_io_for_test(&root,"proof").await?;
                    let proof_io=crate::resources::io_scope(crate::resources::Lane::Background).journal_io().await.map_err(|_|RecordError::Busy)?;
                    proof_io.run_async(async {source.verify(&root,&config,&snapshot)}).await.map_err(|error| {
                        if (mode==JobMode::Compact || archive.is_some()) && !matches!(error,RecordError::Busy) {
                            log::warn!("compact source authentication failed: {error}");
                            RecordError::RecoveryRequired
                        }else{error}
                    })?;
                    if let Some(remote)=&remote {
                        source.verify_remote(remote,&root,&config).await.map_err(|error| {
                            if matches!(error,RecordError::Busy){error}else{
                                log::warn!("background remote source authentication failed: {error}");
                                RecordError::RecoveryRequired
                            }
                        })?;
                    }
                    Some(source)
                }else{None};
                let archive_generation = archive.as_ref().map(|(_, generation)| *generation);
                let gc_epoch = if archive.is_some() { intent.archive_gc_epoch()? } else { None };
                intent.apply(&mut snapshot,&config)?;
                let (source, snapshot) = if let Some((archive, generation)) = archive {
                    let source = source.ok_or(RecordError::RecoveryRequired)?;
                    let archive_config = config.clone();
                    let scope = crate::resources::io_scope(crate::resources::Lane::Background);
                    let permit = scope.journal_io().await.map_err(|_| RecordError::Busy)?;
                    let (source, snapshot) = crate::resources::spawn_blocking(move || {
                        scope.run_sync(|| permit.run(|| {
                            if let Err(error) = archive.archive_prefix(generation, &archive_config, &mut snapshot, &source, gc_epoch) {
                                log::warn!("local_archive blocked checkpoint generation={generation} error={error}");
                                return Err(error);
                            }
                            Ok::<_, RecordError>((Some(source), snapshot))
                        }))
                    }).await.map_err(storage)??;
                    crash_boundary("archive_durable");
                    (source, snapshot)
                } else {
                    (source, snapshot)
                };
                let source=if mode==JobMode::Compact {source}else{None};
                let encoded = {
                    let _phase = maintenance::Phase::new("state_measure_and_digest", snapshot.seq);
                    checkpoint_codec::StateEncoding::capture(&snapshot).await?
                };
                let reference = match mode {
                    JobMode::Compact => {
                        let source=source.as_ref().ok_or(RecordError::RecoveryRequired)?;
                        anchor::Reference::prepare_captured(&root,&config,&encoded,prior,source.anchor(),source.frames(),native.as_ref()).await?
                    }
                    JobMode::EventTime(limits) => anchor::Reference::prepare_event_time(&root,&config,&encoded,prior,limits).await?,
                    JobMode::Entity => anchor::Reference::prepare_entity(&root,&config,&encoded,prior).await?,
                    _ => anchor::Reference::prepare_rebuild(&root,&config,&encoded,prior,pressure.as_ref()).await?,
                };
                drop(source);
                drop(native);
                drop(pressure);
                #[cfg(test)]
                if mode==JobMode::Compact && root.join(".test-anchor-reject-prepared").exists() {
                    return Err(storage("injected candidate rejection before certificate"));
                }
                // Preparation and authentication use the same immutable cut.
                // The borrow keeps its encoding valid through both phases.
                let (loaded, mut verified_capture) = reference.load_verified_encoded(&root, &config, &encoded, remote.is_none()).await?
                    .into_loaded(config.clone(), snapshot);
                #[cfg(test)]
                if mode==JobMode::Compact && root.join(".test-anchor-reject-loaded").exists() {
                    return Err(storage("injected loaded candidate rejection before certificate"));
                }
                let payloads = loaded.payloads;
                let mut index = view::RetrievalView::single(loaded.index, &loaded.ordinals);
                let mut ordinals = loaded.ordinals;
                let mut locations = loaded.locations;
                let cache = root.join(format!("segment-{:032x}",rand::random::<u128>()));
                let (tail,_) = build_at(&root,&cache,&config,&State::default()).await?;
                let budget=view::RotationBudget{
                    max_segments:index.component_count().await+1,
                    max_address_slots:capacity::address_slots()?,
                };
                index.rotate_tail(tail,&mut ordinals,&mut locations,budget,loaded.state.seq).await?;
                let mut candidate = Candidate {
                    snapshot_bytes:checkpoint_codec::length(&config, &loaded.state)?,
                    state:loaded.state,index,ordinals,locations,
                };
                crash_boundary("prepared");
                let manifest = match &remote {
                    Some(remote) => {
                        let remaining=timeout.checked_sub(started.elapsed()).ok_or(RecordError::Busy)?;
                        Some(tokio::time::timeout(remaining,remote.upload(&root,&reference,&payloads,config.max_journal_bytes))
                            .await.map_err(|_|RecordError::Busy)??)
                    },
                    None => None,
                };
                // Never swap speculative state into the live partition. Capture
                // a bounded suffix and comparison cut, then replay and prove it
                // without the foreground lock. A versioned recheck closes the gap.
                let mut consumed=0usize;
                let mut rounds=0usize;
                let (writer_guard,mut inner)=loop {
                    rounds+=1;
                    if rounds>8 || started.elapsed()>=timeout {return Err(RecordError::Busy);}
                    let (raw,mut expected,revision,entry_count,entry_bytes,_raw,_decoded)={
                        let inner=owner.lock().await;
                        let _capture_phase=maintenance::Phase::new("catchup_capture_locked",inner.state.seq);
                        if !inner.healthy {return Err(RecordError::RecoveryRequired);}
                        let tail=inner.background.as_ref().filter(|t|t.id==id && !t.overflowed).ok_or(RecordError::Busy)?;
                        if serde_json::to_vec(&inner.anchor).map_err(storage)?!=base || consumed>tail.entries.len(){return Err(RecordError::Busy);}
                        let suffix=&tail.entries[consumed..];
                        let raw_bytes=suffix.iter().try_fold(0u64,|n,b|n.checked_add(b.len() as u64)
                            .and_then(|n|n.checked_add((2*std::mem::size_of::<Vec<u8>>()) as u64)))
                            .ok_or_else(||storage("index raw catch-up estimate overflow"))?;
                        let raw_lease=crate::storage::build_budget::reserve_memory(raw_bytes).map_err(storage)?;
                        let decoded_lease=crate::storage::build_budget::reserve_memory(raw_bytes.checked_mul(32)
                            .ok_or_else(||storage("index decoded tail estimate overflow"))?).map_err(storage)?;
                        (suffix.to_vec(),inner.state.try_clone()?,tail.revision,tail.entries.len(),tail.bytes,raw_lease,decoded_lease)
                    };
                    {
                        let _phase=maintenance::Phase::new("background_replay_and_proof",expected.seq);
                        let mut context=replay::Context {root:&root,config:&config,state:&mut candidate.state,
                            index:&mut candidate.index,ordinals:&mut candidate.ordinals,locations:&mut candidate.locations,
                            snapshot_bytes:&mut candidate.snapshot_bytes,
                            #[cfg(test)] fail_publication_stage:0};
                        let replayed=!raw.is_empty();
                        if replayed {
                            verified_capture = None;
                        }
                        for bytes in raw {context.replay_private(serde_json::from_slice(&bytes).map_err(storage)?).await?;}
                        if replayed {context.index.flush_replayed_native().await?;}
                        intent.apply(&mut expected,&config)?;
                        #[cfg(test)]
                        anchor::pause_file_io_for_test(&root,"candidate-proof").await?;
                        if started.elapsed() >= timeout { return Err(RecordError::Busy); }
                        // The proof can scan sealed records and receipts. Keep its file
                        // reads under one background permit before taking the writer lock.
                        let scope = crate::resources::io_scope(crate::resources::Lane::Background);
                        let proof_io = scope.journal_io().await.map_err(|_| RecordError::Busy)?;
                        if started.elapsed() >= timeout { return Err(RecordError::Busy); }
                        proof_io.run_blocking(|| {
                            // An unchanged private candidate already compared equal
                            // to this capture. Compare the latest live State with
                            // that same capture, including same-sequence metadata.
                            state_proof::verify(&config, &expected, verified_capture.as_ref().unwrap_or(&candidate.state))
                        })?;
                    }
                    history::validate_state(&candidate.state)?;
                    consumed=entry_count;
                    #[cfg(test)]
                    pause_catchup(&root,timeout).await;
                    let writer_guard=writer.clone().lock_owned().await;
                    let inner=owner.clone().lock_owned().await;
                    let _check_phase=maintenance::Phase::new("candidate_recheck_locked",inner.state.seq);
                    if !inner.healthy {return Err(RecordError::RecoveryRequired);}
                    if started.elapsed()>=timeout || serde_json::to_vec(&inner.anchor).map_err(storage)?!=base {return Err(RecordError::Busy);}
                    let tail=inner.background.as_ref().filter(|t|t.id==id && !t.overflowed).ok_or(RecordError::Busy)?;
                    if tail.revision!=revision || tail.entries.len()!=entry_count || tail.bytes!=entry_bytes {continue;}
                    break (writer_guard,inner);
                };
                drop(verified_capture);
                let _install_phase=maintenance::Phase::new("candidate_install_locked",inner.state.seq);
                if archive_generation.is_some_and(|generation| generation != inner.journal.generation()) {
                    return Err(RecordError::Busy);
                }
                let certificate = encode_entry(&Entry::Anchor(reference.clone()))?;
                let suffix = &inner.background.as_ref().unwrap().entries;
                // Bound the entire certificate+suffix before any authority publication.
                let bytes = suffix.iter().try_fold(certificate.len() as u64 + 128,|n,b|
                    n.checked_add(b.len() as u64 + 24).ok_or_else(||storage("index tail size overflow")))?;
                if bytes > config.max_journal_bytes { return Err(RecordError::Busy); }
                inner.index.drain_indexes().await?;
                inner.index.join_materializers().await?;
                inner.healthy = false;
                let fenced = {
                    let mut output = inner.output.write().map_err(|_|RecordError::RecoveryRequired)?;
                    let old = output.fenced; output.fenced = true; old
                };
                if let (Some(remote),Some(manifest)) = (&remote,manifest) {
                    let expected_seq=inner.state.seq;
                    let active = inner.remote.as_mut().ok_or(RecordError::RecoveryRequired)?;
                    let published = {let _phase=maintenance::Phase::new("background_remote_cas_locked",expected_seq);
                        remote.publish(active,manifest,&root,expected_seq).await?};
                    if !published {
                        inner.healthy = true;
                        inner.output.write().map_err(|_|RecordError::RecoveryRequired)?.fenced = fenced;
                        return Err(RecordError::Busy);
                    }
                }
                crash_boundary("authority");
                // Borrow fields separately: the complete suffix is durably staged
                // before the new local generation acquires its certificate.
                #[cfg(test)] pause_journal_install(&root).await;
                let context = crate::resources::Scope::current();
                let permit = match &context {
                    Some(scope) => scope.journal_io().await.map(Some)
                        .map_err(|error| CreateError::NotPublished(std::io::Error::other(error))),
                    None => Ok(None),
                };
                // The existing two-job admission bounds these workers. Move the
                // journal owner and writer guard together; caller cancellation
                // cannot release either while a filesystem transaction runs.
                #[cfg(test)] let journal_root = root.clone();
                let (returned_inner, _writer, journal_result) = crate::resources::spawn_blocking(move || {
                    let mut install = || {
                        let _phase = maintenance::Phase::new("background_journal_install_locked", inner.state.seq);
                        let Inner { journal, background, .. } = &mut *inner;
                        let mut install = || {
                            #[cfg(test)] blocking_journal_pause(&journal_root);
                            journal.checkpoint_with_archive(&certificate, &background.as_ref().unwrap().entries, archive_generation)
                        };
                        match permit {
                            Ok(Some(permit)) => permit.run(install),
                            Ok(None) => install(),
                            Err(error) => Err(error),
                        }
                    };
                    let result = match context {
                        Some(context) => context.run_sync(install),
                        None => install(),
                    };
                    (inner, writer_guard, result)
                }).await.map_err(|error| RecordError::OutcomeUnknown(error.to_string()))?;
                let mut inner = returned_inner;
                #[cfg(test)]
                let journal_result=if mode==JobMode::Compact && root.join(".test-checkpoint-before-certificate").exists() {
                    journal_result.map_err(|error|match error {
                        CreateError::NotPublished(error)=>CreateError::PublicationUnknown(error),error=>error,
                    })
                }else{journal_result};
                if let Err(error) = journal_result {
                    if remote.is_some() { return Err(RecordError::DurablePending(inner.state.seq)); }
                    if matches!(error,CreateError::NotPublished(_)) {
                        inner.healthy = true;
                        inner.output.write().map_err(|_|RecordError::RecoveryRequired)?.fenced = fenced;
                    }
                    return Err(creation_error(error));
                }
                crash_boundary("cache");
                #[cfg(test)]
                if root.join(".test-anchor-post-certificate-gc").exists() {
                    std::fs::write(root.join(".test-anchor-gc-failure"),b"injected retirement failure").map_err(storage)?;
                }
                candidate.swap(&mut inner);
                cursors.immediate(inner.state.seq);
                inner.anchor = Some(reference);
                inner.payloads = payloads;
                inner.healthy = true;
                inner.publish_point_view(Some(fenced))?;
                #[cfg(feature="fault-injection")]
                if intent.trims_history() {
                    match std::env::var("ANYSEEK_HISTORY_TRIM_FAULT").ok().as_deref() {
                        Some("after_append_unknown"|"after_durable")=>{
                            inner.healthy=false;
                            inner.output.write().map_err(|_|RecordError::RecoveryRequired)?.fenced=true;
                            return Err(RecordError::DurablePending(inner.state.seq));
                        },
                        Some("crash_after_durable")=>std::process::exit(90),
                        _=>{},
                    }
                }
                Ok(cut)
            }.await;
            // Drop construction accounting before rescanning/removing orphans.
            drop(disk); drop(memory);
            #[cfg(test)]
            let waiting=maintenance::Phase::new("background_cleanup_writer_wait",cut);
            let _writer = writer.lock().await;
            #[cfg(test)]
            drop(waiting);
            #[cfg(test)]
            let waiting=maintenance::Phase::new("background_cleanup_inner_wait",cut);
            let mut inner = owner.lock().await;
            #[cfg(test)]
            drop(waiting);
            if matches!(&result,Err(RecordError::RecoveryRequired)) {
                inner.healthy=false;
                inner.output.write().map_err(|_|RecordError::RecoveryRequired)?.fenced=true;
            }
            if inner.background.as_ref().is_some_and(|t|t.id==id) { inner.background = None; }
            if let Some(remote) = &remote {
                let current=if let Some(active)=inner.remote.as_ref() {
                    active.authority.lock().await.read_head(&remote.build.partition_id)
                        .ok().flatten()
                } else {None};
                if current.as_ref().is_none_or(|head|head.owner_epoch!=remote.build.owner_epoch || head.committed_seq!=inner.state.seq) {
                    inner.healthy=false;
                    inner.output.write().map_err(|_|RecordError::RecoveryRequired)?.fenced=true;
                }
                if let Some(active) = inner.remote.as_mut() {
                    if let Err(error) = active.authority.lock().await.cancel_index_build(&remote.build) {
                        log::warn!("index build pin cleanup pending: {error}");
                    }
                }
                if mode==JobMode::Compact && result.is_ok() && inner.healthy {
                    let _phase=maintenance::Phase::new("compact_remote_gc_locked",inner.state.seq);
                    if let Some(active)=inner.remote.as_mut() {
                        if let Err(error)=active.collect_objects().await {
                            log::warn!("remote object collection pending: {error}");
                        }
                    }
                }
            }
            if inner.healthy {
                match inner.reclaim_anchor_objects().await {
                    Ok(())=>{},
                    Err(error)=>{
                        log::warn!("index build cleanup pending: {error}");
                    },
                }
            }
            result
          }).catch_unwind().await;
          let result=match outcome {
            Ok(result) if !matches!(&result,Err(RecordError::RecoveryRequired)) => result,
            // This also covers ownership rejection during initial admission,
            // before a Plan/background pin exists and normal cleanup is reached.
            _ => {
                let _writer = recovery_writer.lock().await;
                let mut inner = recovery.lock().await;
                inner.healthy = false;
                if let Ok(mut output) = inner.output.write() { output.fenced = true; }
                Err(RecordError::RecoveryRequired)
            }
          };
          if automatic {
              #[cfg(test)]
              let outcome=maintenance::worker_outcome(&result);
              #[cfg(test)]
              log::info!("record_maintenance event=worker_result outcome={outcome}");
              #[cfg(test)]
              let waiting=maintenance::Phase::new("background_finish_writer_wait",0);
              let _writer = recovery_writer.lock().await;
              #[cfg(test)]
              drop(waiting);
              #[cfg(test)]
              let waiting=maintenance::Phase::new("background_finish_inner_wait",0);
              let mut inner=recovery.lock().await;
              #[cfg(test)]
              drop(waiting);
              maintenance::log_worker_result(&result,inner.state.seq);
              inner.maintenance_scheduled=false;
              if result.is_ok(){inner.maintenance_requested=None;inner.maintenance_trim=None;inner.maintenance_compacted_bytes=Some(inner.journal.physical_bytes());}
          }
          result
        });
        Ok(IndexJob{handle})
    }
}

#[cfg(any(test,feature="fault-injection"))]
async fn pause(root:&Path,timeout:Duration) {
    let mut gate=None;
    #[cfg(test)]
    if root.join(".test-indexer-pause").exists() {
        gate=Some((root.join(".test-indexer-pause"),root.join(".test-indexer-started")));
    }
    #[cfg(feature="fault-injection")]
    if let Ok(path)=std::env::var("ANYSEEK_INDEXER_PAUSE_FILE") {
        let path=PathBuf::from(path);let started=path.with_extension("started");
        gate=Some((path,started));
    }
    let _=root;
    if let Some((path,started))=gate {
        if path.exists() {
            std::fs::write(started,b"snapshot fixed").expect("write indexer test witness");
            let until=Instant::now()+timeout;
            while path.exists() && Instant::now()<until { tokio::time::sleep(Duration::from_millis(5)).await; }
        }
    }
}

#[cfg(test)]
async fn pause_catchup(root:&Path,timeout:Duration) {
    let gate=root.join(".test-indexer-catchup-pause");
    if gate.exists() {
        std::fs::write(root.join(".test-indexer-catchup-started"),b"candidate proved outside lock").unwrap();
        let until=Instant::now()+timeout;
        while gate.exists() && Instant::now()<until {tokio::time::sleep(Duration::from_millis(5)).await;}
    }
}

#[cfg(test)]
pub(super) async fn pause_journal_install(root: &Path) {
    let gate = root.join(".test-journal-io-pause");
    if gate.exists() {
        std::fs::write(root.join(".test-journal-io-started"), b"ready").unwrap();
        while gate.exists() { tokio::time::sleep(Duration::from_millis(1)).await; }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use super::super::tests::{config,path,write,query};

    #[tokio::test]
    async fn event_time_checkpoint_budget_refusal_leaves_selected_state_and_other_partition_writable() {
        let temp = tempfile::tempdir().unwrap();
        let root = temp.path().join("event");
        let plain = temp.path().join("plain");
        let partition = RecordPartition::create(&root, config()).await.unwrap();
        let other = RecordPartition::create(&plain, config()).await.unwrap();
        let mut dated = write("dated", "a", "alpha", ExpectedVersion::Absent);
        dated.temporal = Some(TemporalMetadata { event_time_ms: Some(1), ..Default::default() });
        partition.write(dated).await.unwrap();
        partition.start_event_time_checkpoint(Duration::from_secs(20)).unwrap().finish().await.unwrap();
        let selected = serde_json::to_vec(&partition.inner.lock().await.anchor).unwrap();
        std::fs::write(root.join(".test-indexer-pause"), b"pause").unwrap();
        let limits = event_time::BuildLimits::for_test(1024, 4096);
        let job = partition.start_owned_index_job(Duration::from_secs(20), JobMode::EventTime(limits)).unwrap();
        wait_started(&root).await;
        partition.write(write("tail", "b", "alpha", ExpectedVersion::Absent)).await.unwrap();
        other.write(write("plain", "c", "alpha", ExpectedVersion::Absent)).await.unwrap();
        other.index_committed(Duration::from_secs(20)).await.unwrap();
        std::fs::remove_file(root.join(".test-indexer-pause")).unwrap();
        assert!(matches!(
            job.finish().await,
            Err(RecordError::Rejected(message)) if message.contains("event-time projection exceeded its build budget")
        ));
        assert_eq!(serde_json::to_vec(&partition.inner.lock().await.anchor).unwrap(), selected);
        assert!(!std::fs::read_dir(&root).unwrap().any(|entry|
            entry.unwrap().file_name().to_string_lossy().starts_with(".anchor-prepare-")));
        drop(partition);
        let partition = RecordPartition::open(&root, config().max_journal_bytes).await.unwrap();
        assert!(partition.get("a").await.unwrap().is_some());
        assert!(partition.get("b").await.unwrap().is_some());
        partition.index_committed(Duration::from_secs(20)).await.unwrap();
        assert!(other.get("c").await.unwrap().is_some());
    }

    #[tokio::test(flavor = "current_thread")]
    async fn compact_native_probe_releases_io_before_waiting_for_shard_statistics() {
        use std::{future::Future, io::Write, task::Poll};
        let temp = tempfile::tempdir().unwrap(); let root = temp.path().join("records");
        let scope = Arc::new(crate::resources::Governor::default())
            .admit("native-probe".into(), crate::resources::Lane::Background, 0).unwrap();
        // Keep setup workers outside the probe governor: the deliberate first
        // poll must stop at the held shard lock, not an unrelated setup I/O.
        let p = RecordPartition::create(&root, config()).await.unwrap();
        p.write(write("first", "a", "alpha", ExpectedVersion::Absent)).await.unwrap();
        p.compact_journal().await.unwrap();
        let inner = p.inner.lock().await;
        let shard = inner.index.test_index().read().await.segments[0].vector.clone();
        let guard = shard.write().await;
        {
        let admission = scope.clone().run(anchor::NativeReuse::admit(&inner));
        tokio::pin!(admission);
        // Poll exactly through the I/O probe to the contested shard lock; no
        // timing assumption or background scheduling is needed for this edge.
        assert!(std::future::poll_fn(|cx| Poll::Ready(admission.as_mut().poll(cx).is_pending())).await);
        let permit = tokio::time::timeout(Duration::from_secs(5), scope.journal_io()).await.unwrap().unwrap();
        permit.run(|| scope.clone().run_sync(|| {
            let mut file = crate::storage::build_budget::File::create(temp.path().join("guard-owner-io")).unwrap();
            file.write_all(b"guard owner completes its I/O").unwrap();
        }));
        drop(guard);
        assert!(admission.await.unwrap().is_some());
        }
        // Saturation already present at entry still refuses before any handoff.
        let held = crate::resources::saturate_io_for_test(&scope).await;
        assert!(matches!(scope.clone().run(anchor::NativeReuse::admit(&inner)).await, Err(RecordError::Busy)));
        assert!(inner.healthy);
        drop(held); drop(inner);
        scope.run(p.write(write("second", "b", "alpha", ExpectedVersion::Absent))).await.unwrap();
    }
    #[tokio::test(flavor = "current_thread")]
    async fn private_anchor_file_phases_wait_for_live_background_io() {
      for stage in ["image","proof","load","candidate-proof"] {
        let temp=tempfile::tempdir().unwrap();let root=temp.path().join("records");
        let scope=Arc::new(crate::resources::Governor::default())
            .admit("private-image-io".into(),crate::resources::Lane::Background,0).unwrap();
        let p=scope.clone().run(RecordPartition::create(&root,config())).await.unwrap();
        let first=write("first","a","alpha",ExpectedVersion::Absent);
        let first_receipt=scope.clone().run(p.write(first.clone())).await.unwrap();
        scope.clone().run(p.compact_journal()).await.unwrap();
        let pause=root.join(format!(".test-anchor-{stage}-io-pause"));
        let started=root.join(format!(".test-anchor-{stage}-io-started"));
        std::fs::write(&pause,b"pause").unwrap();
        let owner=p.clone();let job=tokio::spawn(scope.clone().run(async move {owner.compact_journal().await}));
        tokio::time::timeout(Duration::from_secs(5),async {
            while !started.exists(){assert!(!job.is_finished(),"{stage}");tokio::time::sleep(Duration::from_millis(1)).await;}
        }).await.unwrap();
        let second=write("suffix","b","beta",ExpectedVersion::Absent);
        let second_receipt=scope.clone().run(p.write(second.clone())).await.unwrap();
        p.inner.lock().await.index.join_materializers().await.unwrap();
        // Model an independently owned native worker's permit after ACK. The
        // checkpoint must wait without holding another permit or mutating head.
        let held=crate::resources::saturate_io_for_test(&scope).await;
        std::fs::remove_file(pause).unwrap();
        tokio::time::sleep(Duration::from_millis(30)).await;
        assert!(!job.is_finished(),"private {stage} phase must wait for temporary I/O ownership");
        drop(held);
        tokio::time::timeout(Duration::from_secs(5),job).await.unwrap().unwrap().unwrap();
        assert_eq!(scope.clone().run(p.write(first.clone())).await.unwrap(),first_receipt);
        assert_eq!(scope.clone().run(p.write(second.clone())).await.unwrap(),second_receipt);
        p.finish_service_shutdown().await.unwrap();drop(p);
        let p=scope.clone().run(RecordPartition::open(&root,config().max_journal_bytes)).await.unwrap();
        assert_eq!(scope.clone().run(p.write(first)).await.unwrap(),first_receipt);
        assert_eq!(scope.clone().run(p.write(second)).await.unwrap(),second_receipt);
        assert_eq!(p.search("alpha OR beta".into(),None,SearchMode::Lexical,vec![],10).await.unwrap().count_total,2);
        p.finish_service_shutdown().await.unwrap();
      }
    }
    #[tokio::test(flavor = "current_thread")]
    async fn checkpoint_io_loan_waits_after_native_work_and_preserves_suffix() {
        // Both paths run native preparation and durable file operations
        // before reaching the journal gate. The gate orders the assertions.
        let phase_budget = Duration::from_secs(30);
        for background in [false, true] {
            let mode = if background { "background checkpoint" } else { "inline checkpoint" };
            let temp = tempfile::tempdir().unwrap(); let root = temp.path().join("records");
            let scope = Arc::new(crate::resources::Governor::default())
                .admit("checkpoint-io".into(), crate::resources::Lane::Background, 0).unwrap();
            let p = scope.clone().run(RecordPartition::create(&root, config())).await.unwrap();
            let first = write("first", "a", "alpha", ExpectedVersion::Absent);
            let receipt = scope.clone().run(p.write(first.clone())).await.unwrap();
            std::fs::write(root.join(".test-journal-io-pause"), b"pause").unwrap();
            if background { std::fs::write(root.join(".test-indexer-pause"), b"pause").unwrap(); }
            let owner = p.clone();
            let task = tokio::spawn(scope.clone().run(async move {
                if background { owner.compact_journal().await }
                else { owner.inner.lock().await.publish_anchor().await }
            }));
            let mut second = None;
            if background {
                wait_started(&root).await;
                let request = write("suffix", "b", "alpha", ExpectedVersion::Absent);
                let receipt = scope.clone().run(p.write(request.clone())).await.unwrap();
                second = Some((request, receipt));
                std::fs::remove_file(root.join(".test-indexer-pause")).unwrap();
            }
            let started = root.join(".test-journal-io-started");
            let reached = tokio::time::timeout(phase_budget, async {
                while !started.exists() {
                    if task.is_finished() { return false; }
                    tokio::time::sleep(Duration::from_millis(1)).await;
                }
                true
            }).await.unwrap_or_else(|_| panic!("{mode} did not reach the journal I/O gate within {phase_budget:?}"));
            if !reached { panic!("{mode} ended before the journal I/O gate: {:?}", task.await); }
            let held = crate::resources::saturate_io_for_test(&scope).await;
            std::fs::remove_file(root.join(".test-journal-io-pause")).unwrap();
            tokio::time::sleep(Duration::from_millis(20)).await;
            assert!(!task.is_finished(), "generation must wait before touching its first file");
            drop(held);
            tokio::time::timeout(phase_budget, task).await
                .unwrap_or_else(|_| panic!("{mode} did not finish after the I/O permit was released"))
                .unwrap().unwrap();
            assert_eq!(scope.clone().run(p.write(first.clone())).await.unwrap(), receipt);
            drop(p);
            let p = scope.clone().run(RecordPartition::open(&root, config().max_journal_bytes)).await.unwrap();
            assert_eq!(scope.clone().run(p.write(first)).await.unwrap(), receipt);
            if let Some((request, receipt)) = second {
                assert_eq!(scope.clone().run(p.write(request)).await.unwrap(), receipt);
            }
            assert_eq!(query(&p, SearchMode::Lexical).await.hits.len(), if background { 2 } else { 1 });
        }
    }
    async fn wait_started(root:&Path) {
        tokio::time::timeout(Duration::from_secs(5),async {
            while !root.join(".test-indexer-started").exists() { tokio::time::sleep(Duration::from_millis(5)).await; }
        }).await.unwrap();
    }
    #[tokio::test]
    async fn compact_native_capture_isolated_from_same_version_patch_and_concurrent_delete() {
        let root=path();let p=RecordPartition::create(&root,config()).await.unwrap();
        let mut initial=write("a","a","alpha",ExpectedVersion::Absent);
        initial.document.as_mut().unwrap().shift_remove("vector");
        p.write(initial).await.unwrap();p.write(write("b","b","alpha",ExpectedVersion::Absent)).await.unwrap();
        p.compact_journal().await.unwrap();
        let selected=p.inner.lock().await.anchor.as_ref().unwrap().retained_packages()[0].id.clone();
        p.write(write("c","c","alpha",ExpectedVersion::Absent)).await.unwrap();
        std::fs::write(root.join(".test-indexer-pause"),b"pause").unwrap();
        let job=p.start_compact_job().unwrap();wait_started(&root).await;
        let mut patch=write("patch","a","",ExpectedVersion::Match(1));patch.document=None;
        patch.vector_patch=Some(serde_json::from_value(serde_json::json!({"vector":[1.0,0.0]})).unwrap());
        let receipt=p.write(patch.clone()).await.unwrap();assert_eq!(receipt.version,1);
        let mut delete=write("delete","b","",ExpectedVersion::Match(1));delete.document=None;p.write(delete).await.unwrap();
        std::fs::remove_file(root.join(".test-indexer-pause")).unwrap();job.finish().await.unwrap();
        assert!(p.inner.lock().await.anchor.as_ref().unwrap().retained_packages().iter().any(|package|package.id==selected));
        for mode in [SearchMode::Lexical,SearchMode::Vector{similarity_threshold:None,ann_mode:crate::vector_similarity::AnnMode::All},
            SearchMode::Hybrid{similarity_threshold:None,ann_mode:crate::vector_similarity::AnnMode::All,rrf:Default::default()}] {
            let result=query(&p,mode).await;assert_eq!(result.count_total,2);assert!(result.hits.iter().all(|hit|hit.record.record_id!="b"));
        }
        drop(p);let p=RecordPartition::open(&root,config().max_journal_bytes).await.unwrap();
        assert_eq!(p.write(patch).await.unwrap(),receipt);assert!(p.get("b").await.unwrap().is_none());
        assert_eq!(query(&p,SearchMode::Vector{similarity_threshold:None,ann_mode:crate::vector_similarity::AnnMode::All}).await.count_total,2);
        drop(p);std::fs::remove_dir_all(root).unwrap();
    }
    #[tokio::test]
    async fn compact_native_capture_budget_refuses_before_tail_handoff() {
        let root=path();let p=RecordPartition::create(&root,config()).await.unwrap();
        p.write(write("a","a","alpha",ExpectedVersion::Absent)).await.unwrap();p.compact_journal().await.unwrap();
        p.write(write("b","b","alpha",ExpectedVersion::Absent)).await.unwrap();
        let tail=p.inner.lock().await.index.stable_tail_path(&root).await.unwrap();
        std::fs::write(root.join(".test-compact-native-capture-budget"),b"reject admission").unwrap();
        assert!(matches!(p.compact_journal().await,Err(RecordError::Busy)));
        {let inner=p.inner.lock().await;assert!(inner.healthy);assert!(inner.background.is_none());assert!(inner.index.pending_seals.is_empty());assert_eq!(inner.index.stable_tail_path(&root).await.unwrap(),tail);}
        p.write(write("c","c","alpha",ExpectedVersion::Absent)).await.unwrap();
        std::fs::remove_file(root.join(".test-compact-native-capture-budget")).unwrap();p.compact_journal().await.unwrap();
        drop(p);let p=RecordPartition::open(&root,config().max_journal_bytes).await.unwrap();assert_eq!(query(&p,SearchMode::Lexical).await.count_total,3);
        drop(p);std::fs::remove_dir_all(root).unwrap();
    }
    #[tokio::test]
    async fn compact_native_reuse_rejects_corrupt_selected_package() {
        let root=path();let p=RecordPartition::create(&root,config()).await.unwrap();
        p.write(write("a","a","alpha",ExpectedVersion::Absent)).await.unwrap();p.compact_journal().await.unwrap();
        let before=p.inner.lock().await.anchor.clone().unwrap();
        let path=before.retained_packages()[0].path(&root).unwrap().join("schema.json");
        let original=std::fs::read(&path).unwrap();std::fs::write(&path,b"corrupt").unwrap();
        assert!(matches!(p.compact_journal().await,Err(RecordError::RecoveryRequired)));
        {let inner=p.inner.lock().await;assert!(!inner.healthy);assert_eq!(inner.anchor.as_ref().unwrap().identity(),before.identity());}
        drop(p);assert!(RecordPartition::open(&root,config().max_journal_bytes).await.is_err());
        std::fs::write(&path,original).unwrap();let p=RecordPartition::open(&root,config().max_journal_bytes).await.unwrap();
        assert!(p.get("a").await.unwrap().is_some());drop(p);std::fs::remove_dir_all(root).unwrap();
    }
    #[tokio::test]
    async fn compact_owned_job_preserves_time_receipts_and_concurrent_same_seq_trim() {
        struct Fixed(u64);
        impl temporal::Clock for Fixed {fn now_ms(&self)->Result<u64,RecordError>{Ok(self.0)}}
        let root=path();let p=RecordPartition::create(&root,config()).await.unwrap();
        p.inner.lock().await.set_clock(Arc::new(Fixed(1_000)));
        p.write(write("first","a","alpha",ExpectedVersion::Absent)).await.unwrap();
        p.inner.lock().await.set_clock(Arc::new(Fixed(1_001+config().history.retention_ms)));
        std::fs::write(root.join(".test-indexer-pause"),b"pause").unwrap();
        let job=p.start_compact_job().unwrap();wait_started(&root).await;
        {let inner=p.inner.lock().await;assert_eq!(inner.state.time_watermark_ms,1_000);assert_eq!(inner.state.history.floor,0);}
        let request=write("second","b","beta",ExpectedVersion::Absent);
        let receipt=tokio::time::timeout(Duration::from_secs(2),p.write(request.clone())).await.unwrap().unwrap();
        // Foreground writes no longer trim history. Explicitly perform the
        // authenticated same-sequence maintenance transition during the build.
        {let _writer=p.writer.lock().await;let mut inner=p.inner.lock().await;let at=inner.observe_time().unwrap();inner.trim_history(at).await.unwrap();}
        {let inner=p.inner.lock().await;assert_eq!(inner.state.history.floor,1);assert_eq!(inner.background.as_ref().unwrap().revision,2);}
        let completion=job.handle.abort_handle();drop(job);drop(p);
        assert!(RecordPartition::open(&root,config().max_journal_bytes).await.is_err());
        std::fs::remove_file(root.join(".test-indexer-pause")).unwrap();
        tokio::time::timeout(Duration::from_secs(30),async {
            while !completion.is_finished(){tokio::time::sleep(Duration::from_millis(5)).await;}
        }).await.unwrap();
        let p=RecordPartition::open(&root,config().max_journal_bytes).await.unwrap();
        {let inner=p.inner.lock().await;assert_eq!(inner.state.operations.len(),2);assert_eq!(inner.state.history.floor,1);assert!(inner.anchor.is_some());}
        assert_eq!(p.write(request).await.unwrap(),receipt);drop(p);std::fs::remove_dir_all(root).unwrap();
    }
    #[tokio::test]
    async fn compact_owned_job_faults_preserve_source_and_recover_unknown_publication() {
        for gate in [".test-anchor-reject-prepared",".test-anchor-reject-loaded",".test-checkpoint-before-certificate",".test-checkpoint-after-certificate"] {
            let root=path();let p=RecordPartition::create(&root,config()).await.unwrap();
            let request=write("first","a","alpha",ExpectedVersion::Absent);let receipt=p.write(request.clone()).await.unwrap();
            std::fs::write(root.join(gate),b"fault").unwrap();
            let result=p.start_compact_job().unwrap().finish().await;
            let unknown=gate.starts_with(".test-checkpoint-");
            assert!(result.is_err());assert_eq!(matches!(result,Err(RecordError::OutcomeUnknown(_))),unknown,"{gate}: {result:?}");
            {let inner=p.inner.lock().await;assert_eq!(inner.healthy,!unknown);assert!(inner.anchor.is_none());assert!(inner.background.is_none());}
            std::fs::remove_file(root.join(gate)).unwrap();drop(p);
            let p=RecordPartition::open(&root,config().max_journal_bytes).await.unwrap();
            assert_eq!(p.write(request).await.unwrap(),receipt);assert!(p.get("a").await.unwrap().is_some());
            p.start_compact_job().unwrap().finish().await.unwrap();drop(p);std::fs::remove_dir_all(root).unwrap();
        }
    }
    #[tokio::test]
    async fn compact_owned_job_deadline_refuses_before_authority_without_fencing() {
        let root=path();let p=RecordPartition::create(&root,config()).await.unwrap();
        let request=write("first","a","alpha",ExpectedVersion::Absent);let receipt=p.write(request.clone()).await.unwrap();
        std::fs::write(root.join(".test-indexer-pause"),b"pause").unwrap();
        let job=p.start_owned_index_job(Duration::from_millis(10),JobMode::Compact).unwrap();
        assert!(matches!(job.finish().await,Err(RecordError::Busy)));
        {let inner=p.inner.lock().await;assert!(inner.healthy);assert!(inner.anchor.is_none());assert!(inner.background.is_none());}
        std::fs::remove_file(root.join(".test-indexer-pause")).unwrap();
        assert_eq!(p.write(request).await.unwrap(),receipt);
        p.compact_journal().await.unwrap();drop(p);std::fs::remove_dir_all(root).unwrap();
    }
    #[tokio::test]
    async fn chunked_source_proof_keeps_append_same_sequence_trim_and_cancelled_owner() {
        struct Fixed(u64);
        impl temporal::Clock for Fixed {fn now_ms(&self)->Result<u64,RecordError>{Ok(self.0)}}
        let root=path();let mut settings=config();settings.max_record_bytes=256*1024;settings.max_journal_bytes=8*1024*1024;
        let p=RecordPartition::create(&root,settings.clone()).await.unwrap();
        p.inner.lock().await.set_clock(Arc::new(Fixed(1_000)));
        p.write(write("first","a",&"alpha ".repeat(15000),ExpectedVersion::Absent)).await.unwrap();
        std::fs::write(root.join(".test-source-chunk-pause"),b"pause").unwrap();
        let job=p.start_index_job(Duration::from_secs(30),true).unwrap();
        tokio::time::timeout(Duration::from_secs(10),async {
            while !root.join(".test-source-chunk-started").exists(){tokio::time::sleep(Duration::from_millis(5)).await;}
        }).await.unwrap();
        let request=write("second","b","beta",ExpectedVersion::Absent);
        let receipt=tokio::time::timeout(Duration::from_secs(2),p.write(request.clone())).await.unwrap().unwrap();
        p.inner.lock().await.set_clock(Arc::new(Fixed(1_001+settings.history.retention_ms)));
        {let _writer=p.writer.lock().await;let mut inner=p.inner.lock().await;let at=inner.observe_time().unwrap();inner.trim_history(at).await.unwrap();}
        {let inner=p.inner.lock().await;assert_eq!(inner.state.seq,2);assert_eq!(inner.state.history.floor,2);assert_eq!(inner.background.as_ref().unwrap().revision,2);}
        let completion=job.handle.abort_handle();drop(job);drop(p);
        assert!(RecordPartition::open(&root,settings.max_journal_bytes).await.is_err());
        std::fs::remove_file(root.join(".test-source-chunk-pause")).unwrap();
        tokio::time::timeout(Duration::from_secs(30),async {
            while !completion.is_finished(){tokio::time::sleep(Duration::from_millis(5)).await;}
        }).await.unwrap();
        let p=RecordPartition::open(&root,settings.max_journal_bytes).await.unwrap();
        {let inner=p.inner.lock().await;assert!(inner.anchor.is_some());assert_eq!(inner.state.seq,2);assert_eq!(inner.state.history.floor,2);}
        assert_eq!(p.write(request).await.unwrap(),receipt);assert!(p.get("a").await.unwrap().is_some());
        drop(p);std::fs::remove_dir_all(root).unwrap();
    }
    #[tokio::test]
    async fn catchup_proof_releases_live_lock_and_rechecks_new_suffix() {
        let root=path();let p=RecordPartition::create(&root,config()).await.unwrap();
        p.write(write("first","a","alpha",ExpectedVersion::Absent)).await.unwrap();
        std::fs::write(root.join(".test-indexer-catchup-pause"),b"pause").unwrap();
        let job=p.start_index_committed(Duration::from_secs(20)).unwrap();
        tokio::time::timeout(Duration::from_secs(5),async {
            while !root.join(".test-indexer-catchup-started").exists(){tokio::time::sleep(Duration::from_millis(5)).await;}
        }).await.unwrap();
        let request=write("concurrent","b","beta",ExpectedVersion::Absent);
        let receipt=tokio::time::timeout(Duration::from_secs(2),p.write(request.clone())).await.unwrap().unwrap();
        assert_eq!(receipt.seq,2);
        assert!(tokio::time::timeout(Duration::from_secs(2),p.get("b")).await.unwrap().unwrap().is_some());
        std::fs::remove_file(root.join(".test-indexer-catchup-pause")).unwrap();
        assert_eq!(job.finish().await.unwrap(),1);
        assert_eq!(p.write(request.clone()).await.unwrap(),receipt);
        drop(p);let p=RecordPartition::open(&root,config().max_journal_bytes).await.unwrap();
        assert_eq!(p.write(request).await.unwrap(),receipt);assert!(p.get("b").await.unwrap().is_some());
        drop(p);std::fs::remove_dir_all(root).unwrap();
    }
    #[tokio::test]
    async fn catchup_install_rechecks_same_sequence_history_trim() {
        struct Fixed(u64);
        impl temporal::Clock for Fixed {fn now_ms(&self)->Result<u64,RecordError>{Ok(self.0)}}
        let root=path();let p=RecordPartition::create(&root,config()).await.unwrap();
        p.inner.lock().await.set_clock(Arc::new(Fixed(1_000)));
        p.write(write("first","a","alpha",ExpectedVersion::Absent)).await.unwrap();
        std::fs::write(root.join(".test-indexer-catchup-pause"),b"pause").unwrap();
        let job=p.start_index_committed(Duration::from_secs(20)).unwrap();
        tokio::time::timeout(Duration::from_secs(5),async {
            while !root.join(".test-indexer-catchup-started").exists(){tokio::time::sleep(Duration::from_millis(5)).await;}
        }).await.unwrap();
        let seq=p.inner.lock().await.state.seq;
        p.inner.lock().await.set_clock(Arc::new(Fixed(1_001+config().history.retention_ms)));
        {let _writer=p.writer.lock().await;let mut inner=p.inner.lock().await;let at=inner.observe_time().unwrap();inner.trim_history(at).await.unwrap();}
        {let inner=p.inner.lock().await;assert_eq!(inner.state.seq,seq);assert_eq!(inner.state.history.floor,seq);assert_eq!(inner.background.as_ref().unwrap().revision,1);}
        std::fs::remove_file(root.join(".test-indexer-catchup-pause")).unwrap();
        assert_eq!(job.finish().await.unwrap(),seq);
        assert_eq!(p.inner.lock().await.state.history.floor,seq);
        drop(p);let p=RecordPartition::open(&root,config().max_journal_bytes).await.unwrap();
        assert_eq!(p.inner.lock().await.state.history.floor,seq);
        drop(p);std::fs::remove_dir_all(root).unwrap();
    }
    #[tokio::test]
    async fn background_index_cut_keeps_concurrent_writes_deletes_receipts_and_output_barrier() {
        let root=path();let p=RecordPartition::create(&root,config()).await.unwrap();
        p.write(write("initial","s","plain original",ExpectedVersion::Absent)).await.unwrap();
        p.write(write("peer","d","plain original",ExpectedVersion::Absent)).await.unwrap();
        p.write(write("first","a","alpha",ExpectedVersion::Absent)).await.unwrap();
        let output=p.output_permit().unwrap();
        std::fs::write(root.join(".test-indexer-pause"),b"pause").unwrap();
        let job=p.start_index_committed(Duration::from_secs(20)).unwrap();wait_started(&root).await;
        assert!(matches!(p.compact_journal().await,Err(RecordError::Busy)));
        assert!(matches!(p.index_committed(Duration::from_secs(1)).await,Err(RecordError::Busy)));
        let update=write("second","a","alpha revised",ExpectedVersion::Match(1));
        let receipt=p.write(update.clone()).await.unwrap();
        let mut delete=write("delete-target","s","",ExpectedVersion::Match(1));delete.document=None;
        p.write(delete).await.unwrap();
        assert!(p.get("d").await.unwrap().is_some());
        assert!(output.deliver(||()).is_ok());
        p.write(write("third","b","alpha beta",ExpectedVersion::Absent)).await.unwrap();
        let before=query(&p,SearchMode::Lexical).await;
        std::fs::remove_file(root.join(".test-indexer-pause")).unwrap();
        assert_eq!(job.finish().await.unwrap(),3);
        let after=query(&p,SearchMode::Lexical).await;
        assert_eq!(before.visible_seq,after.visible_seq);
        assert_eq!(before.count_total,after.count_total);
        assert_eq!(p.write(update.clone()).await.unwrap(),receipt);
        assert!(p.get("d").await.unwrap().is_some());
        drop(p);let p=RecordPartition::open(&root,config().max_journal_bytes).await.unwrap();
        assert_eq!(p.write(update).await.unwrap(),receipt);
        assert_eq!(query(&p,SearchMode::Lexical).await.count_total,after.count_total);
        assert!(p.get("d").await.unwrap().is_some());
        // Following incremental foreground flush must match the installed view.
        p.compact_journal().await.unwrap();drop(p);std::fs::remove_dir_all(root).unwrap();
    }
    #[tokio::test]
    async fn expired_background_build_leaves_current_view_and_can_retry() {
        let root=path();let p=RecordPartition::create(&root,config()).await.unwrap();
        let request=write("first","a","alpha",ExpectedVersion::Absent);let receipt=p.write(request.clone()).await.unwrap();
        std::fs::write(root.join(".test-indexer-pause"),b"pause").unwrap();
        let job=p.start_index_committed(Duration::from_millis(10)).unwrap();wait_started(&root).await;
        tokio::time::sleep(Duration::from_millis(20)).await;
        p.write(write("second","b","alpha",ExpectedVersion::Absent)).await.unwrap();
        std::fs::remove_file(root.join(".test-indexer-pause")).unwrap();
        assert!(matches!(job.finish().await,Err(RecordError::Busy)));
        assert!(p.inner.lock().await.healthy);assert!(p.inner.lock().await.background.is_none());
        assert_eq!(p.write(request).await.unwrap(),receipt);
        assert_eq!(p.index_committed(Duration::from_secs(20)).await.unwrap(),2);
        drop(p);let p=RecordPartition::open(&root,config().max_journal_bytes).await.unwrap();
        assert!(p.get("b").await.unwrap().is_some());drop(p);std::fs::remove_dir_all(root).unwrap();
    }
    #[tokio::test]
    async fn dropped_job_handle_keeps_owner_and_finishes_accepted_work() {
        let root=path();let p=RecordPartition::create(&root,config()).await.unwrap();
        p.write(write("first","a","alpha",ExpectedVersion::Absent)).await.unwrap();
        std::fs::write(root.join(".test-indexer-pause"),b"pause").unwrap();
        let job=p.start_index_committed(Duration::from_secs(20)).unwrap();wait_started(&root).await;
        // Observe actual task completion without retaining its JoinHandle or
        // cancelling accepted work. Clearing background precedes the final
        // recovery-owner drop and therefore cannot prove the file lock is free.
        let completion=job.handle.abort_handle();drop(job);
        p.write(write("second","b","alpha",ExpectedVersion::Absent)).await.unwrap();
        std::fs::remove_file(root.join(".test-indexer-pause")).unwrap();
        tokio::time::timeout(Duration::from_secs(20),async {
            while !completion.is_finished() { tokio::time::sleep(Duration::from_millis(5)).await; }
        }).await.unwrap();
        assert!(p.inner.lock().await.background.is_none());
        assert_eq!(p.inner.lock().await.state.seq,2);assert!(p.inner.lock().await.anchor.is_some());
        drop(p);let p=RecordPartition::open(&root,config().max_journal_bytes).await.unwrap();
        assert!(p.get("b").await.unwrap().is_some());drop(p);std::fs::remove_dir_all(root).unwrap();
    }
    #[tokio::test]
    #[ignore = "invoked by background index process-crash parent"]
    async fn background_index_crash_worker() {
        let root=PathBuf::from(std::env::var("ANYSEEK_INDEXER_CRASH_ROOT").unwrap());
        let p=RecordPartition::create(&root,config()).await.unwrap();
        p.write(write("first","a","alpha",ExpectedVersion::Absent)).await.unwrap();
        std::fs::write(root.join(".test-indexer-pause"),b"pause").unwrap();
        let job=p.start_index_committed(Duration::from_secs(30)).unwrap();wait_started(&root).await;
        p.write(write("second","b","alpha",ExpectedVersion::Absent)).await.unwrap();
        std::fs::remove_file(root.join(".test-indexer-pause")).unwrap();
        job.finish().await.unwrap();
        panic!("crash boundary was not reached");
    }
    #[tokio::test]
    async fn background_index_process_crashes_keep_acknowledged_concurrent_suffix() {
        for point in ["prepared","authority","cache"] {
            let root=path();
            let status=std::process::Command::new(std::env::current_exe().unwrap())
                .args(["--exact","record::indexer::tests::background_index_crash_worker","--ignored","--nocapture"])
                .env("ANYSEEK_INDEXER_CRASH_ROOT",&root).env("ANYSEEK_INDEXER_TEST_CRASH",point)
                .status().unwrap();
            assert_eq!(status.code(),Some(93),"{point}");
            let p=RecordPartition::open(&root,config().max_journal_bytes).await.unwrap();
            assert!(p.get("a").await.unwrap().is_some(),"{point}");
            assert!(p.get("b").await.unwrap().is_some(),"{point}");
            let receipt=p.write(write("second","b","alpha",ExpectedVersion::Absent)).await.unwrap();
            assert_eq!(receipt.seq,2);
            assert_eq!(p.index_committed(Duration::from_secs(30)).await.unwrap(),2);
            drop(p);std::fs::remove_dir_all(root).unwrap();
        }
    }

    #[tokio::test]
    async fn background_tail_budget_abandons_build_without_losing_accepted_write() {
        let root=path();let p=RecordPartition::create(&root,config()).await.unwrap();
        p.write(write("first","a","alpha",ExpectedVersion::Absent)).await.unwrap();
        std::fs::write(root.join(".test-indexer-pause"),b"pause").unwrap();
        let job=p.start_index_committed(Duration::from_secs(20)).unwrap();wait_started(&root).await;
        p.inner.lock().await.background.as_mut().unwrap().max_bytes=1;
        let request=write("second","b","alpha",ExpectedVersion::Absent);
        let receipt=p.write(request.clone()).await.unwrap();
        assert!(p.inner.lock().await.background.as_ref().unwrap().overflowed);
        std::fs::remove_file(root.join(".test-indexer-pause")).unwrap();
        assert!(matches!(job.finish().await,Err(RecordError::Busy)));
        assert_eq!(p.write(request.clone()).await.unwrap(),receipt);
        p.finish_service_shutdown().await.unwrap();
        drop(p);let p=RecordPartition::open(&root,config().max_journal_bytes).await.unwrap();
        assert_eq!(p.write(request).await.unwrap(),receipt);assert!(p.get("b").await.unwrap().is_some());
        drop(p);std::fs::remove_dir_all(root).unwrap();
    }

}

#[cfg(test)]
fn blocking_journal_pause(root: &Path) {
    let marker = root.join(".test-blocking-journal-pause");
    if !marker.exists() { return; }
    std::fs::write(marker.with_extension("started"), b"ready").unwrap();
    let deadline = Instant::now() + Duration::from_secs(5);
    while marker.exists() && Instant::now() < deadline {
        std::thread::sleep(Duration::from_millis(2));
    }
}

#[cfg(test)]
#[tokio::test(flavor = "current_thread")]
async fn cancelled_checkpoint_retains_writer_and_io_until_blocking_transaction_finishes() {
    use super::tests::{config, write};
    let temporary = tempfile::tempdir().unwrap();
    let root = temporary.path().join("records");
    let p = RecordPartition::create(&root, config()).await.unwrap();
    p.write(write("checkpoint", "row", "alpha", ExpectedVersion::Absent)).await.unwrap();
    let scope = Arc::new(crate::resources::Governor::default())
        .admit("checkpoint-blocking".into(), crate::resources::Lane::Background, 0).unwrap();
    let _other_io = scope.io().unwrap();
    let marker = root.join(".test-blocking-journal-pause");
    std::fs::write(&marker, b"pause").unwrap();
    let caller = { let p = p.clone(); let scope = scope.clone();
        tokio::spawn(async move { scope.run(p.compact_journal()).await }) };
    tokio::time::timeout(Duration::from_secs(5), async {
        while !marker.with_extension("started").exists() { tokio::task::yield_now().await; }
    }).await.unwrap();
    caller.abort();
    assert!(caller.await.unwrap_err().is_cancelled());
    assert!(p.writer.try_lock().is_err());
    assert!(p.inner.try_lock().is_err());
    assert!(scope.io().is_err());
    std::fs::remove_file(marker).unwrap();
    let writer = tokio::time::timeout(Duration::from_secs(5), p.writer.lock()).await.unwrap();
    assert!(scope.io().is_ok());
    drop(writer);
    assert_eq!(p.write(write("checkpoint", "row", "alpha", ExpectedVersion::Absent)).await.unwrap().seq, 1);
}
