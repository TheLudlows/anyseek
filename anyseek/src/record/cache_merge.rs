//! Disposable, bounded two-component compaction. The Record WAL/certificate is
//! untouched: a failed candidate can be discarded and recovery rebuilds caches.
use super::*;
use futures::FutureExt;
use std::time::{Duration,Instant};

fn verify_selected_packages(root:&Path,selected:&[segment::Package],limit:u64)->Result<(),RecordError>{
    for package in selected {
        package.verify(root,limit).map_err(|error|match error {
            RecordError::Busy=>RecordError::Busy,
            _=>RecordError::RecoveryRequired,
        })?;
    }
    Ok(())
}
pub(super) const CAUSE:&str="derived_cache_merge";
pub(super) const EARLY_CAUSE:&str="derived_cache_merge_early";
pub(super) const CHECKPOINT_CAUSE:&str="cache_merge_retry_checkpoint";
pub(super) const MAX_ROWS:usize=2*capacity::PACKAGE_RECORDS;
const MAX_INPUT_BYTES:u64=32*1024*1024;
const MAX_BUILD_BYTES:u64=256*1024*1024;

struct FrozenPlan {
    components: Vec<crate::component::RetrievalSegment>,
    authority: Vec<segment::Package>,
    head: Option<index_manifest::Manifest>,
    sequence: u64,
}

impl FrozenPlan {
    async fn build(self, root: &Path, config: &RecordConfig, limit: u64)
        -> Result<(view::MergeSources, VectorIndexArc), RecordError> {
        let sources = {
            let _phase = maintenance::Phase::new("native_merge_capture_unlocked", self.sequence);
            view::RetrievalView::capture_frozen_merge(&self.components, MAX_ROWS).await?.ok_or(RecordError::Busy)?
        };
        let [left, right] = sources.segments.as_slice() else { return Err(RecordError::Busy); };
        let input_bytes = {
            let _phase = maintenance::Phase::new("native_merge_source_proof_unlocked", self.sequence);
            let io = crate::resources::io_scope(crate::resources::Lane::Background).journal_io().await.map_err(|_| RecordError::Busy)?;
            io.run_blocking(|| {
                let mut input_bytes = 0u64;
                for source in [left, right] {
                    let path = source.lexical.package_path();
                    let known = self.authority.iter().find(|package| package.path(root).is_ok_and(|selected| selected.file_name() == path.file_name()));
                    let files = if let Some(package) = known {
                        verify_selected_packages(root, std::slice::from_ref(package), limit)?;
                        package.files.clone()
                    } else {
                        let actual = segment::files(path, MAX_INPUT_BYTES)?;
                        if let Some(selected) = self.head.as_ref().map(|head| head.merge_inventory(root, path, config)).transpose()?.flatten()
                            && selected.as_slice() != actual.as_slice() {
                            return Err(storage("derived native merge source changed"));
                        }
                        actual
                    };
                    input_bytes = files.iter().try_fold(input_bytes, |total, file| {
                        total.checked_add(file.bytes).filter(|bytes| *bytes <= MAX_INPUT_BYTES).ok_or(RecordError::Busy)
                    })?;
                }
                Ok::<_, RecordError>(input_bytes)
            })?
        };
        // Account for the codec's temporary merge working set separately from
        // bounded file writes and from component/manifest residency.
        let build_limit = candidate_build_limit(root);
        let estimate = input_bytes.checked_mul(16).and_then(|n| n.checked_add(8 * 1024 * 1024 + sources.keys.len() as u64 * 512))
            .ok_or(RecordError::Busy)?;
        if estimate > build_limit {
            log::info!("record_index_view event=native_merge_refused seq={} input_rows={} input_bytes={input_bytes} estimated_bytes={estimate} limit_bytes={build_limit}",
                self.sequence, sources.keys.len());
            return Err(RecordError::Busy);
        }
        let _scratch = build_budget::admit_retained_memory(estimate)?;
        let path = root.join(format!("cache-{:032x}", rand::random::<u128>()));
        let (index, vector) = crate::component::create_index_components(&path, config.index.clone(), &retrieval_schema(config)).await?;
        let (lexical, rows) = {
            let _phase = maintenance::Phase::new("native_merge_postings_unlocked", self.sequence);
            lexical::runtime::Runtime::merge_frozen(&path.join("native"), config,
                &[left.lexical.clone(), right.lexical.clone()], build_limit).await?
        };
        if rows.len() != sources.keys.len() { return Err(RecordError::Busy); }
        {
            let _phase = maintenance::Phase::new("native_merge_columns_unlocked", self.sequence);
            let mut target = vector.write().await;
            let left = left.vector.read().await;
            let right = right.vector.read().await;
            let io = crate::resources::io_scope(crate::resources::Lane::Background).journal_io().await.map_err(|_| RecordError::Busy)?;
            io.run_blocking(|| {
                target.copy_frozen_rows([&left, &right], &rows)?;
                lexical.validate_merge_statistics(target.active.as_ref().ok_or_else(|| storage("copied native merge statistics missing"))?)?;
                segment::sync_tree(&path)
            })?;
        }
        log::info!("record_index_view event=native_merge_built seq={} input_rows={} input_bytes={input_bytes} admitted_bytes={estimate}", self.sequence, rows.len());
        // This package can be selected by a disposable view, but it never
        // becomes a package of a recovery checkpoint written by this version.
        Ok((sources, crate::component::attach_lexical(index, vector, lexical).await))
    }
}

fn candidate_build_limit(_root: &Path) -> u64 {
    #[cfg(test)]
    if let Some(value) = std::fs::read_to_string(_root.join(".test-cache-merge-build-budget")).ok().and_then(|value| value.parse().ok()) {
        return value;
    }
    MAX_BUILD_BYTES
}

pub(super) struct Snapshot {
    seq:u64,
    records:Vec<state_memory::Shared<Record>>,
    _memory:crate::storage::build_budget::MemoryLease,
}
impl Snapshot {
    pub(super) fn capture(state:&State,_config:&RecordConfig,sources:&view::MergeSources)->Result<Self,RecordError> {
        let mut input=0u64;
        for key in &sources.keys {
            let record=state.records.find(key)?.ok_or_else(||storage("cache merge source record missing"))?;
            if !record.live(){return Err(storage("cache merge source body absent"));}
            input=input.checked_add(record.account(key)?.bytes as u64)
                .filter(|n|*n<=MAX_INPUT_BYTES).ok_or(RecordError::Busy)?;
        }
        let memory=crate::storage::build_budget::reserve_memory((sources.keys.len() as u64).checked_mul(128)
            .ok_or_else(||storage("cache snapshot inventory overflow"))?).map_err(storage)?;
        let records=sources.keys.iter().map(|key|state.records.load(key)?
            .ok_or_else(||storage("cache merge source owner missing"))).collect::<Result<Vec<_>,_>>()?;
        Ok(Self{seq:state.seq,records,_memory:memory})
    }
}

pub(super) async fn build_candidate(root:&Path,config:&RecordConfig,snapshot:&Snapshot,
    retain_package:bool)->Result<(VectorIndexArc,Option<segment::Package>),RecordError> {
    let build_limit=candidate_build_limit(root);
    let mut estimate=0u64;
    for (position,record) in snapshot.records.iter().enumerate() {
        estimate=estimate.checked_add(build_budget::document_estimate(record.document.as_ref().unwrap(),&config.schema)?)
            .ok_or(RecordError::Busy)?;
        if estimate > build_limit {
            log::info!("record_index_view event=compaction_refused seq={} input_rows={} measured_rows={} estimated_bytes={estimate} limit_bytes={build_limit}",
                snapshot.seq,snapshot.records.len(),position+1);
            return Err(RecordError::Busy);
        }
    }
    let id=format!("{:032x}",rand::random::<u128>());
    let path=root.join(format!("{}-{id}",if retain_package {"segment"} else {"cache"}));
    let (candidate,_)=build_records_at(root,&path,config,snapshot.seq,snapshot.records.iter().map(|record|&**record).collect()).await?;
    candidate.commit().await.map_err(storage)?;
    candidate.read().await.segments[0].lexical.seal().await?;
    // A local pressure checkpoint may reuse this exact output, never an
    // unverified directory found on disk. Capture the inventory while the
    // freshly built package is still private and hold its native file pin.
    let package=if retain_package {
        let limit=anchor::closure_limit(config.max_journal_bytes)?;
        match crate::resources::io_scope(crate::resources::Lane::Background).journal_io().await {
            Ok(io)=>match io.run_blocking(||{
                #[cfg(test)]
                let _pressure=root.join(".test-optional-merge-inventory-pressure").exists()
                    .then(crate::storage::build_budget::fill_memory_for_test);
                segment::Package::seal(root,&path,id,limit)
            }) {
                Ok(package)=>Some(package),
                // The proof is optional. The completely built immutable
                // package can still serve as a disposable cache.
                Err(RecordError::Busy)=>None,
                Err(error)=>return Err(error),
            },
            Err(_)=>None,
        }
    } else {None};
    Ok((candidate,package))
}

/// Recovery cannot make an optional compaction heuristic an admission rule for
/// already committed records. Rebuild bounded private components from canonical
/// state when no optional pair fits; no checkpoint/certificate is published.
pub(super) async fn rebuild_recovery_view(root:&Path,config:&RecordConfig,state:&State)
    ->Result<(view::RetrievalView,Vec<String>,BTreeMap<String,usize>),RecordError> {
    let mut indexes=Vec::new();
    let mut after: Option<String> = None;
    loop {
        let mut records = Vec::new();
        state.records.scan(after.as_deref(), |key, row| {
            if row.live() { records.push(row.load(key)?); }
            Ok(records.len() < capacity::PACKAGE_RECORDS)
        })?;
        if records.is_empty() { break; }
        after = records.last().map(|record| record.record_id.clone());
        indexes.push(build_recovery_package(root,config,state.seq,&records).await?);
    }
    if indexes.is_empty() {
        indexes.push(build_recovery_package(root,config,state.seq,&[]).await?);
    }
    assemble_recovery_view(None,indexes).await
}

/// A disposable frozen component, never a journal authority selection.
pub(super) async fn build_recovery_package(root:&Path,config:&RecordConfig,sequence:u64,
    records:&[state_memory::Shared<Record>])->Result<VectorIndexArc,RecordError> {
    let path=root.join(format!("cache-{:032x}",rand::random::<u128>()));
    let (index,_)=build_records_at(root,&path,config,sequence,records.iter().map(|row| &**row).collect()).await?;
    index.commit().await.map_err(storage)?;
    index.read().await.segments[0].lexical.seal().await?;
    Ok(index)
}

/// Assemble frozen components before making the partition visible. An already
/// authenticated prefix retains its exact components, live masks and files.
pub(super) async fn assemble_recovery_view(prefix:Option<VectorIndexArc>,indexes:Vec<VectorIndexArc>)
    ->Result<(view::RetrievalView,Vec<String>,BTreeMap<String,usize>),RecordError> {
    let index=prefix.clone().or_else(||indexes.first().cloned()).ok_or_else(||storage("missing recovery packages"))?;
    let mut segments=if let Some(prefix)=prefix {
        prefix.read().await.segments.clone()
    } else {Vec::new()};
    let prefix_count=segments.len();
    for index in &indexes {
        let built=index.read().await;
        if built.segments.len()!=1 {return Err(storage("invalid recovery package topology"));}
        segments.push(built.segments[0].clone());
    }
    let count=segments.len();
    let address_budget=capacity::address_slots()?;
    let address=|local:usize,slot:usize|local.checked_mul(count).and_then(|n|n.checked_add(slot))
        .filter(|address|*address<address_budget).ok_or_else(||storage("recovery address budget exceeded"));
    let mut inventory_bytes=0u64;
    let mut slots=0;
    for (slot,component) in segments.iter().enumerate() {
        let shard=component.vector.read().await;
        let active=shard.active.as_ref().ok_or_else(||storage("recovery statistics missing"))?;
        if let Some(last)=active.keys.len().checked_sub(1) {
            slots=slots.max(address(last,slot)?+1);
        }
        for key in &active.keys {
            inventory_bytes=inventory_bytes.checked_add(512+key.len() as u64*8)
                .ok_or_else(||storage("recovery cache inventory overflow"))?;
        }
    }
    inventory_bytes=inventory_bytes.checked_add(slots as u64*size_of::<String>() as u64)
        .ok_or_else(||storage("recovery cache inventory overflow"))?;
    let inventory=crate::storage::build_budget::reserve_memory(inventory_bytes).map_err(memory_error)?;
    let inventory_scope=crate::resources::Scope::current().map(|scope|scope.bytes(inventory_bytes)).transpose().map_err(storage)?;
    let mut ordinals=Vec::new();
    ordinals.try_reserve_exact(slots).map_err(storage)?;
    ordinals.resize(slots,String::new());
    let mut locations=BTreeMap::new();
    for (slot,component) in segments.iter().enumerate() {
        let mut shard=component.vector.write().await;
        let active=shard.active.as_mut().ok_or_else(||storage("recovery statistics missing"))?;
        active.retired.get_or_insert_with(Default::default);
        for (local,key) in active.keys.iter().enumerate() {
            let address=address(local,slot)?;
            ordinals[address]=key.clone();
            if active.is_live(local) && locations.insert(key.clone(),address).is_some() {
                return Err(storage("duplicate live recovery identity"));
            }
        }
        drop(shard);
        // Keep the selected components' existing visibility; publish each
        // disposable suffix component before adding the empty writer.
        if slot>=prefix_count {lexical::visibility::PublishedSegment::publish(component).await;}
    }
    index.write().await.segments=segments;
    let mut view=view::RetrievalView::single(index,&ordinals);
    view.detached_cache=true;
    view.retain_address_budget(inventory,inventory_scope);
    Ok((view,ordinals,locations))
}

pub(super) async fn reclaim_recovery_caches(root:&Path,index:&view::RetrievalView)->Result<(),RecordError> {
    let keep=index.storage_paths().await;
    for entry in std::fs::read_dir(root).map_err(storage)? {
        let entry=entry.map_err(storage)?;let path=entry.path();
        let name=entry.file_name();let Some(name)=name.to_str()else{continue;};
        let Some(id)=name.strip_prefix("cache-")else{continue;};
        if id.len()!=32 || !id.bytes().all(|b|b.is_ascii_hexdigit()) || keep.contains(&path){continue;}
        package_pins::retire_if_unpinned(&path,|| {
            if !entry.file_type().map_err(storage)?.is_dir(){return Err(storage("derived recovery cache is not a directory"));}
            std::fs::remove_dir_all(&path).map_err(storage)
        })?;
    }
    Ok(())
}

impl Inner {
    pub(super) fn request_early_index_compaction(&mut self, components: usize, limit: usize) {
        if components >= limit.saturating_sub(2) && components >= 3
            && self.maintenance_requested.is_none() && self.supports_queryable_tail()
            && index_manifest::pure_creates(&self.state) {
            self.maintenance_requested = Some(EARLY_CAUSE);
        }
    }

    pub(super) async fn install_cache_merge(&mut self, sources: &view::MergeSources, candidate: VectorIndexArc, slots: usize) -> Result<bool, RecordError> {
        // A derived-only swap changes physical counts and ordinals at the same Record sequence.
        self.output.write().map_err(|_| RecordError::RecoveryRequired)?.invalidate_readback();
        self.index.install_merge(sources, candidate, &mut self.ordinals, &mut self.locations, slots).await
    }
}

impl RecordPartition {
    pub(super) fn start_cache_merge_job(&self,timeout:Duration)->Result<IndexJob,RecordError> {
        if timeout.is_zero() || timeout>Duration::from_secs(300) {return Err(RecordError::Rejected("invalid cache merge deadline".into()));}
        let worker=indexer::WORKERS.clone().try_acquire_owned().map_err(|_|RecordError::Busy)?;
        self.start_cache_merge_with_worker(timeout,worker)
    }
    pub(super) fn start_cache_merge_with_worker(&self,timeout:Duration,worker:tokio::sync::OwnedSemaphorePermit)->Result<IndexJob,RecordError> {
        let admission=self.admission.clone().try_acquire_owned().map_err(|_|RecordError::Busy)?;
        let writer=self.writer.clone();
        let owner=self.inner.clone();
        let partition=self.clone();
        let id=rand::random::<u128>();
        let handle=crate::resources::spawn_background(async move {
            let _worker=worker;let _admission=admission;
            let started=Instant::now();
            let outcome=std::panic::AssertUnwindSafe(async {
                let (root, config, cut, generation, base, plan, legacy, authority) = {
                    let _writer = writer.lock().await;
                    let mut inner = owner.lock().await;
                    let _phase = maintenance::Phase::new("cache_merge_capture_locked", inner.state.seq);
                    if !inner.healthy { return Err(RecordError::RecoveryRequired); }
                    if inner.background.is_some() || inner.index_manifest_active { return Err(RecordError::Busy); }
                    let cause = inner.maintenance_requested;
                    let early = cause == Some(EARLY_CAUSE);
                    let local_creates = inner.supports_queryable_tail() && index_manifest::pure_creates(&inner.state);
                    if early {
                        inner.maintenance_requested = None;
                        if !local_creates { return Err(RecordError::Busy); }
                    }
                    let root = inner.journal.root().to_path_buf();
                    let config = inner.config.clone();
                    let cut = inner.state.seq;
                    let generation = inner.journal.generation();
                    let base = inner.anchor.as_ref().map(|anchor| anchor.identity().to_owned());
                    let authority = inner.anchor.as_ref().map_or_else(Vec::new, |anchor| anchor.retained_packages().to_vec());
                    let native = local_creates && matches!(cause, Some(EARLY_CAUSE | CAUSE));
                    let (plan, legacy) = if native {
                        (Some(FrozenPlan {
                            components: inner.index.frozen_components().await,
                            authority: authority.clone(),
                            head: inner.index.index_manifest.clone(),
                            sequence: cut,
                        }), None)
                    } else {
                        let Some(sources) = inner.index.capture_merge(MAX_ROWS).await? else {
                            inner.maintenance_requested = Some("cache_merge_unavailable");
                            return Err(RecordError::Busy);
                        };
                        let resources = crate::resources::io_scope(crate::resources::Lane::Background)
                            .bytes(sources.keys.len() as u64 * 128).map_err(|_| RecordError::Busy)?;
                        let snapshot = Snapshot::capture(&inner.state, &inner.config, &sources)?;
                        let retain_package = anchor::PressureReuse::eligible_state(&inner);
                        (None, Some((sources, snapshot, retain_package, resources)))
                    };
                    // Source handles and the background owner prevent rotation
                    // and retirement while the independent build runs.
                    inner.background = Some(indexer::Tail { id, entries: Vec::new(), bytes: 0, max_bytes: 0, overflowed: true, revision: 0 });
                    if cause == Some(CAUSE) { inner.maintenance_requested = None; }
                    (root, config, cut, generation, base, plan, legacy, authority)
                };
                #[cfg(test)]
                pause(&root, timeout).await;
                if started.elapsed() >= timeout { return Err(RecordError::Busy); }
                let limit = anchor::closure_limit(config.max_journal_bytes)?;
                let _disk = {
                    let _phase = maintenance::Phase::new("cache_merge_disk_scope_unlocked", cut);
                    let io = crate::resources::io_scope(crate::resources::Lane::Background).journal_io().await.map_err(|_| RecordError::Busy)?;
                    io.run_blocking(|| crate::storage::build_budget::DiskScope::begin_concurrent(&root, limit)).map_err(storage)?
                };
                let native = plan.is_some();
                let (sources, candidate, mut package, _resources) = if let Some(plan) = plan {
                    let (sources, candidate) = plan.build(&root, &config, limit).await?;
                    (sources, candidate, None, None)
                } else {
                    let (sources, snapshot, retain_package, resources) = legacy.ok_or(RecordError::Busy)?;
                    let selected = authority.into_iter().filter(|package| sources.segments.iter().any(|segment| {
                        package.path(&root).is_ok_and(|path| path.file_name() == segment.lexical.package_path().file_name())
                    })).collect::<Vec<_>>();
                    verify_selected_packages(&root, &selected, limit)?;
                    let _phase = maintenance::Phase::new("cache_merge_build_unlocked", cut);
                    let (candidate, package) = build_candidate(&root, &config, &snapshot, retain_package).await?;
                    (sources, candidate, package, Some(resources))
                };
                #[cfg(test)]
                if root.join(".test-cache-merge-fail-before-install").exists(){return Err(storage("injected private cache candidate failure"));}
                {
                    let _writer=writer.lock().await;
                    let mut inner=owner.lock().await;
                    let _phase=maintenance::Phase::new("cache_merge_install_locked",inner.state.seq);
                    if !inner.healthy {return Err(RecordError::RecoveryRequired);}
                    if started.elapsed()>=timeout || inner.background.as_ref().is_none_or(|tail|tail.id!=id)
                        || inner.journal.generation() != generation
                        || inner.anchor.as_ref().map(anchor::Reference::identity) != base.as_deref()
                        || (native && !index_manifest::pure_creates(&inner.state)) { return Err(RecordError::Busy); }
                    if package.is_some() && inner.index.merge_packages.try_reserve(1).is_err() {
                        package=None;
                    }
                    let before=inner.index.component_count().await;
                    if !inner.install_cache_merge(&sources, candidate, capacity::address_slots()?).await? {
                        return Err(RecordError::Busy);
                    }
                    if let Some(package)=package {inner.index.merge_packages.push(package);}
                    let after=inner.index.component_count().await;
                    if inner.index.index_manifest.is_some() {
                        let active=inner.index.storage_paths().await;
                        inner.index.merge_packages.retain(|p| {
                            p.path(&root).is_ok_and(|path| active.iter().any(|current| current.file_name() == path.file_name()))
                        });
                    }
                    log::info!("record_index_view event=compacted seq={} published_through={:?} components_before={before} components_after={after} input_rows={}",
                        inner.state.seq,inner.index.frozen_through(),sources.keys.len());
                    inner.request_index_manifest();
                    // Never advance consumers: mutable-tail work may still lag.
                }
                // Source handles and snapshot drop after the publication guard.
                Ok(cut)
            }).catch_unwind().await;
            let result=match outcome {Ok(result)=>result,Err(_)=>Err(storage("cache merge candidate worker panicked"))};
            let _writer=writer.lock().await;
            let mut inner=owner.lock().await;
            let _cleanup_phase=maintenance::Phase::new("cache_merge_cleanup_locked",inner.state.seq);
            if inner.background.as_ref().is_some_and(|tail|tail.id==id){inner.background=None;}
            inner.maintenance_scheduled=false;
            maintenance::log_worker_result(&result,inner.state.seq);
            if matches!(result,Err(RecordError::RecoveryRequired)) {
                inner.healthy=false;
                inner.output.write().map_err(|_|RecordError::RecoveryRequired)?.fenced=true;
            }
            if result.is_err() && inner.maintenance_requested.is_none()
                && inner.index.component_count().await>=capacity::package_target(inner.state.records.len())+1 {
                inner.maintenance_requested=Some(CHECKPOINT_CAUSE);
            }
            if inner.healthy {
                if let Err(error)=inner.reclaim_anchor_objects().await {log::warn!("cache merge retirement deferred: {error}");}
                partition.schedule_index_manifest(&mut inner);
            }
            result
        });
        Ok(IndexJob{handle})
    }
}

#[cfg(test)]
async fn pause(root:&Path,timeout:Duration) {
    let gate=root.join(".test-cache-merge-pause");
    if gate.exists() {
        std::fs::write(root.join(".test-cache-merge-started"),b"captured").unwrap();
        let until=Instant::now()+timeout;
        while gate.exists() && Instant::now()<until {tokio::time::sleep(Duration::from_millis(5)).await;}
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn selected_package_memory_refusal_is_busy_but_corruption_still_fences() {
        let root=tempfile::tempdir().unwrap();let id="a".repeat(32);
        let path=root.path().join(format!("segment-{id}"));std::fs::create_dir(&path).unwrap();
        std::fs::write(path.join("data"),b"valid").unwrap();
        let package=segment::Package::seal(root.path(),&path,id,1024).unwrap();
        let full=crate::storage::build_budget::fill_memory_for_test();
        assert_eq!(verify_selected_packages(root.path(),std::slice::from_ref(&package),1024),Err(RecordError::Busy));
        drop(full);
        verify_selected_packages(root.path(),std::slice::from_ref(&package),1024).unwrap();
        std::fs::write(path.join("data"),b"invalid").unwrap();
        assert_eq!(verify_selected_packages(root.path(),std::slice::from_ref(&package),1024),Err(RecordError::RecoveryRequired));
    }

    use crate::record::tests::{config,write};
    async fn rotate(partition:&RecordPartition) {
        let mut inner=partition.inner.lock().await;
        let root=inner.journal.root().to_owned();
        let (tail,_)=build_at(&root,&root.join(format!("cache-{:032x}",rand::random::<u128>())),&inner.config,&State::default()).await.unwrap();
        let budget=view::RotationBudget{max_segments:16,max_address_slots:capacity::address_slots().unwrap()};
        let Inner{index,ordinals,locations,state,..}=&mut *inner;
        index.seal_cache_into_successor(tail,ordinals,locations,budget,state.seq).await.unwrap();
    }
    async fn fixture(path:&Path)->RecordPartition {
        let p=RecordPartition::create(path,config()).await.unwrap();
        p.write(write("a","a","alpha",ExpectedVersion::Absent)).await.unwrap();rotate(&p).await;
        p.write(write("b","b","alpha",ExpectedVersion::Absent)).await.unwrap();rotate(&p).await;
        p.write(write("c","c","alpha",ExpectedVersion::Absent)).await.unwrap();p
    }
    async fn started(root:&Path) {
        tokio::time::timeout(Duration::from_secs(5),async {
            while !root.join(".test-cache-merge-started").exists(){tokio::task::yield_now().await;}
        }).await.unwrap();
    }
    #[tokio::test]
    async fn derived_merge_catches_concurrent_update_delete_and_recovers_without_certificate() {
        let temporary=tempfile::tempdir().unwrap();let root=temporary.path().join("records");
        let p=fixture(&root).await;
        let held={
            let native={let inner=p.inner.lock().await;inner.index.test_index().read().await.segments[1].lexical.clone()};
            native.snapshot().await.unwrap()
        };
        std::fs::write(root.join(".test-optional-merge-inventory-pressure"),b"optional").unwrap();
        std::fs::write(root.join(".test-cache-merge-pause"),b"pause").unwrap();
        let job=p.start_cache_merge_job(Duration::from_secs(20)).unwrap();started(&root).await;
        p.write(write("update","a","beta",ExpectedVersion::Match(1))).await.unwrap();
        let mut deleted=write("delete","b","",ExpectedVersion::Match(1));deleted.document=None;
        p.write(deleted).await.unwrap();
        p.write(write("d","d","alpha",ExpectedVersion::Absent)).await.unwrap();
        std::fs::remove_file(root.join(".test-cache-merge-pause")).unwrap();
        assert_eq!(job.finish().await.unwrap(),3);
        {let inner=p.inner.lock().await;assert!(inner.anchor.is_none());assert_eq!(inner.state.seq,6);assert!(inner.index.detached_cache);assert_eq!(inner.index.component_count().await,2);
            assert!(inner.index.merge_packages.is_empty(),"inventory pressure must not spoil a successful merge");}
        assert_eq!(held.identities.len(),1);
        assert_eq!(p.search("alpha".into(),None,SearchMode::Lexical,vec![],10).await.unwrap().count_total,2);
        assert_eq!(p.get("a").await.unwrap().unwrap().version,2);
        drop(held);p.finish_service_shutdown().await.unwrap();drop(p);
        let p=RecordPartition::open(&root,config().max_journal_bytes).await.unwrap();
        assert!(p.get("b").await.unwrap().is_none());
        assert_eq!(p.search("alpha".into(),None,SearchMode::Lexical,vec![],10).await.unwrap().count_total,2);
        assert_eq!(p.search("beta".into(),None,SearchMode::Lexical,vec![],10).await.unwrap().count_total,1);
    }
    #[tokio::test]
    async fn derived_candidate_failure_preserves_live_view_and_recovery() {
        let temporary=tempfile::tempdir().unwrap();let root=temporary.path().join("records");
        let p=fixture(&root).await;
        std::fs::write(root.join(".test-cache-merge-fail-before-install"),b"failure").unwrap();
        assert_eq!(p.start_cache_merge_job(Duration::from_secs(20)).unwrap().finish().await,
            Err(storage("injected private cache candidate failure")));
        {let inner=p.inner.lock().await;assert!(inner.healthy);assert!(inner.background.is_none());assert!(inner.anchor.is_none());assert_eq!(inner.index.component_count().await,3);}
        assert!(!std::fs::read_dir(&root).unwrap().any(|e|e.unwrap().file_name().to_string_lossy().starts_with("segment-")));
        assert_eq!(p.search("alpha".into(),None,SearchMode::Lexical,vec![],10).await.unwrap().count_total,3);
        p.finish_service_shutdown().await.unwrap();drop(p);
        // Simulate stopping after a private segment is durable but before
        // installing it or selecting a checkpoint.
        let orphan=root.join(format!("segment-{}","d".repeat(32)));
        std::fs::create_dir(&orphan).unwrap();
        std::fs::write(orphan.join("unselected"),b"not a recovery source").unwrap();
        let p=RecordPartition::open(&root,config().max_journal_bytes).await.unwrap();
        assert!(!orphan.exists());
        assert_eq!(p.search("alpha".into(),None,SearchMode::Lexical,vec![],10).await.unwrap().count_total,3);
    }
    #[tokio::test]
    async fn abandoned_cache_job_retains_owner_and_management_returns_busy() {
        let temporary=tempfile::tempdir().unwrap();let root=temporary.path().join("records");
        let p=fixture(&root).await;

        std::fs::write(root.join(".test-cache-merge-pause"),b"pause").unwrap();
        let job=p.start_cache_merge_job(Duration::from_secs(20)).unwrap();started(&root).await;
        p.inner.lock().await.index.drain_indexes().await.unwrap();
        assert!(matches!(p.compact_journal().await,Err(RecordError::Busy)));
        drop(job);drop(p);
        assert!(RecordPartition::open(&root,config().max_journal_bytes).await.is_err());
        std::fs::remove_file(root.join(".test-cache-merge-pause")).unwrap();
        let p=tokio::time::timeout(Duration::from_secs(10),async {
            loop {if let Ok(p)=RecordPartition::open(&root,config().max_journal_bytes).await {break p;}
                tokio::time::sleep(Duration::from_millis(5)).await;}
        }).await.unwrap();
        assert_eq!(p.search("alpha".into(),None,SearchMode::Lexical,vec![],10).await.unwrap().count_total,3);
    }
    #[tokio::test]
    async fn repeated_updates_beyond_sixteen_tails_recover_from_original_wal() {
        let temporary=tempfile::tempdir().unwrap();let root=temporary.path().join("records");
        let mut settings=config();settings.max_journal_bytes=16*1024*1024;
        let p=RecordPartition::create(&root,settings.clone()).await.unwrap();
        p.compact_journal().await.unwrap();
        let certificate=p.inner.lock().await.anchor.as_ref().unwrap().identity().to_owned();

        for start in (0..2305).step_by(64) {
            let batch=(start..(start+64).min(2305)).map(|i|write(&format!("op-{i}"),"same",if i==2304{"terminal"}else{"alpha"},ExpectedVersion::Any)).collect();
            crate::record::tests::commit_after_backpressure(&p,batch).await;p.inner.lock().await.index.drain_indexes().await.unwrap();
        }
        crate::record::tests::wait_maintenance_idle(&p).await;
        {let inner=p.inner.lock().await;assert_eq!(inner.anchor.as_ref().unwrap().identity(),certificate,"cache merges must not replace the checkpoint");assert!(inner.index.component_count().await<=capacity::package_target(inner.state.records.len())+1);}
        log::info!("record_maintenance marker=long_suffix_before_drop");
        p.finish_service_shutdown().await.unwrap();
        drop(p);
        log::info!("record_maintenance marker=long_suffix_before_open");
        let p=RecordPartition::open(&root,settings.max_journal_bytes).await.unwrap();
        log::info!("record_maintenance marker=long_suffix_after_open");
        assert_eq!(p.get("same").await.unwrap().unwrap().version,2305);
        assert_eq!(p.search("terminal".into(),None,SearchMode::Lexical,vec![],10).await.unwrap().count_total,1);
        assert_eq!(p.search("alpha".into(),None,SearchMode::Lexical,vec![],10).await.unwrap().count_total,0);
    }
    #[tokio::test]
    async fn recovery_rebuilds_private_cache_when_optional_merge_budget_is_exhausted() {
        let temporary=tempfile::tempdir().unwrap();let root=temporary.path().join("records");
        let mut settings=config();settings.max_record_bytes=16384;settings.max_journal_bytes=4*1024*1024;
        let p=RecordPartition::create(&root,settings.clone()).await.unwrap();
        p.compact_journal().await.unwrap();
        let certificate=p.inner.lock().await.anchor.as_ref().unwrap().identity().to_owned();
        for id in ["a","b","c"] {
            p.write(write(id,id,&"alpha ".repeat(1000),ExpectedVersion::Absent)).await.unwrap();
            rotate(&p).await;
        }
        // A real, lowered optional analysis quota exercises the same Busy path
        // as large committed input exceeding the production 256 MiB heuristic.
        std::fs::write(root.join(".test-cache-merge-build-budget"),b"512").unwrap();
        let mut padded=0;
        for _ in 0..3 {
            while p.inner.lock().await.index.component_count().await<capacity::package_target(64)+1 {
                let id=format!("pad-{padded}");padded+=1;
                p.write(write(&id,&id,&"alpha ".repeat(1000),ExpectedVersion::Absent)).await.unwrap();rotate(&p).await;
            }
            let mut inner=p.inner.lock().await;
            let before=inner.journal.physical_bytes();
            inner.replay_context().stage_stable_tail().await.unwrap();
            assert_eq!(inner.journal.physical_bytes(),before);
            assert_eq!(inner.anchor.as_ref().unwrap().identity(),certificate);
            assert_eq!(inner.index.component_count().await,2,"budget pressure must use full private cache fallback");
            let current=inner.index.storage_paths().await;
            let caches=std::fs::read_dir(&root).unwrap().filter_map(Result::ok)
                .filter(|entry|entry.file_name().to_string_lossy().starts_with("cache-")).count();
            assert!(caches<=current.len(),"repeated private rebuilds must retire obsolete caches");
        }
        assert_eq!(p.search("alpha".into(),None,SearchMode::Lexical,vec![],10).await.unwrap().count_total,3+padded);
        drop(p);
        let p=RecordPartition::open(&root,settings.max_journal_bytes).await.unwrap();
        assert_eq!(p.search("alpha".into(),None,SearchMode::Lexical,vec![],10).await.unwrap().count_total,3+padded);
    }

    #[tokio::test]
    async fn scheduled_pressure_checkpoints_reuse_verified_packages_and_release_writes() {
        let create=|id:&str| {
            let mut request=write(id,id,"alpha",ExpectedVersion::Absent);
            request.document.as_mut().unwrap().shift_remove("vector");
            request
        };
        for corrupt in [false,true] {
            let temporary=tempfile::tempdir_in(".").unwrap();
            let directory_name=temporary.path().file_name().unwrap();
            let root=Path::new(".").join(directory_name).join("records");
            assert!(root.is_relative());
            let mut settings=config();
            settings.schema.push(SchemaField::new("bucket".into(),false,false,false,
                crate::index::FieldType::Int,true,1.0));
            let p=RecordPartition::create(&root,settings.clone()).await.unwrap();
            let mut last=None;
            for i in 0..14 {
                let id=format!("r{i:02}");
                let request=create(&id);
                let receipt=p.write(request.clone()).await.unwrap();
                last=Some((request,receipt));
                rotate(&p).await;
                if i%2==1 {
                    p.start_cache_merge_job(Duration::from_secs(20)).unwrap().finish().await.unwrap();
                    crate::record::tests::wait_maintenance_idle(&p).await;
                }
            }
            let (request,receipt)=last.unwrap();
            p.write(create("small")).await.unwrap();
            p.inner.lock().await.maintain_index_tail().await.unwrap();
            let witnesses=p.inner.lock().await.index.merge_packages.clone();
            assert_eq!(witnesses.len(),7);
            // Force exactly the optional build-work gate that trips when
            // the 128-row slot can no longer merge into a ~3,072-row package.
            std::fs::write(root.join(".test-cache-merge-build-budget"),b"1").unwrap();
            // After the first publication, repeat on an already anchored root.
            // Tiny forced seals reduce the workload without altering the real
            // package limit, merge failure, scheduler or publication path.
            let mut affected=None;
            let mut last_success=None;
            for (cycle,wanted_reused_rows) in [10usize,13,15].into_iter().enumerate() {
                let (generation,cut,old_rows,old_paths)={
                    let inner=p.inner.lock().await;
                    assert_eq!(inner.index.component_count().await,9);
                    assert_eq!(inner.maintenance_requested,Some(CAUSE));
                    let paths=inner.index.ordered_storage_paths().await;
                    let stats=inner.index.local_statistics().await.unwrap();
                    let rows=paths.iter().zip(stats).skip(1)
                        .filter_map(|(path,active)|Some((path.file_name()?.to_str()?.strip_prefix("segment-")?.to_owned(),active.keys.len())))
                        .collect::<BTreeMap<_,_>>();
                    (inner.journal.generation(),inner.state.seq,rows,paths)
                };
                assert!(p.inner.lock().await.anchor.is_some()==(cycle>0));
                if corrupt {
                    // Only a provisional merge package is damaged here.
                    // Automatic source authentication still protects its WAL.
                    let package=witnesses.iter().min_by_key(|p| &p.id).unwrap();
                    std::fs::write(package.path(&root).unwrap().join("schema.json"),b"[]").unwrap();
                }
                let first=create(&format!("cycle-{cycle}-first"));
                assert_eq!(p.write(first.clone()).await,Err(RecordError::Busy));
                crate::record::tests::wait_maintenance_idle(&p).await;
                assert_eq!(p.inner.lock().await.maintenance_requested,Some(CHECKPOINT_CAUSE));
                // Preserve prior reader pins during a subsequent checkpoint.
                let pin=package_pins::Pin::acquire(&old_paths).unwrap();
                assert_eq!(p.write(first.clone()).await,Err(RecordError::Busy));
                crate::record::tests::wait_maintenance_idle(&p).await;
                {
                    let inner=p.inner.lock().await;
                    assert!(inner.maintenance_requested.is_none());
                    assert_eq!(inner.journal.generation(),generation+1);
                    assert_eq!(inner.state.seq,cut);
                    let packages=inner.anchor.as_ref().unwrap().retained_packages();
                    let reused=packages.iter().filter_map(|p|old_rows.get(&p.id)).sum::<usize>();
                    assert_eq!(reused,if corrupt {0}else{wanted_reused_rows});
                    assert_eq!(inner.index.component_count().await,if corrupt {2}else{7});
                    if let Some(package)=packages.iter().find(|p|old_rows.contains_key(&p.id)) {
                        let package_path=package.path(&root.canonicalize().unwrap()).unwrap();
                        let paths=inner.index.ordered_storage_paths().await;
                        let slot=paths.iter().position(|path|path==&package_path).unwrap();
                        affected=Some(inner.index.local_statistics().await.unwrap()[slot].keys.clone());
                    }
                    eprintln!("pressure cycle {cycle}: frozen {} -> {}, reused {reused}, rebuilt {}",old_paths.len()-1,packages.len(),cut as usize-reused);
                    assert!(old_paths.iter().all(|path|path.exists()),"published cleanup must honor old readers");
                }
                drop(pin);
                if cycle==1 {
                    let inner=p.inner.lock().await;
                    let selected=inner.index.ordered_storage_paths().await;
                    let retired:Vec<_>=old_paths.iter().filter(|path|!selected.contains(path)).collect();
                    assert!(!retired.is_empty());
                    inner.reclaim_anchor_objects().await.unwrap();
                    assert!(retired.iter().all(|path|!path.exists()),"unreferenced retired packages must be collectible");
                }
                // Consume the reclaimed slots using real committed writes and
                // the ordinary rotation gate. Refused attempts above must
                // not consume the idempotency receipt or advance the cut.
                let got=p.write(first.clone()).await.unwrap();
                assert_eq!(got.seq,cut+1);
                last_success=Some((first,got));
                if corrupt || cycle==2 {break;}
                p.inner.lock().await.maintain_index_tail().await.unwrap();
                let second=format!("cycle-{cycle}-second");
                let got=p.write(create(&second)).await.unwrap();
                assert_eq!(got.seq,cut+2);
                crate::record::tests::wait_maintenance_idle(&p).await;
                p.inner.lock().await.maintain_index_tail().await.unwrap();
            }
            let (post_request,post_receipt)=last_success.unwrap();
            let updates=if let Some(keys)=affected {
                let mut patch=write("patch",&keys[0],"",ExpectedVersion::Match(1));
                patch.document=None;
                patch.vector_patch=Some(serde_json::from_value(serde_json::json!({"vector":[0.0,3.0]})).unwrap());
                let patched=p.write(patch.clone()).await.unwrap();
                assert_eq!(patched.version,1);
                assert!(p.get(&patch.record_id).await.unwrap().unwrap().document.unwrap().contains_key("vector"));
                assert!(!anchor::PressureReuse::eligible_state(&*p.inner.lock().await));
                let mut update=write("update",&keys[0],"bravo",ExpectedVersion::Match(1));
                update.document.as_mut().unwrap().insert("bucket".into(),serde_json::json!(9));
                update.document.as_mut().unwrap().insert("vector".into(),serde_json::json!([0.0,2.0]));
                let updated=p.write(update.clone()).await.unwrap();
                let mut remove=write("remove",&keys[1],"",ExpectedVersion::Match(1));remove.document=None;
                let removed=p.write(remove.clone()).await.unwrap();
                Some((patch,patched,update,updated,remove,removed))
            } else {None};
            let mut p=p;
            for reopen in [false,true] {
                if reopen {
                    p.finish_service_shutdown().await.unwrap();drop(p);
                    p=RecordPartition::open(&root,settings.max_journal_bytes).await.unwrap();
                }
                assert_eq!(p.write(request.clone()).await.unwrap(),receipt);
                assert_eq!(p.write(post_request.clone()).await.unwrap(),post_receipt);
                assert_eq!(p.get(&post_request.record_id).await.unwrap().unwrap().version,1);
                assert_eq!(p.search("alpha".into(),None,SearchMode::Lexical,vec![],20).await.unwrap().count_total,if corrupt {16}else{18});
                if let Some((patch,patched,update,updated,remove,removed))=&updates {
                    assert_eq!(p.write(patch.clone()).await.unwrap(),*patched);
                    assert_eq!(p.write(update.clone()).await.unwrap(),*updated);
                    assert_eq!(p.write(remove.clone()).await.unwrap(),*removed);
                    assert_eq!(p.get(&update.record_id).await.unwrap().unwrap().version,2);
                    assert!(p.get(&remove.record_id).await.unwrap().is_none());
                    let filters=vec![FacetFilter::Int{field:"bucket".into(),filter:9..10}];
                    let lexical=p.search("bravo".into(),None,SearchMode::Lexical,filters.clone(),20).await.unwrap();
                    let vector=p.search("".into(),Some(Embedding::F32(vec![0.0,1.0])),
                        SearchMode::Vector{similarity_threshold:Some(0.999),ann_mode:crate::vector_similarity::AnnMode::All},
                        filters,20).await.unwrap();
                    for result in [lexical,vector] {
                        assert_eq!(result.count_total,1);
                        assert_eq!(result.hits[0].record.record_id,update.record_id);
                        assert_eq!(result.hits[0].record.version,2);
                    }
                }
            }
            p.finish_service_shutdown().await.unwrap();
        }
    }
}

#[cfg(test)]
#[path="cache_merge_remote_tests.rs"]
mod remote_tests;
