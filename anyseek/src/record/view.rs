//! Retrieval capabilities owned by one partition view. No VectorIndexArc escapes to
//! production callers: writes target the tail, searches target the selected view.
use super::*;

pub(super) struct RotationBudget {
    pub max_segments: usize,
    pub max_address_slots: usize,
}

pub(super) struct RetrievalView {
    query: VectorIndexArc,
    tail: VectorIndexArc,
    // The frozen components cover this Record cut. Slot zero is the successor
    // created empty at that cut and can be replaced by the committed WAL suffix.
    frozen_through: Option<u64>,
    pub(super) physical_versions: usize,
    // Ordered like query components after the mutable tail, before certified packages.
    pub(super) pending_seals: Vec<segment::Package>,
    pub(super) detached_cache: bool,
    // Local unanchored cache-merge outputs with an inventory captured at
    // creation. Never independently visible to recovery.
    pub(super) merge_packages: Vec<segment::Package>,
    pub(super) index_manifest: Option<index_manifest::Manifest>,
    merge_address_memory: Option<crate::storage::build_budget::MemoryLease>,
    merge_address_scope: Option<crate::resources::Lease>,
    // Committed execution buffers native inputs while Record/vector materialization owns
    // the partition guard; publication then runs in an independent consumer.
    batch: bool,
    batch_inputs: Vec<index_consumers::Input>,
    batch_vectors: Vec<index_consumers::Input>,
    vector: Option<index_consumers::Consumer>,
    reserved_rows: Option<usize>,
    component_bytes: u64,
    retired: Vec<(Arc<crate::active::Retired>, Arc<lexical::visibility::PublishedSegment>)>,
    lexical: Option<index_consumers::Consumer>,
    cursors: Option<Arc<index_consumers::Cursors>>,
    owner: std::sync::Weak<Mutex<Inner>>,
}
type WeakQueryComponent = (
    std::sync::Weak<tokio::sync::RwLock<crate::component::VectorSegment>>,
    std::sync::Weak<lexical::runtime::Runtime>,
);

/// Weak ordered identities let a transport recheck topology without pinning retired files.
pub(super) struct QueryTopology {
    components: Vec<WeakQueryComponent>,
    _memory: crate::storage::build_budget::MemoryLease,
}

impl QueryTopology {
    pub(super) fn comparison_bound(&self) -> usize {
        self.components.len().saturating_mul(2)
    }

    pub(super) fn capture(handle: &super::query::Handle, work: &crate::search::QueryWork) -> Result<Self, RecordError> {
        let captured = handle.index.try_read().map_err(|_| RecordError::Busy)?;
        let components = captured.segments.len();
        work.charge(components.saturating_mul(4))?;
        let memory = crate::storage::build_budget::reserve_memory(
            components.saturating_mul(size_of::<WeakQueryComponent>()) as u64,
        ).map_err(memory_error)?;
        Ok(Self {
            components: captured.segments.iter().map(|segment| {
                (Arc::downgrade(&segment.vector), Arc::downgrade(&segment.lexical))
            }).collect(),
            _memory: memory,
        })
    }
}

impl RetrievalView {
    pub(super) async fn reserve_visible(&self,document:&Document,config:&RecordConfig,id:&str,owner:Arc<std::fs::File>)->Result<lexical::memory::Reservation,RecordError>{
        let mut reservation=lexical::memory::Reservation::new(document,config,id)?;
        let native=self.tail.read().await.segments[0].lexical.clone();
        // Install before publication can start an independently owned materializer.
        native.retain_partition_owner(owner)?;
        // Empty base creation is fallible and must precede durable acceptance.
        if !native.has_snapshot()? {native.flush().await?;}
        native.reserve_visible(&mut reservation)?;Ok(reservation)
    }
    pub(super) async fn reserve_fallback(&self,record:&Record,owner:Arc<std::fs::File>)->Result<lexical::memory::Fallback,RecordError>{
        let native=self.tail.read().await.segments[0].lexical.clone();
        native.retain_partition_owner(owner)?;
        if !native.has_snapshot()? {native.flush().await?;}
        let document=record.document.as_ref().ok_or_else(||storage("fallback credit for tombstone"))?;
        // Synchronous publication passes the full indexed document; asynchronous
        // lexical input is a smaller projection covered by the same exact bound.
        let analysis=build_budget::indexed_document_estimate(document,&native.config.schema,&record.temporal,record.ingested_at_ms)?;
        native.reserve_fallback_estimated(analysis,&record.record_id)
    }
    pub(super) async fn reserve_component(&self,record:&Record,_config:&RecordConfig)->Result<index_consumers::ComponentCredit,RecordError>{
        let document=record.document.as_ref().ok_or_else(||storage("component credit for tombstone"))?;
        let admission=self.tail.read().await.segments[0].admission.clone();
        // Borrowed counting avoids making unadmitted indexed/projection clones.
        // Use the exact temporal values and actual segment projection consumed
        // after publication, including retained ingestion time for vector patches.
        let projection=temporal::indexed_length(document,&record.temporal,record.ingested_at_ms,|name|
            admission.includes(name))? as u64;
        let retained=projection.checked_mul(32).and_then(|n|n.checked_add(1024)).ok_or_else(||storage("component credit estimate overflow"))?;
        let input=if self.batch {projection}else{temporal::indexed_length(document,&record.temporal,record.ingested_at_ms,|_|true)? as u64};
        let input=input.checked_mul(32).ok_or_else(||storage("component input estimate overflow"))?;
        index_consumers::ComponentCredit::from_estimates(&admission,input,retained,&record.record_id)
    }
    /// Checkpoint file transactions must not contend with this view's own
    /// materializers for the same subject's bounded native I/O permits.
    pub(super) async fn join_materializers(&self)->Result<(),RecordError>{
        let runtimes:Vec<_>=self.query.read().await.segments.iter().map(|s|s.lexical.clone()).collect();
        for native in runtimes {native.join_visible().await?;}
        Ok(())
    }
    async fn join_consumers(&self) -> Result<(), RecordError> {
        let vector = if let Some(worker) = &self.vector { worker.join_worker().await } else { Ok(()) };
        let lexical = if let Some(worker) = &self.lexical { worker.join_worker().await } else { Ok(()) };
        vector.and(lexical)
    }
    pub(super) async fn join_pending_io(&self) -> Result<(),RecordError> {
        self.join_consumers().await?;
        let runtimes:Vec<_>=self.query.read().await.segments.iter().map(|s|s.lexical.clone()).collect();
        for native in runtimes {native.wait_visible().await?;}
        Ok(())
    }
    pub(super) async fn shutdown_workers(&self) -> Result<(), RecordError> {
        self.join_consumers().await?;
        for index in [&self.query, &self.tail] {
            for segment in &index.read().await.segments {segment.admission.close();}
            let runtimes: Vec<_> = index.read().await.segments.iter().map(|segment| segment.lexical.clone()).collect();
            for native in runtimes { native.shutdown().await?; }
        }
        Ok(())
    }
    pub(super) fn retain_address_budget(&mut self,memory:crate::storage::build_budget::MemoryLease,scope:Option<crate::resources::Lease>) {
        self.merge_address_memory=Some(memory);self.merge_address_scope=scope;
    }
    /// Finish private cold-replay postings before a reader or merge can select them.
    pub(super) async fn flush_replayed_native(&self)->Result<(),RecordError> {
        let native=self.tail.read().await.segments[0].lexical.clone();
        native.flush().await
    }
    pub(super) async fn capture_query(&self,length:usize)->Result<super::query::Handle,RecordError> {
        super::query::Handle::capture(&self.query,length).await
    }
    // The caller holds Inner. A writer or different ordered component set
    // means the captured ordinal mapping is no longer proved.
    pub(super) fn matches_query_topology(&self, handle: &query::Handle) -> bool {
        let (Ok(selected), Ok(captured)) = (self.query.try_read(), handle.index.try_read()) else {
            return false;
        };
        selected.segments.len() == captured.segments.len()
            && selected.segments.iter().zip(&captured.segments).all(|(a, b)| {
                Arc::ptr_eq(&a.vector, &b.vector) && Arc::ptr_eq(&a.lexical, &b.lexical)
            })
    }
    pub(super) fn matches_topology_witness(&self, witness: &QueryTopology) -> bool {
        self.query.try_read().is_ok_and(|selected| {
            selected.segments.len() == witness.components.len()
                && selected.segments.iter().zip(&witness.components).all(|(a, (vector, lexical))| {
                    std::ptr::eq(Arc::as_ptr(&a.vector), vector.as_ptr())
                        && std::ptr::eq(Arc::as_ptr(&a.lexical), lexical.as_ptr())
                })
        })
    }
    pub(super) async fn component_count(&self) -> usize {
        self.query.read().await.segments.len()
    }
    #[cfg(test)]
    pub(super) async fn components(&self)->Vec<crate::component::VectorSegmentArc> {
        self.query.read().await.segments.iter().map(|segment| segment.vector.clone()).collect()
    }
    pub(super) async fn matches_identity(&self, ordinal:usize, identity:&lexical::Identity, fingerprint:[u8; 32])->Result<bool, RecordError> {
        let root=self.query.read().await;
        let shard=root.segments[ordinal % root.segments.len()].vector.read().await;
        let local=ordinal / root.segments.len();
        if shard.failed { return Err(RecordError::RecoveryRequired); }
        Ok(shard.active.as_ref().is_some_and(|active| active.is_live(local)
            && active.keys.get(local)==Some(&identity.id)
            && active.revisions.get(local).is_some_and(|&(version, revision)| version == identity.version
                && (revision == identity.revision || active.fingerprints.get(local) == Some(&fingerprint)))))
    }
    pub(super) async fn can_admit(&self,bytes:u64,native_updates:usize)->bool {
        let root=self.tail.read().await;
        for segment in &root.segments {
            if segment.lexical.needs_rotation(native_updates).await || !segment.lexical.visible_admits(bytes) {return false;}
        }
        if self.reserved_rows.is_some() {
            return self.component_bytes.checked_add(bytes).is_some_and(|n|crate::storage::build_budget::validate_single(n).is_ok());
        }
        root.segments[0].admission.can_grow(bytes)
    }

    pub(super) fn single(index: VectorIndexArc, ordinals: &[String]) -> Self {
        Self {
            query: index.clone(),
            tail: index,
            frozen_through: None,
            physical_versions: ordinals.iter().filter(|key| !key.is_empty()).count(),
            pending_seals: Vec::new(),
            detached_cache: false,
            merge_packages: Vec::new(),
            index_manifest: None,
            merge_address_memory: None,
            merge_address_scope: None,
            batch: false,
            batch_inputs: Vec::new(),
            batch_vectors:Vec::new(), vector:None, reserved_rows:None, component_bytes:0, retired:Vec::new(),
            lexical: None,
            cursors: None,
            owner:Default::default(),
        }
    }
    /// Install a new empty tail under the exclusive partition publication guard.
    /// The caller has drained and sealed the old tail or authenticated a
    /// loaded checkpoint at `sequence`. This publishes a retrieval cut only.
    pub(super) async fn rotate_tail(
        &mut self,
        new_tail: VectorIndexArc,
        ordinals: &mut Vec<String>,
        locations: &mut BTreeMap<String, usize>,
        budget: RotationBudget,
        sequence: u64,
    ) -> Result<(), RecordError> {
        if self.frozen_through.is_some_and(|previous| sequence < previous) {
            return Err(storage("frozen retrieval cut regressed"));
        }
        let tail_root = new_tail.read().await;
        if Arc::ptr_eq(&self.query, &new_tail)
            || tail_root.segments.len() != 1
        {
            return Err(storage("replacement must be a separate single-segment tail"));
        }
        let tail_segment = tail_root.segments[0].clone();
        let tail_meta = serde_json::to_value(&tail_root.meta).map_err(storage)?;
        let tail_schema = serde_json::to_value(&tail_root.schema_map).map_err(storage)?;
        drop(tail_root);
        let mut root = self.query.write().await;
        if tail_meta != serde_json::to_value(&root.meta).map_err(storage)?
            || tail_schema != serde_json::to_value(&root.schema_map).map_err(storage)?
        {
            return Err(storage("replacement tail configuration mismatch"));
        }
        let previous = root.segments.len();
        if previous == 0
            || root.segments.iter().any(|s| Arc::ptr_eq(&s.vector, &tail_segment.vector))
        {
            return Err(storage("invalid retrieval view topology"));
        }
        let next = previous
            .checked_add(1)
            .ok_or_else(|| storage("segment count overflow"))?;
        // Admission is checked before allocation or changes to the live view.
        if next > budget.max_segments {
            return Err(RecordError::Rejected("segment budget exceeded".into()));
        }
        let remap = |physical: usize| {
            (physical / previous)
                .checked_mul(next)
                .and_then(|v| v.checked_add(physical % previous + 1))
                .filter(|v| *v < budget.max_address_slots)
                .ok_or_else(|| RecordError::Rejected("segment address budget exceeded".into()))
        };
        // The remap increases in physical order, so the final checked address
        // bounds every nonempty slot in the replacement vector.
        let mut mapped_length = 0;
        for (physical, _) in ordinals
            .iter()
            .enumerate()
            .filter(|(_, key)| !key.is_empty())
        {
            let address = remap(physical)?;
            mapped_length = address + 1;
        }
        let mut mapped = Vec::new();
        mapped.try_reserve_exact(mapped_length).map_err(storage)?;
        mapped.resize(mapped_length, String::new());
        for (key, address) in locations.iter() {
            if ordinals.get(*address) != Some(key) {
                return Err(storage("inconsistent live record location"));
            }
            remap(*address)?;
        }
        // Lock every component before modifying anything. Cancellation while
        // acquiring locks leaves the current context and addresses unchanged.
        root.segments.try_reserve(1).map_err(storage)?;
        let shards = futures::future::join_all(root.segments.iter().map(|segment| segment.vector.write())).await;
        let tail = tail_segment.vector.write().await;
        let local = tail
            .active
            .as_ref()
            .ok_or_else(|| storage("missing tail statistics"))?;
        if !local.keys.is_empty() {
            return Err(storage("replacement tail is not empty"));
        }
        for shard in &shards {
            shard.active.as_ref().ok_or_else(|| storage("missing segment statistics"))?;
        }
        drop(tail);
        drop(shards);
        lexical::visibility::PublishedSegment::publish(&root.segments[0]).await;
        // Existing statistics and retirement masks stay with their components.
        // No new plan can target the sealed generation; existing credits may finish.
        root.segments[0].admission.close();
        root.segments.insert(0, tail_segment);

        // Both containers are exclusively borrowed. Every address was checked
        // above with these unchanged previous/next values. Recompute the same
        // injective mapping without allocation or a fallible step after handoff.
        for (physical, key) in ordinals.iter_mut().enumerate().filter(|(_, key)| !key.is_empty()) {
            let address = (physical / previous) * next + (physical % previous) + 1;
            mapped[address] = std::mem::take(key);
        }
        for address in locations.values_mut() {
            *address = (*address / previous) * next + (*address % previous) + 1;
        }
        *ordinals = mapped;
        self.tail = new_tail;
        self.frozen_through = Some(sequence);
        self.lexical = None; // predecessor was drained before seal
        self.vector=None; self.reserved_rows=None; self.retired.clear();
        Ok(())
    }

    pub(super) fn frozen_through(&self) -> Option<u64> {
        self.frozen_through
    }

    // Both consumers may be behind the ordinals reserved by a durable batch.
    pub(super) fn submitted_tail_rows(&self) -> usize {
        self.reserved_rows.unwrap_or(0)
    }

    pub(super) async fn stable_tail_path(&self, root: &Path) -> Option<PathBuf> {
        let path = PathBuf::from(&self.tail.read().await.index_path_string);
        let name = path.file_name()?.to_str()?;
        let id = name.strip_prefix("segment-")?;
        (path.parent() == Some(root) && id.len() == 32
            && id.bytes().all(|b| b.is_ascii_digit() || (b'a'..=b'f').contains(&b)))
            .then_some(path)
    }
    /// Caller owns the partition and has already admitted the successor. Any
    /// failure after entry requires recovery fencing; it must not reuse a
    /// possibly sealed sole writer. Successful handoff remains private until
    /// the Record certificate selects these packages.
    pub(super) async fn seal_into_successor(
        &mut self, root: &Path, new_tail: VectorIndexArc, ordinals: &mut Vec<String>,
        locations: &mut BTreeMap<String,usize>, budget: RotationBudget, limit: u64,
        sequence: u64,
    ) -> Result<(),RecordError> {
        self.drain_indexes().await?;
        let path=self.stable_tail_path(root).await.ok_or_else(||storage("tail lacks stable package identity"))?;
        let id=path.file_name().unwrap().to_str().unwrap().strip_prefix("segment-").unwrap().to_owned();
        self.pending_seals.try_reserve(1).map_err(storage)?;
        self.tail.commit().await.map_err(storage)?;
        let native=self.tail.read().await.segments[0].lexical.clone();
        native.seal().await?;
        let package=segment::Package::seal(root,&path,id,limit)?;
        self.rotate_tail(new_tail,ordinals,locations,budget,sequence).await?;
        // No fallible step after handoff. Native runtime pins in the query view
        // retain every private predecessor until replacement or recovery.
        self.pending_seals.insert(0,package);
        Ok(())
    }

    pub(super) async fn append(
        &mut self,
        key: String,
        version: u64,
        revision: u64,
        document: Document,
        visible:Option<lexical::memory::Admission>,
        component:Option<index_consumers::ComponentCredit>,
        publish_native:bool,
    ) -> Result<usize, RecordError> {
        if !publish_native && (self.batch || visible.is_some()) {return Err(storage("private native replay mixed with live publication"));}
        if self.batch {
            self.initialize_async().await?;
            let local=self.reserved_rows.ok_or(RecordError::RecoveryRequired)?;
            let native=self.tail.read().await.segments[0].lexical.clone();
            let identity=lexical::Identity { id:key.clone(),version,revision };
            let vector=index_consumers::Input::vector_with_credit(&native.config,identity.clone(),local,&document,component)?;
            let lexical=index_consumers::Input::admitted_visible(&native,identity,&document,visible)?;
            let schema=retrieval_schema(&native.config);
            let growth=build_budget::component_estimate(&document,schema.iter().filter(|f|f.index_vector||f.facet).map(|f|f.field.as_str()))?
                .checked_add(build_budget::identity_estimate(&key)?).ok_or_else(||storage("queued component growth overflow"))?;
            self.component_bytes=self.component_bytes.checked_add(growth).ok_or_else(||storage("component admission overflow"))?;
            self.reserved_rows=Some(local.checked_add(1).ok_or_else(||storage("component ordinal overflow"))?);
            self.batch_inputs.push(lexical); self.batch_vectors.push(vector);
            return local.checked_mul(self.query.read().await.segments.len()).ok_or_else(||storage("candidate address overflow"));
        }
        let shard = self.tail.read().await.segments[0].vector.clone();
        let (component_memory,mutation)={
            let shard=shard.write().await;
            let memory=match component {
                Some(mut credit)=>{
                    if credit.identity.bytes()<build_budget::identity_estimate(&key)? {return Err(storage("component identity credit bound exceeded"));}
                    credit.append.pending.transfer(&shard.admission,credit.identity).map_err(storage)?;
                    Some(credit.append)
                },
                None=>{
                    shard.admission.grow(build_budget::identity_estimate(&key)?,false).map_err(storage)?;
                    None
                },
            };
            (memory,shard.admission.mutation())
        };
        let key_for_native = key.clone();
        let local = {
            let mut shard = shard.write().await;
            let active = shard
                .active
                .as_mut()
                .ok_or_else(|| storage("missing tail statistics"))?;
            let local = active.keys.len();
            active.append_identity(key, version, revision, crate::active::fingerprint(&document).map_err(storage)?);
            local
        };
        let native = self.tail.read().await.segments[0].lexical.clone();
        let identity = lexical::Identity { id:key_for_native, version, revision };
        match visible {
            Some(lexical::memory::Admission::Visible(reservation))=>native.append_visible(identity,&document,reservation,true,self.cursors.clone()).await?,
            Some(lexical::memory::Admission::Fallback(admission))=>native.append_fallback_admitted(identity,&document,admission,true).await?,
            None if publish_native=>native.append(identity,&document,true).await?,
            None=>native.append_replayed(identity,&document).await?,
        }
        match component_memory {
            Some(memory)=>shard.write().await.append_with_memory(document,Some(memory)).await.map_err(storage)?,
            None=>self.tail.index_documents(vec![document]).await.map_err(storage)?,
        }
        if self.reserved_rows.is_some() {
            self.reserved_rows=Some(local+1);
            self.component_bytes=shard.read().await.admission.bytes().map_err(storage)?;
        }
        let address=local
            .checked_mul(self.query.read().await.segments.len())
            .ok_or_else(|| storage("candidate address overflow"))?;
        mutation.complete();
        Ok(address)
    }
    async fn initialize_async(&mut self) -> Result<(),RecordError> {
        if self.reserved_rows.is_some() {return Ok(());}
        let cursors=self.cursors.clone().ok_or(RecordError::RecoveryRequired)?;
        let root=self.query.read().await;
        self.retired.clear();
        for component in &root.segments {
            let mut shard=component.vector.write().await;
            let active=shard.active.as_mut().ok_or_else(||storage("component statistics missing"))?;
            let mask=active.retired.get_or_insert_with(Default::default).clone();
            self.retired.push((mask, component.visibility.clone()));
        }
        drop(root);
        let root=self.tail.read().await;
        let shard=root.segments[0].vector.read().await;
        self.reserved_rows=Some(shard.indexed_doc_count);
        self.component_bytes=shard.admission.bytes().map_err(storage)?;
        let path=Path::new(&root.index_path_string).parent().ok_or_else(||storage("component parent missing"))?.to_owned();
        self.lexical=Some(index_consumers::Consumer::new_lexical(root.segments[0].lexical.clone(),cursors.clone(),path.clone(),self.owner.clone()));
        self.vector=Some(index_consumers::Consumer::new_vector(self.tail.clone(),root.segments[0].lexical.clone(),cursors,path,self.owner.clone()));
        Ok(())
    }
    pub(super) async fn begin_batch(&mut self,cursors:Arc<index_consumers::Cursors>,owner:std::sync::Weak<Mutex<Inner>>) -> Result<(),RecordError> {
        debug_assert!(!self.batch);
        if cursors.error().is_some() {return Err(RecordError::RecoveryRequired);}
        self.cursors=Some(cursors);
        self.owner=owner;
        self.initialize_async().await?;
        self.batch=true; self.batch_inputs.clear(); self.batch_vectors.clear();
        Ok(())
    }
    pub(super) fn abort_batch(&mut self) {
        self.batch=false; self.batch_inputs.clear(); self.batch_vectors.clear();
    }
    pub(super) async fn admit_batch_publication(&mut self) -> Result<(), RecordError> {
        // The partition writer is the only producer. Consumers can only free
        // space until this writer submits its durable batch.
        self.initialize_async().await?;
        self.lexical.as_ref().ok_or(RecordError::RecoveryRequired)?.admit()?;
        self.vector.as_ref().ok_or(RecordError::RecoveryRequired)?.admit()
    }
    pub(super) async fn finish_batch(&mut self, sequence: u64, wait_for_indexes: bool) -> Result<(), RecordError> {
        self.batch = false;
        self.publish_batch_prefix(sequence).await?;
        if wait_for_indexes {
            self.drain_indexes().await?;
        }
        Ok(())
    }
    async fn publish_batch_prefix(&mut self,sequence:u64) -> Result<(),RecordError> {
        self.initialize_async().await?;
        self.lexical.as_ref().ok_or(RecordError::RecoveryRequired)?.submit(std::mem::take(&mut self.batch_inputs),sequence)?;
        self.vector.as_ref().ok_or(RecordError::RecoveryRequired)?.submit(std::mem::take(&mut self.batch_vectors),sequence)
    }
    pub(super) async fn drain_indexes(&self) -> Result<(),RecordError> {
        // Metadata catches up before native lag checks become strict again.
        let vector=if let Some(vector)=&self.vector {vector.drain().await}else{Ok(())};
        let lexical=if let Some(lexical)=&self.lexical {lexical.drain().await}else{Ok(())};
        vector.and(lexical)
    }
    pub(super) async fn drain_batch_prefix(&mut self,sequence:u64) -> Result<(),RecordError> {
        if self.batch && (!self.batch_inputs.is_empty() || !self.batch_vectors.is_empty()) {self.publish_batch_prefix(sequence).await?;}
        self.drain_indexes().await
    }
    pub(super) async fn retire(&self,ordinal:usize) -> Result<(),RecordError> {
        if !self.retired.is_empty() {
            let (mask, visibility) = &self.retired[ordinal % self.retired.len()];
            let local = ordinal / self.retired.len();
            mask.insert(local).map_err(storage)?;
            visibility.retire(local);
            return Ok(());
        }
        let root=self.query.read().await;
        let n=root.segments.len();
        let segment = &root.segments[ordinal % n];
        let mut shard = segment.vector.write().await;
        let local=ordinal/n;
        shard.delete_hashset.insert(local);
        let active = shard.active.as_mut().ok_or_else(||storage("missing view statistics"))?;
        if let Some(mask) = &active.retired { mask.insert(local).map_err(storage)?; }
        active.retire(local);
        segment.visibility.retire(local);
        Ok(())
    }
    #[cfg(test)]
    pub(super) async fn search(
        &self,
        text: String,
        vector: Option<Embedding>,
        query_type: QueryType,
        mode: SearchMode,
        offset: usize,
        length: usize,
        result_type: ResultType,
        fields: Vec<String>,
        filters: Vec<FacetFilter>,
        sort: Vec<ResultSort>,
        cut: lexical::Cut,
    ) -> Result<crate::search::ResultObject, RecordError> {
        lexical::runtime_query::search(&self.query,text,vector,mode,query_type,offset,length,result_type,fields,filters,sort,cut).await
    }
    pub(super) async fn local_statistics(&self)->Result<Vec<crate::active::ActiveStatistics>,RecordError>{
        let root=self.query.read().await;
        let mut result=Vec::new();
        for shard in &root.segments {
            result.push(shard.vector.read().await.active.as_ref().ok_or_else(||storage("missing view statistics"))?.clone_local());
        }
        Ok(result)
    }
    pub(super) async fn frozen_components(&self) -> Vec<crate::component::RetrievalSegment> {
        self.query.read().await.segments.iter().skip(1).cloned().collect()
    }
    pub(super) async fn has_tail_rows(&self)->Result<bool,RecordError> {
        let root=self.tail.read().await;
        let tail=root.segments[0].vector.read().await;
        Ok(!tail.active.as_ref().ok_or_else(||storage("missing tail statistics"))?.keys.is_empty())
    }
    pub(super) async fn statistics_wire_length(&self)->Result<usize,RecordError>{
        let root=self.query.read().await;let mut bytes=2usize;
        for shard in &root.segments {
            let shard=shard.vector.read().await;
            let active=shard.active.as_ref().ok_or_else(||storage("missing view statistics"))?;
            bytes=bytes.checked_add(checkpoint_codec::json_length(active)?).and_then(|n|n.checked_add(1)).ok_or_else(||storage("statistics size overflow"))?;
        }
        Ok(bytes)
    }
    pub(super) async fn ordered_storage_paths(&self)->Vec<PathBuf>{
        self.query.read().await.segments.iter()
            .map(|segment| segment.lexical.package_path().to_owned()).collect()
    }
    pub(super) async fn storage_paths(&self)->Vec<PathBuf>{
        let mut paths = self.ordered_storage_paths().await;
        paths.push(PathBuf::from(&self.tail.read().await.index_path_string));
        paths.sort(); paths.dedup(); paths
    }
    #[cfg(test)]
    pub(super) fn test_index(&self) -> &VectorIndexArc {
        &self.query
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    #[tokio::test]
    async fn cancelled_rotation_lock_wait_preserves_view_and_can_retry() {
        use super::super::tests::{config, path, query, write};
        let root = path();
        let partition = RecordPartition::create(&root, config()).await.unwrap();
        partition
            .write(write("a", "a", "alpha", ExpectedVersion::Absent))
            .await
            .unwrap();
        let expected = query(&partition, SearchMode::Lexical).await.hits[0].score;
        {
            let mut inner = partition.inner.lock().await;
            let target = root.join(format!("cache-{:032x}", rand::random::<u128>()));
            let (tail, _) = build_at(&root, &target, &inner.config, &State::default())
                .await
                .unwrap();
            let tail_shard = tail.read().await.segments[0].vector.clone();
            let held = tail_shard.write().await;
            let Inner {
                index,
                ordinals,
                locations,
                state,
                ..
            } = &mut *inner;
            let original = ordinals.clone();
            let original_locations = locations.clone();
            let previous_component = index.query.read().await.segments[0].vector.clone();
            let previous_native = index.query.read().await.segments[0].lexical.clone();
            let previous_meta = serde_json::to_value(&previous_component.read().await.meta).unwrap();
            let previous_keys = previous_component.read().await.active.as_ref().unwrap().keys.as_ptr();
            {
                let pending = index.rotate_tail(
                    tail.clone(),
                    ordinals,
                    locations,
                    RotationBudget {
                        max_segments: 4,
                        max_address_slots: 100,
                    },
                    state.seq,
                );
                tokio::pin!(pending);
                assert!(futures::poll!(pending.as_mut()).is_pending());
                // Drop the suspended publication before its final swap.
            }
            drop(held);
            assert_eq!(*ordinals, original);
            assert_eq!(*locations, original_locations);
            assert_eq!(index.query.read().await.segments.len(), 1);
            index
                .rotate_tail(
                    tail,
                    ordinals,
                    locations,
                    RotationBudget {
                        max_segments: 4,
                        max_address_slots: 100,
                    },
                    state.seq,
                )
                .await
                .unwrap();
            assert_eq!(index.query.read().await.segments.len(), 2);
            assert!(Arc::ptr_eq(&index.query.read().await.segments[1].vector, &previous_component));
            assert!(Arc::ptr_eq(&index.query.read().await.segments[1].lexical, &previous_native));
            assert_eq!(previous_component.read().await.active.as_ref().unwrap().keys.as_ptr(), previous_keys,
                "rotation must retain the original statistics allocation");
            assert_eq!(serde_json::to_value(&previous_component.read().await.meta).unwrap(), previous_meta,
                "rotation must not rewrite metadata shared with captured readers");
        }
        assert_eq!(
            query(&partition, SearchMode::Lexical).await.hits[0].score,
            expected
        );
        partition.finish_service_shutdown().await.unwrap();
        drop(partition);
        std::fs::remove_dir_all(root).unwrap();
    }

    #[tokio::test]
    async fn rejected_rotation_preserves_live_addresses_and_statistics() {
        use super::super::tests::{config, path, query, write};
        let root = path();
        let partition = RecordPartition::create(&root, config()).await.unwrap();
        partition
            .write(write("a", "a", "alpha", ExpectedVersion::Absent))
            .await
            .unwrap();
        let before = query(&partition, SearchMode::Lexical).await;
        {
            let mut inner = partition.inner.lock().await;
            let target = root.join(format!("cache-{:032x}", rand::random::<u128>()));
            let (tail, _) = build_at(&root, &target, &inner.config, &State::default())
                .await
                .unwrap();
            let Inner {
                index,
                ordinals,
                locations,
                state,
                ..
            } = &mut *inner;
            let old_ordinals = ordinals.clone();
            let old_locations = locations.clone();
            for budget in [
                RotationBudget {
                    max_segments: 1,
                    max_address_slots: 100,
                },
                RotationBudget {
                    max_segments: 4,
                    max_address_slots: 1,
                },
            ] {
                assert!(matches!(
                    index
                        .rotate_tail(tail.clone(), ordinals, locations, budget, state.seq)
                        .await,
                    Err(RecordError::Rejected(_))
                ));
                assert_eq!(*ordinals, old_ordinals);
                assert_eq!(*locations, old_locations);
                assert_eq!(index.query.read().await.segments.len(), 1);
            }
            index
                .rotate_tail(
                    tail,
                    ordinals,
                    locations,
                    RotationBudget {
                        max_segments: 4,
                        max_address_slots: 100,
                    },
                    state.seq,
                )
                .await
                .unwrap();
        }
        let after = query(&partition, SearchMode::Lexical).await;
        assert_eq!(before.hits[0].score, after.hits[0].score);
        partition
            .write(write("b", "b", "alpha beta", ExpectedVersion::Absent))
            .await
            .unwrap();
        assert_eq!(query(&partition, SearchMode::Lexical).await.hits.len(), 2);
        partition.finish_service_shutdown().await.unwrap();
        drop(partition);
        std::fs::remove_dir_all(root).unwrap();
    }

    #[tokio::test]
    async fn native_snapshot_scores_survive_empty_tail_rotation() {
        use super::super::tests::{config, path, query, write};
        let root = path();
        let partition = RecordPartition::create(&root, config()).await.unwrap();
        partition
            .write(write("a", "a", "alpha", ExpectedVersion::Absent))
            .await
            .unwrap();
        let expected = query(&partition, SearchMode::Lexical).await;
        {
            let mut inner = partition.inner.lock().await;
            inner.index.test_index().commit().await.unwrap();
            let target = root.join(format!("cache-{:032x}", rand::random::<u128>()));
            let (tail, _) = build_at(&root, &target, &inner.config, &State::default())
                .await
                .unwrap();
            let Inner {
                index,
                ordinals,
                locations,
                state,
                ..
            } = &mut *inner;
            index
                .rotate_tail(
                    tail,
                    ordinals,
                    locations,
                    RotationBudget {
                        max_segments: 4,
                        max_address_slots: 100,
                    },
                    state.seq,
                )
                .await
                .unwrap();
        }
        let actual = query(&partition, SearchMode::Lexical).await;
        assert_eq!(actual.hits.len(), expected.hits.len());
        assert_eq!(actual.hits[0].score, expected.hits[0].score);
        partition
            .write(write("b", "b", "alpha beta", ExpectedVersion::Absent))
            .await
            .unwrap();
        assert_eq!(query(&partition, SearchMode::Lexical).await.hits.len(), 2);
        partition.finish_service_shutdown().await.unwrap();
        drop(partition);
        std::fs::remove_dir_all(root).unwrap();
    }

    #[tokio::test]
    async fn real_record_writes_and_deletes_span_two_frozen_shards_and_tail() {
        use super::super::tests::{config, path, query, write};
        let root = path();
        let reference = path();
        let partition = RecordPartition::create(&root, config()).await.unwrap();
        let oracle = RecordPartition::create(&reference, config()).await.unwrap();
        async fn both(partition: &RecordPartition, oracle: &RecordPartition, request: RecordWrite) {
            partition.write(request.clone()).await.unwrap();
            oracle.write(request).await.unwrap();
        }
        async fn rotate(partition: &RecordPartition, root: &Path) {
            super::super::tests::wait_maintenance_idle(partition).await;
            let _writer=partition.writer.lock().await;
            let mut inner = partition.inner.lock().await;
            inner.index.drain_indexes().await.unwrap();
            inner.index.join_materializers().await.unwrap();
            let target = root.join(format!("segment-{:032x}", rand::random::<u128>()));
            let (tail, _) = build_at(root, &target, &inner.config, &State::default())
                .await
                .unwrap();
            let Inner {
                index,
                ordinals,
                locations,
                state,
                ..
            } = &mut *inner;
            let previous = index.query.read().await.segments.len();
            let before = ordinals.clone();
            let before_locations = locations.clone();
            if previous > 1 {
                assert!(before.iter().any(String::is_empty), "exercise sparse interleaved slots");
                assert!(before.iter().filter(|key| !key.is_empty()).count() > locations.len(),
                    "exercise a retained obsolete physical version");
            }
            index
                .rotate_tail(
                    tail,
                    ordinals,
                    locations,
                    RotationBudget {
                        max_segments: 8,
                        max_address_slots: 10000,
                    },
                    state.seq,
                )
                .await
                .unwrap();
            let address = |old: usize| (old / previous) * (previous + 1) + (old % previous) + 1;
            let expected = before.iter().enumerate().filter(|(_, key)| !key.is_empty())
                .map(|(old, key)| (address(old), key.clone())).collect::<BTreeMap<_, _>>();
            assert_eq!(ordinals.iter().enumerate().filter(|(_, key)| !key.is_empty())
                .map(|(slot, key)| (slot, key.clone())).collect::<BTreeMap<_, _>>(), expected);
            assert_eq!(*locations, before_locations.into_iter().map(|(key, old)| (key, address(old))).collect());
        }
        let unicode_id = "条目".repeat(8);
        both(&partition, &oracle, write("initial","s","plain original",ExpectedVersion::Absent)).await;
        both(
            &partition,
            &oracle,
            write("peer",&unicode_id,"plain original",ExpectedVersion::Absent),
        )
        .await;
        both(
            &partition,
            &oracle,
            write("first", "a", "alpha alpha", ExpectedVersion::Absent),
        )
        .await;
        rotate(&partition, &root).await;
        both(
            &partition,
            &oracle,
            write("second", "b", "alpha beta", ExpectedVersion::Absent),
        )
        .await;
        both(
            &partition,
            &oracle,
            write("updated", "a", "alpha new", ExpectedVersion::Match(1)),
        )
        .await;
        rotate(&partition, &root).await;
        both(
            &partition,
            &oracle,
            write("third", "c", "alpha omega", ExpectedVersion::Absent),
        )
        .await;
        let mut delete = write("delete-target", "s", "", ExpectedVersion::Match(1));
        delete.document = None;
        both(&partition, &oracle, delete).await;
        assert!(partition.get(&unicode_id).await.unwrap().is_some());
        for mode in [
            SearchMode::Lexical,
            SearchMode::Vector {
                similarity_threshold: None,
                ann_mode: crate::vector_similarity::AnnMode::All,
            },
            SearchMode::Hybrid {
                similarity_threshold: None,
                ann_mode: crate::vector_similarity::AnnMode::All,
                rrf: Default::default(),
            },
        ] {
            let actual = query(&partition, mode.clone()).await;
            let expected = query(&oracle, mode).await;
            let hits = |result: RecordSearch| {
                result
                    .hits
                    .into_iter()
                    .map(|hit| (hit.record.record_id.clone(), hit.record.version, hit.score))
                    .collect::<Vec<_>>()
            };
            assert_eq!(hits(actual), hits(expected));
        }
        assert_eq!(
            partition.statistics().await.unwrap().active_records,
            oracle.statistics().await.unwrap().active_records
        );
        assert_eq!(
            partition.statistics().await.unwrap().physical_versions,
            oracle.statistics().await.unwrap().physical_versions
        );
        partition.finish_service_shutdown().await.unwrap();
        oracle.finish_service_shutdown().await.unwrap();
        drop(partition);
        drop(oracle);
        std::fs::remove_dir_all(root).unwrap();
        std::fs::remove_dir_all(reference).unwrap();
    }
}

#[path = "view_merge.rs"]
mod merge;
pub(super) use merge::MergeSources;
