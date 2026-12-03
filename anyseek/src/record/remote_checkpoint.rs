//! Object-first export of an existing authenticated anchor. The descriptor maps
//! immutable local files to bounded object chunks; it contains no payload copies.
//! SQLite alone selects the descriptor. Old graphs remain immutable for backups.
use super::*;
use crate::storage::{authority::ObjectRef, object_keys};
use sha2::{Digest, Sha256};
use std::io::{Read, Write};

#[derive(Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct Checkpoint {
    format: u32,
    partition_id: String,
    seq: u64,
    anchor: anchor::Reference,
    files: Vec<File>,
}
#[derive(Serialize, Deserialize, PartialEq, Eq)]
#[serde(deny_unknown_fields)]
struct File {
    path: String,
    length: u64,
    sha256: [u8; 32],
    chunks: Vec<ObjectRef>,
}
/// Index-only roots bind a complete recovery checkpoint and a certified WAL cut.
/// They never contain a second copy of State or truncate the recovery log.
#[derive(Serialize,Deserialize)]
#[serde(deny_unknown_fields)]
struct IndexOnly {
    format:u32,partition_id:String,checkpoint:ObjectRef,checkpoint_seq:u64,
    indexed_seq:u64,wal_tip:Option<ObjectRef>,state_sha:[u8;32],config_sha:[u8;32],
    packages:Vec<segment::Package>,statistics:Vec<crate::active::ActiveStatistics>,files:Vec<File>,
}
struct Selected {
    checkpoint:Checkpoint,index:Option<IndexOnly>,
    #[cfg(test)]
    checkpoint_ref:ObjectRef,
    _metadata:Vec<crate::storage::build_budget::MemoryLease>,
}
fn safe_path(root: &Path, relative: &str) -> Result<PathBuf, RecordError> {
    let parts = relative.split('/').collect::<Vec<_>>();
    let first = parts
        .first()
        .ok_or_else(|| storage("empty checkpoint path"))?;
    let identity = first
        .strip_prefix("anchor-")
        .or_else(|| first.strip_prefix("segment-"))
        .or_else(|| first.strip_prefix("payload-"));
    if !identity.is_some_and(|id| id.len() == 32 && id.bytes().all(|b| b.is_ascii_hexdigit()))
        || parts
            .iter()
            .any(|s| s.is_empty() || *s == "." || *s == ".." || s.contains('\\') || s.contains(':'))
        || parts.len() > 6
    {
        return Err(storage("invalid checkpoint path"));
    }
    let mut path = root.to_path_buf();
    for component in parts {
        path.push(component);
        if let Ok(meta) = std::fs::symlink_metadata(&path) {
            if meta.file_type().is_symlink() {
                return Err(storage("checkpoint symlink rejected"));
            }
        }
    }
    Ok(path)
}
// Reject an undersized object-count budget before uploading any part of a
// certified closure. Native packages have more files than the former format.
fn admit_checkpoint_chunks(files: &[(String, u64, [u8; 32])], object_bytes: usize, limit: usize) -> Result<(), RecordError> {
    if object_bytes == 0 { return Err(storage("zero checkpoint object budget")); }
    let required = files.iter().try_fold(0u64, |count, (_, length, _)| {
        count.checked_add(length.div_ceil(object_bytes as u64))
            .ok_or_else(|| storage("checkpoint chunk count overflow"))
    })?;
    if required > limit as u64 {
        return Err(storage(format!("checkpoint chunk budget exceeded: requires {required}, limit {limit}")));
    }
    Ok(())
}

// One admission rule for publication, fresh verification and cold recovery.
// The lease owns the temporary inventory; descriptors retain their own leases.
fn combined_files<'a>(root:&Path,base:&'a [File],index:&'a [File],budget:u64,chunk_limit:usize)
    ->Result<(BTreeMap<&'a str,&'a File>,crate::storage::build_budget::MemoryLease),RecordError> {
    if base.len()>10000 || index.len()>10000 {return Err(storage("file count exceeded"));}
    let count=base.len().checked_add(index.len()).ok_or_else(||storage("file count overflow"))?;
    let lease=crate::storage::build_budget::reserve_memory((count as u64).checked_mul(256).ok_or_else(||storage("inventory budget overflow"))?).map_err(|_|RecordError::Busy)?;
    let mut files=BTreeMap::new();
    for list in [base,index] {
        let mut seen=std::collections::BTreeSet::new();
        for file in list {
            if !seen.insert(file.path.as_str()) {return Err(storage("duplicate descriptor file"));}
            if let Some(old)=files.insert(file.path.as_str(),file) {
                if old!=file {return Err(storage("conflicting index/checkpoint file"));}
            }
        }
    }
    let max=budget.checked_mul(64).and_then(|n|n.checked_add(32*1024*1024)).ok_or_else(||storage("closure byte budget overflow"))?;
    let mut bytes=0u64;let mut chunks=0usize;
    for file in files.values() {
        safe_path(root,&file.path)?;
        bytes=bytes.checked_add(file.length).ok_or_else(||storage("closure bytes overflow"))?;
        chunks=chunks.checked_add(file.chunks.len()).ok_or_else(||storage("closure chunks overflow"))?;
        if bytes>max || chunks>chunk_limit {return Err(RecordError::Rejected("combined checkpoint/index closure exceeds recovery budget".into()));}
        if file.chunks.iter().try_fold(0u64,|n,r|n.checked_add(r.length))!=Some(file.length) {
            return Err(storage("checkpoint file/chunk length mismatch"));
        }
    }
    Ok((files,lease))
}

impl RemotePersistence {
    async fn selected(&self,head:&crate::storage::authority::PartitionHead,fresh:bool)->Result<Selected,RecordError> {
        Self::selected_from(&self.store,&self.partition_id,head,fresh).await
    }
    async fn selected_from(source:&crate::storage::s3_compatible::S3CompatibleStore,partition_id:&str,
        head:&crate::storage::authority::PartitionHead,fresh:bool)->Result<Selected,RecordError> {
        #[derive(Deserialize)] struct Header{format:u32}
        let store=if fresh {source.uncached()}else{source.clone()};
        let selected=head.manifest.as_ref().ok_or(RecordError::RecoveryRequired)?;
        let bytes=store.get_verified(selected).await.map_err(remote_read_error)?;
        let charge=|n:usize|->Result<crate::storage::build_budget::MemoryLease,RecordError>{
            crate::storage::build_budget::reserve_memory((n as u64).checked_mul(32).ok_or_else(||storage("descriptor metadata overflow"))?).map_err(|_|RecordError::Busy)
        };
        let mut leases=vec![charge(bytes.len())?];
        let format:Header=serde_json::from_slice(&bytes).map_err(storage)?;
        let (checkpoint,_checkpoint_ref,index)=match format.format {
            1=>(serde_json::from_slice::<Checkpoint>(&bytes).map_err(storage)?,selected.clone(),None),
            2=>{
                let index:IndexOnly=serde_json::from_slice(&bytes).map_err(storage)?;
                if index.partition_id!=partition_id || index.checkpoint_seq!=head.log_base_seq
                    || index.indexed_seq!=head.indexed_seq || index.indexed_seq<index.checkpoint_seq
                    || index.indexed_seq>head.committed_seq || index.packages.is_empty()
                    || index.statistics.len()!=index.packages.len()
                    || index.files.len()>10000 {return Err(storage("invalid index-only identity or watermarks"));}
                let base=store.get_verified(&index.checkpoint).await.map_err(remote_read_error)?;
                leases.push(charge(base.len())?);
                let checkpoint:Checkpoint=serde_json::from_slice(&base).map_err(storage)?;
                let reference=index.checkpoint.clone();
                (checkpoint,reference,Some(index))
            },
            _=>return Err(storage("unsupported remote descriptor format")),
        };
        if checkpoint.format!=1 || checkpoint.partition_id!=partition_id
            || checkpoint.seq!=head.log_base_seq || (index.is_none() && checkpoint.seq!=head.indexed_seq) {
            return Err(storage("invalid selected recovery checkpoint"));
        }
        Ok(Selected{checkpoint,index,_metadata:leases,
            #[cfg(test)] checkpoint_ref:_checkpoint_ref,
        })
    }
    async fn verify_index_cut(&self,root:&Path,index:&mut IndexOnly,
        head:&crate::storage::authority::PartitionHead,committed_tip:Option<ObjectRef>,
        config:&RecordConfig,base:&State)->Result<(),RecordError> {
        if index.config_sha!=checkpoint_codec::json_digest(config)? || base.seq!=index.checkpoint_seq
            || committed_tip!=index.wal_tip {
            return Err(storage("index-only cut/config binding mismatch"));
        }
        let mut expected=BTreeMap::new();let mut ids=std::collections::BTreeSet::new();
        for package in &index.packages {
            if !ids.insert(&package.id) {return Err(storage("duplicate index package"));}
            for file in &package.files {
                if expected.insert(format!("segment-{}/{}",package.id,file.path),(file.bytes,file.sha256)).is_some() {
                    return Err(storage("duplicate index package file"));
                }
            }
        }
        let mut paths=std::collections::BTreeSet::new();
        if expected.len()!=index.files.len() || index.files.iter().any(|f|!paths.insert(&f.path) || expected.get(&f.path)!=Some(&(f.length,f.sha256))) {
            return Err(storage("index-only file closure mismatch"));
        }
        let mut cut=head.clone();cut.committed_seq=index.indexed_seq;cut.indexed_seq=index.checkpoint_seq;cut.wal_tip=index.wal_tip.clone();
        let tail=crate::storage::object_log::load_committed_entries_after(&self.store.uncached(),&cut,index.checkpoint_seq,self.max_tail_blocks,self.max_tail_bytes).await.map_err(storage)?;
        let mut state=base.try_clone()?;
        for entry in tail {
            if <[u8;32]>::from(Sha256::digest(&entry.payload))!=entry.request_sha256 {return Err(storage("index-only WAL digest mismatch"));}
            let _decode=crate::storage::build_budget::reserve_memory((entry.payload.len() as u64).checked_mul(32).ok_or_else(||storage("index replay decode overflow"))?).map_err(storage)?;
            let state_bytes = state.admit_replay_frame(entry.payload.len())?;
            match serde_json::from_slice::<Entry>(&entry.payload).map_err(storage)? {
                Entry::Applied(op)=>apply(&mut state,&op)?,
                Entry::GroupApplied(d)=>group_plan::apply(&mut state,d,state_bytes)?,
                Entry::GroupWithdrawal(d)=>group_plan::apply_withdrawal(&mut state,d,state_bytes)?,
                Entry::Expired(event)=>temporal::apply(&mut state,&event)?,
                _=>return Err(storage("unexpected authority or same-sequence event in index suffix")),
            }
        }
        validate_restored_state(config,&state)?;
        if state.seq!=index.indexed_seq || checkpoint_codec::json_digest(&state)?!=index.state_sha {
            return Err(storage("index-only replay State mismatch"));
        }
        anchor::Reference::verify_derived_parts(root,config,&state,&index.packages,std::mem::take(&mut index.statistics)).await
    }

    pub(super) async fn tail_needs_checkpoint(&self,seq:u64,operation_id:&str,payload:&[u8])->Result<bool,RecordError> {
        self.batch_tail_needs_checkpoint(&[(seq,operation_id.to_owned(),payload)]).await
    }
    pub(super) async fn batch_tail_needs_checkpoint(&self,entries:&[(u64,String,&[u8])])->Result<bool,RecordError> {
        let seq=entries.first().ok_or_else(||storage("empty remote batch"))?.0;
        #[derive(Serialize)]
        struct Entry<'a>{seq:u64,operation_id:&'a str,request_sha256:[u8;32],payload:&'a [u8]}
        #[derive(Serialize)]
        struct Block<'a>{partition_id:&'a str,first_seq:u64,last_seq:u64,previous:Option<&'a ObjectRef>,entries:Vec<Entry<'a>>}
        let authority=self.authority.lock().await;
        let head=authority.read_head(&self.partition_id).map_err(storage)?.ok_or(RecordError::RecoveryRequired)?;
        if head.owner_epoch!=self.owner_epoch || head.committed_seq.checked_add(1)!=Some(seq) {return Err(RecordError::RecoveryRequired);}
        let mut block=Block{partition_id:&self.partition_id,first_seq:seq,last_seq:entries.last().unwrap().0,previous:head.wal_tip.as_ref(),entries:entries.iter().map(|(seq,operation_id,payload)|Entry{seq:*seq,operation_id,request_sha256:Sha256::digest(payload).into(),payload}).collect()};
        let bytes=checkpoint_codec::json_length(&block)? as u64;
        let (count,total)=authority.retained_tail_size(&head).map_err(storage)?;
        if bytes<=self.max_object_bytes as u64 && count<self.max_tail_blocks as u64
            && total.checked_add(bytes).is_some_and(|n|n<=self.max_tail_bytes as u64) {return Ok(false);}
        block.previous=None;
        let fresh=checkpoint_codec::json_length(&block)?;
        if self.max_tail_blocks==0 || fresh>self.max_object_bytes || fresh>self.max_tail_bytes {
            return Err(RecordError::Rejected("remote WAL entry exceeds recovery budget".into()));
        }
        Ok(true)
    }
    /// Authenticate the existing remote authority without advancing its recovery
    /// baseline. Local pending packages are derived caches, never remote authority.
    pub(super) async fn verify_seal_inputs(&self, reference:Option<&anchor::Reference>, seq:u64,
        journal:&mut PartitionJournal, authority_budget:u64)->Result<(),RecordError> {
        let authority=self.authority.lock().await;
        let head=authority.read_head(&self.partition_id).map_err(storage)?.ok_or(RecordError::RecoveryRequired)?;
        if head.owner_epoch!=self.owner_epoch || head.committed_seq!=seq {
            return Err(RecordError::RecoveryRequired);
        }
        let store=self.store.uncached();
        let bootstrap = if head.manifest.is_none() {
            if reference.is_some(){return Err(RecordError::RecoveryRequired);}
            Some(store.get_verified(head.bootstrap.as_ref().ok_or(RecordError::RecoveryRequired)?).await.map_err(remote_read_error)?)
        } else {None};
        if head.manifest.is_some() {
        let selected=self.selected(&head,true).await?;
        let checkpoint=&selected.checkpoint;
        if checkpoint_codec::json_digest(&checkpoint.anchor)?!=checkpoint_codec::json_digest(reference.ok_or(RecordError::RecoveryRequired)?)? {
            return Err(storage("remote seal authority mismatch"));
        }
        // Fresh backend reads preserve the publication-time corruption check.
        // No mtime, cached bytes or registered digest substitutes for this check.
        let (files,_inventory)=combined_files(journal.root(),&checkpoint.files,selected.index.as_ref().map_or(&[],|i|i.files.as_slice()),authority_budget,self.max_tail_blocks)?;
        let mut chunks=0usize;let mut total=0usize;
        let max_total=authority_budget.checked_mul(64).and_then(|n|n.checked_add(32*1024*1024)).ok_or_else(||storage("remote seal budget overflow"))?;
        if checkpoint.files.len()>10_000 {return Err(storage("remote seal file count"));}
        for file in files.values() {
            let mut hash=Sha256::new();let mut length=0u64;
            for chunk in &file.chunks {
                chunks=chunks.checked_add(1).filter(|n|*n<=self.max_tail_blocks).ok_or_else(||storage("remote seal chunk budget"))?;
                let bytes=store.get_verified(chunk).await.map_err(remote_read_error)?;
                total=total.checked_add(bytes.len()).filter(|n|*n as u64<=max_total).ok_or_else(||storage("remote seal bytes overflow"))?;
                length=length.checked_add(bytes.len() as u64).ok_or_else(||storage("remote seal file overflow"))?;
                hash.update(&bytes);
            }
            let digest:[u8;32]=hash.finalize().into();
            if length!=file.length || digest!=file.sha256 {return Err(storage("remote seal file checksum"));}
        }
        }
        let entries=crate::storage::object_log::load_committed_entries_after(&store,&head,head.log_base_seq,self.max_tail_blocks,self.max_tail_bytes).await.map_err(|e|match e {crate::storage::object_log::TailError::ObjectStore(e)=>remote_read_error(e),other=>storage(other)})?;
        let mut index=0usize;let mut first=true;
        journal.visit_committed(|bytes| {
            if first {first=false;
                if bootstrap.as_ref().is_some_and(|initial|initial.as_ref()!=bytes){return Err(std::io::Error::other("remote/local bootstrap differs"));}
                return Ok(());}
            let Some(entry)=entries.get(index) else{return Err(std::io::Error::other("local suffix exceeds remote authority"));};
            if entry.payload!=bytes || entry.request_sha256!=<[u8;32]>::from(Sha256::digest(bytes)) {
                return Err(std::io::Error::other("remote/local suffix differs"));
            }
            index+=1;Ok(())
        }).map_err(storage)?;
        if first || index!=entries.len(){return Err(storage("local suffix omits remote commits"));}
        // Other SQLite connections may race while object reads await. Bind the
        // exact head version, including same-sequence maintenance and owner epoch.
        let after=authority.read_head(&self.partition_id).map_err(storage)?.ok_or(RecordError::RecoveryRequired)?;
        if after!=head {return Err(RecordError::RecoveryRequired);}
        Ok(())
    }
    async fn upload_files(&self,authority:&mut crate::storage::sqlite_authority::SqliteAuthority,
        root:&Path,closure:Vec<(String,u64,[u8;32])>,authority_budget:u64,prior:&[&File])
        ->Result<(Vec<File>,crate::storage::build_budget::MemoryLease),RecordError> {
        admit_checkpoint_chunks(&closure,self.max_object_bytes,self.max_tail_blocks)?;
        let metadata=closure.iter().try_fold(0u64,|sum,(path,length,_)| {
            let chunks=length.div_ceil(self.max_object_bytes as u64);
            sum.checked_add(path.len() as u64).and_then(|n|n.checked_add(256))
                .and_then(|n|chunks.checked_mul(512).and_then(|c|n.checked_add(c)))
                .ok_or_else(||storage("upload inventory size overflow"))
        })?.checked_mul(32).ok_or_else(||storage("upload inventory charge overflow"))?;
        let lease=crate::storage::build_budget::reserve_memory(metadata).map_err(|_|RecordError::Busy)?;
        let attempt=rand::random::<u128>();
        let mut files = Vec::new();
        let mut total = 0u64;
        let mut chunk_count = 0usize;
        admit_checkpoint_chunks(&closure, self.max_object_bytes, self.max_tail_blocks)?;
        for (path, length, sha256) in closure {
            total = total
                .checked_add(length)
                .filter(|n| {
                    *n <= authority_budget
                        .saturating_mul(64)
                        .saturating_add(32 * 1024 * 1024)
                })
                .ok_or_else(|| storage("checkpoint upload budget exceeded"))?;
            let target = safe_path(root, &path)?;
            let mut input = std::fs::File::open(target).map_err(storage)?;
            let mut chunks = Vec::new();
            let mut hash = Sha256::new();
            let mut actual = 0u64;
            loop {
                let _buffer = crate::resources::io_scope(crate::resources::Lane::Background)
                    .bytes((self.max_object_bytes as u64).min(length.saturating_sub(actual)).saturating_mul(2))
                    .map_err(|_| RecordError::Busy)?;
                let mut bytes = Vec::new();
                {
                    let _io = crate::resources::io_scope(crate::resources::Lane::Background).io().map_err(|_|RecordError::Busy)?;
                    (&mut input)
                        .take(self.max_object_bytes as u64)
                        .read_to_end(&mut bytes)
                        .map_err(storage)?;
                }
                if bytes.is_empty() {
                    break;
                }
                hash.update(&bytes);
                actual = actual
                    .checked_add(bytes.len() as u64)
                    .ok_or_else(|| storage("checkpoint length overflow"))?;
                if actual > length {
                    return Err(storage("checkpoint file grew during export"));
                }
                let digest = Sha256::digest(&bytes)
                    .iter()
                    .map(|b| format!("{b:02x}"))
                    .collect::<String>();
                let reference=prior.iter().find(|f|f.path==path && f.length==length && f.sha256==sha256)
                    .and_then(|f|f.chunks.get(chunks.len()));
                let object=if let Some(reference)=reference {
                    if reference.length!=bytes.len() as u64 || reference.sha256!=<[u8;32]>::from(Sha256::digest(&bytes)) {
                        return Err(storage("reused chunk boundary mismatch"));
                    }
                    let verified=self.store.uncached().get_verified(reference).await.map_err(remote_read_error)?;
                    if verified!=bytes {return Err(storage("reused chunk content mismatch"));}
                    reference.clone()
                } else {
                    // Unselected failed attempts may be retired by GC. A fresh
                    // attempt never tries to resurrect their immutable keys.
                    let key=object_keys::key(&self.partition_id, object_keys::file_category(&path), &format!("{attempt:032x}/{}/{:08}-{digest}",path,chunks.len()));
                    self.store.put_and_register(authority,&key,&bytes,unix_time_ms_i64()).await.map_err(storage)?
                };
                chunks.push(object);
                chunk_count=chunk_count.checked_add(1).ok_or_else(||storage("checkpoint chunk count overflow"))?;
                if chunk_count > self.max_tail_blocks {
                    return Err(storage("checkpoint chunk budget exceeded"));
                }
            }
            let actual_hash: [u8; 32] = hash.finalize().into();
            if actual != length || actual_hash != sha256 {
                return Err(storage("checkpoint export checksum mismatch"));
            }
            files.push(File {
                path,
                length,
                sha256,
                chunks,
            });
        }
        Ok((files,lease))
    }

    // Build persisted index-only fixtures; production only reads this format.
    #[cfg(test)]
    pub(super) async fn publish_derived_index(&mut self,root:&Path,config:&RecordConfig,state:&State,
        packages:Vec<segment::Package>,statistics:Vec<crate::active::ActiveStatistics>)->Result<(),RecordError> {
        let mut authority=self.authority.lock().await;
        let head=authority.read_head(&self.partition_id).map_err(storage)?.ok_or(RecordError::RecoveryRequired)?;
        if head.owner_epoch!=self.owner_epoch || head.committed_seq!=state.seq {return Err(RecordError::RecoveryRequired);}
        let selected=self.selected(&head,true).await?;
        anchor::Reference::verify_derived_parts(root,config,state,&packages,statistics.clone()).await?;
        let count=packages.iter().try_fold(0usize,|n,p|n.checked_add(p.files.len()).ok_or_else(||storage("index file count overflow")))?;
        let _paths=crate::storage::build_budget::reserve_memory((count as u64).checked_mul(512*32).ok_or_else(||storage("index path budget overflow"))?).map_err(|_|RecordError::Busy)?;
        let closure=packages.iter().flat_map(|p|p.files.iter().map(move|f|(format!("segment-{}/{}",p.id,f.path),f.bytes,f.sha256))).collect();
        let prior=selected.index.iter().flat_map(|i|i.files.iter()).chain(selected.checkpoint.files.iter()).collect::<Vec<_>>();
        let (files,_export)=self.upload_files(&mut authority,root,closure,config.max_journal_bytes,&prior).await?;
        let (_joint,_joint_lease)=combined_files(root,&selected.checkpoint.files,&files,config.max_journal_bytes,self.max_tail_blocks)?;
        drop(_joint);
        let index=IndexOnly{format:2,partition_id:self.partition_id.clone(),checkpoint:selected.checkpoint_ref,
            checkpoint_seq:head.log_base_seq,indexed_seq:state.seq,wal_tip:head.wal_tip.clone(),
            state_sha:checkpoint_codec::json_digest(state)?,config_sha:checkpoint_codec::json_digest(config)?,packages,statistics,files};
        let length=checkpoint_codec::json_length(&index)?;
        if length>self.max_object_bytes {return Err(RecordError::Rejected("index-only descriptor exceeds object budget".into()));}
        let _encoded=crate::storage::build_budget::reserve_memory((length as u64).checked_mul(2).ok_or_else(||storage("index descriptor overflow"))?).map_err(|_|RecordError::Busy)?;
        let bytes=serde_json::to_vec(&index).map_err(storage)?;
        let key=object_keys::key(&self.partition_id, "manifests", &format!("index-{:032x}",rand::random::<u128>()));
        let object=self.store.put_and_register(&mut authority,&key,&bytes,unix_time_ms_i64()).await.map_err(storage)?;
        authority.register_object_edge(&object,&index.checkpoint).map_err(storage)?;
        if let Some(tip)=&index.wal_tip {authority.register_object_edge(&object,tip).map_err(storage)?;}
        for file in &index.files {for child in &file.chunks {authority.register_object_edge(&object,child).map_err(storage)?;}}
        #[cfg(test)] if root.join(".test-index-only-before-cas").exists(){return Err(storage("injected index-only rejection before CAS"));}
        let selected=authority.publish_index(&self.partition_id,head.head_version,self.owner_epoch,state.seq,object)
            .map_err(|e|RecordError::OutcomeUnknown(e.to_string()))?.ok_or(RecordError::RecoveryRequired)?;
        if selected.log_base_seq!=head.log_base_seq || selected.wal_tip!=head.wal_tip || selected.log_anchor!=head.log_anchor {
            return Err(RecordError::RecoveryRequired);
        }
        #[cfg(test)] if root.join(".test-index-only-after-cas").exists(){return Err(RecordError::OutcomeUnknown("injected index-only response loss".into()));}
        Ok(())
    }

    pub(super) async fn publish_anchor(
        &mut self,
        root: &Path,
        reference: &anchor::Reference,
        payloads: &crate::storage::payload_pool::Closure,
        seq: u64,
        authority_budget: u64,
        restoring: bool,
    ) -> Result<(), RecordError> {
        let mut authority = self.authority.lock().await;
        let head = authority
            .read_head(&self.partition_id)
            .map_err(storage)?
            .ok_or(RecordError::RecoveryRequired)?;
        if head.owner_epoch != self.owner_epoch || (!restoring && head.committed_seq != seq) {
            return Err(RecordError::RecoveryRequired);
        }
        let closure=reference.remote_files(payloads)?;
        let selected=if head.manifest.is_some(){Some(self.selected(&head,true).await?)}else{None};
        let prior=selected.iter().flat_map(|s|s.index.iter().flat_map(|i|i.files.iter()).chain(s.checkpoint.files.iter())).collect::<Vec<_>>();
        let (files,_export_metadata)=self.upload_files(&mut authority,root,closure,authority_budget,&prior).await?;
        let checkpoint = Checkpoint {
            format: 1,
            partition_id: self.partition_id.clone(),
            seq,
            anchor: reference.clone(),
            files,
        };
        let bytes = serde_json::to_vec(&checkpoint).map_err(storage)?;
        let key = object_keys::key(&self.partition_id, "manifests", &reference.identity());
        let manifest = self
            .store
            .put_and_register(&mut authority, &key, &bytes, unix_time_ms_i64())
            .await
            .map_err(storage)?;
        for file in &checkpoint.files {
            for child in &file.chunks {
                authority
                    .register_object_edge(&manifest, child)
                    .map_err(storage)?;
            }
        }
        #[cfg(test)]
        if root.join(".test-remote-before-checkpoint").exists() {
            return Err(storage("injected before remote checkpoint publication"));
        }
        #[cfg(feature = "fault-injection")]
        let fault_partition = std::env::var("ANYSEEK_REMOTE_CHECKPOINT_PARTITION")
            .map(|id| id == self.partition_id).unwrap_or(true);
        #[cfg(feature = "fault-injection")]
        if fault_partition && std::env::var("ANYSEEK_REMOTE_CHECKPOINT_FAULT").as_deref() == Ok("before_publish") {
            std::process::exit(91);
        }
        // This CAS also certifies same-sequence maintenance such as history trimming.
        // Never discard predecessor edges: retained backups still traverse them.
        let published = if restoring {
            authority.publish_restored_checkpoint(
                &self.partition_id,
                head.head_version,
                self.owner_epoch,
                seq,
                manifest,
            )
        } else {
            authority.publish_checkpoint(
                &self.partition_id,
                head.head_version,
                self.owner_epoch,
                seq,
                manifest,
            )
        };
        published
            .map_err(storage)?
            .ok_or(RecordError::RecoveryRequired)?;
        #[cfg(feature = "fault-injection")]
        if fault_partition && std::env::var("ANYSEEK_REMOTE_CHECKPOINT_FAULT").as_deref() == Ok("after_publish") {
            std::process::exit(91);
        }
        #[cfg(test)]
        if root.join(".test-remote-after-checkpoint").exists() {
            return Err(RecordError::DurablePending(seq));
        }
        Ok(())
    }

    /// Materialize only the authority-selected checkpoint. Called with the local
    /// journal owner lock held and without mapped index handles. An interrupted
    /// download leaves private temp files, never a selected partial anchor.
    pub(super) async fn materialize_checkpoint(
        &mut self,
        root: &Path,
        budget: u64,
    ) -> Result<Option<Vec<u8>>, RecordError> {
        let authority = self.authority.lock().await;
        let head = authority
            .read_head(&self.partition_id)
            .map_err(storage)?
            .ok_or(RecordError::RecoveryRequired)?;
        if head.owner_epoch != self.owner_epoch {
            return Err(RecordError::RecoveryRequired);
        }
        if head.manifest.is_none(){return Ok(None);}
        let mut selected=self.selected(&head,false).await?;
        let checkpoint=&selected.checkpoint;
        let (files,_inventory)=combined_files(root,&checkpoint.files,selected.index.as_ref().map_or(&[],|i|i.files.as_slice()),budget,self.max_tail_blocks)?;
        for file in files.values() {
            let target = safe_path(root, &file.path)?;
            std::fs::create_dir_all(
                target
                    .parent()
                    .ok_or_else(|| storage("checkpoint parent missing"))?,
            )
            .map_err(storage)?;
            let temporary = root.join(format!(".remote-download-{:032x}", rand::random::<u128>()));
            let result = async {
                let mut output = std::fs::OpenOptions::new()
                    .create_new(true)
                    .write(true)
                    .open(&temporary)
                    .map_err(storage)?;
                let mut hash = Sha256::new();
                for chunk in &file.chunks {
                    let bytes = self.store.get_verified(chunk).await.map_err(storage)?;
                    hash.update(&bytes);
                    output.write_all(&bytes).map_err(storage)?;
                }
                let actual: [u8; 32] = hash.finalize().into();
                if actual != file.sha256 {
                    return Err(storage("checkpoint download checksum mismatch"));
                }
                output.sync_all().map_err(storage)?;
                drop(output);
                // Local files are discardable cache. The owner lock excludes readers.
                if target.exists() {
                    std::fs::remove_file(&target).map_err(storage)?;
                }
                std::fs::rename(&temporary, &target).map_err(storage)
            }
            .await;
            if result.is_err() {
                let _ = std::fs::remove_file(&temporary);
            }
            result?;
        }
        // Verify the complete existing anchor/index closure before publishing even
        // the rebuildable local certificate. This uses the normal Segment readers.
        let loaded = checkpoint.anchor.load(root, budget).await?;
        if loaded.state.seq != checkpoint.seq {
            return Err(storage("checkpoint state sequence mismatch"));
        }
        drop(files);
        if let Some(index)=selected.index.as_mut() {
            let committed_tip=authority.committed_wal_at(&self.partition_id,index.indexed_seq).map_err(storage)?;
            self.verify_index_cut(root,index,&head,committed_tip,&loaded.config,&loaded.state).await?;
        }
        let payload=encode_entry(&Entry::Anchor(checkpoint.anchor.clone()))?;
        drop(loaded);
        let after=authority.read_head(&self.partition_id).map_err(storage)?.ok_or(RecordError::RecoveryRequired)?;
        if after!=head {return Err(RecordError::RecoveryRequired);}
        Ok(Some(payload))
    }

    /// Only this single owner invokes GC under the partition guard, after all
    /// uploads/builds have completed. Persistent pins protect external consumers.
    pub(super) async fn collect_objects(&mut self) -> Result<usize, RecordError> {
        let mut authority = self.authority.lock().await;
        let head = authority
            .read_head(&self.partition_id)
            .map_err(storage)?
            .ok_or(RecordError::RecoveryRequired)?;
        if head.owner_epoch != self.owner_epoch {
            return Err(RecordError::RecoveryRequired);
        }
        for object in authority.unreferenced_objects().map_err(storage)?.into_iter().filter(|o|object_keys::owns(&self.partition_id, &o.key)) {
            authority
                .retire_object(&object.key, head.head_version, unix_time_ms_i64())
                .map_err(storage)?;
        }
        let objects:Vec<_> = authority
            .collectible_objects(unix_time_ms_i64())
            .map_err(storage)?.into_iter().filter(|o|object_keys::owns(&self.partition_id, &o.key)).collect();
        for object in &objects {
            self.store
                .delete_retired(&mut authority, &object.key, unix_time_ms_i64())
                .await
                .map_err(storage)?;
        }
        // Tombstones are retried too: an ambiguous old PUT may arrive after a
        // prior DELETE. It can never be registered or published again.
        Ok(objects.len())
    }
}

impl RecordPartition {
    /// Restore into a distinct partition identity. Borrowing another authority's object
    /// graph would let either GC delete the other owner's live data; instead copy
    /// verified canonical files and publish a new complete checkpoint before use.
    pub(super) async fn restore_s3_with_remote(
        path: &Path,
        config: RecordConfig,
        mut target: RemotePersistence,
        bundle_json: &str,
        max_snapshot_bytes: usize,
        max_objects: usize,
        max_total_object_bytes: usize,
    ) -> Result<Self, RecordError> {
        use crate::storage::{s3_compatible::BackupBundle, sqlite_authority::SqliteAuthority};
        let bundle: BackupBundle = serde_json::from_str(bundle_json).map_err(storage)?;
        target
            .authority
            .lock()
            .await
            .bind_restore(&target.partition_id,bundle.descriptor_ref.sha256)
            .map_err(storage)?;
        let existing = target
            .authority
            .lock()
            .await
            .read_head(&target.partition_id)
            .map_err(storage)?;
        if existing.as_ref().is_some_and(|h| h.manifest.is_some()) {
            return Self::open_s3_with_remote(path, config.max_journal_bytes, target).await;
        }
        // Use a disposable import authority for closure validation/replay only.
        // It never runs GC, advances the source head, or serves requests.
        let source_path = target
            .authority
            .lock()
            .await
            .database_path()
            .with_extension("restore-source.sqlite");
        let mut source_db = SqliteAuthority::open(&source_path, std::time::Duration::from_secs(5))
            .map_err(storage)?;
        let snapshot = target
            .store
            .restore_backup_bundle(
                &mut source_db,
                &bundle.descriptor_ref,
                max_snapshot_bytes,
                max_objects,
                max_total_object_bytes,
            )
            .await
            .map_err(storage)?;
        if snapshot.heads.len() != 1 {
            return Err(storage("collection restore requires one partition"));
        }
        let source_id = snapshot.heads[0].partition_id.clone();
        if source_id == target.partition_id {
            return Err(RecordError::Rejected(
                "restore requires a distinct partition identity".into(),
            ));
        }
        let source = RemotePersistence {
            store: target.store.clone(),
            authority: Mutex::new(source_db),
            partition_id: source_id,
            owner_epoch: snapshot.heads[0].owner_epoch,
            max_tail_blocks: target.max_tail_blocks,
            max_tail_bytes: target.max_tail_bytes,
            max_object_bytes: target.max_object_bytes,
            _owner: None,
        };
        if path.exists() {
            let mut cache = PartitionJournal::open(path, config.max_journal_bytes)
                .map_err(storage)?
                .0;
            let bootstrap = source
                .store
                .get_verified(
                    snapshot.heads[0]
                        .bootstrap
                        .as_ref()
                        .ok_or(RecordError::RecoveryRequired)?,
                )
                .await
                .map_err(storage)?;
            cache.checkpoint(&bootstrap).map_err(creation_error)?;
        }
        let recovered = Self::open_s3_with_remote(path, config.max_journal_bytes, source).await?;
        {
            let mut inner = recovered.inner.lock().await;
            // Drop the disposable source adapter BEFORE producing any maintenance.
            // All data/receipt identities survive; old deletion history is untrusted.
            inner.remote = None;
            let mut next = inner.state.try_clone()?;
            next.independent_snapshot = true;
            next.history.scope = Sha256::digest(format!("restore:{}", target.partition_id))
                .iter()
                .take(16)
                .map(|b| format!("{b:02x}"))
                .collect();
            inner.publish_anchor_state(next, false).await?;
            let mut initial = State::default();
            initial.lineage = inner.state.lineage.clone();
            initial.history = history::HistoryState {
                scope: inner.state.history.scope.clone(),
                floor: 0,
            };
            let bootstrap = encode_entry(&Entry::Checkpoint {
                config: inner.config.clone(),
                state: initial,
            })?;
            {
                let mut db = target.authority.lock().await;
                if db
                    .read_head(&target.partition_id)
                    .map_err(storage)?
                    .is_none()
                {
                    db.create_partition(&target.partition_id, target.owner_epoch)
                        .map_err(storage)?;
                }
                let h = db
                    .read_head(&target.partition_id)
                    .map_err(storage)?
                    .ok_or(RecordError::RecoveryRequired)?;
                if h.bootstrap.is_none() {
                    target
                        .store
                        .publish_bootstrap(
                            &mut db,
                            &target.partition_id,
                            target.owner_epoch,
                            &bootstrap,
                            unix_time_ms_i64(),
                        )
                        .await
                        .map_err(storage)?;
                }
            }
            target
                .publish_anchor(
                    inner.journal.root(),
                    inner.anchor.as_ref().ok_or(RecordError::RecoveryRequired)?,
                    &inner.payloads,
                    inner.state.seq,
                    inner.config.max_journal_bytes,
                    true,
                )
                .await?;
            inner.remote = Some(target);
            history::validate_state(&inner.state)?;
        }
        for file in [
            &source_path,
            &source_path.with_extension("sqlite-wal"),
            &source_path.with_extension("sqlite-shm"),
        ] {
            let _ = std::fs::remove_file(file);
        }
        // A process can restart at every earlier boundary. The target head is the
        // durable completion receipt; retries never import/rewind it again.
        Ok(recovered)
    }
}

#[cfg(test)]
mod tests {
    #[test]
    fn checkpoint_object_admission_counts_every_native_file_and_partial_chunk() {
        let files = vec![("a".into(), 0, [0; 32]), ("b".into(), 4, [0; 32]), ("c".into(), 5, [0; 32])];
        assert!(super::admit_checkpoint_chunks(&files, 4, 3).is_ok());
        assert!(super::admit_checkpoint_chunks(&files, 4, 2).is_err());
        assert!(super::admit_checkpoint_chunks(&files, 0, 100).is_err());
    }

    use super::super::tests::{config, path, query, write};
    use super::*;
    use crate::storage::{s3_compatible::S3CompatibleStore, sqlite_authority::SqliteAuthority};
    use object_store::memory::InMemory;
    use std::sync::atomic::{AtomicU64, Ordering};
    use std::time::Duration;

    struct Clock(AtomicU64);
    impl temporal::Clock for Clock {
        fn now_ms(&self) -> Result<u64, RecordError> {
            Ok(self.0.load(Ordering::SeqCst))
        }
    }
    fn remote(store: Arc<InMemory>, db: &Path, id: &str) -> RemotePersistence {
        RemotePersistence {
            store: S3CompatibleStore::from_store(store, 1024 * 1024),
            authority: Mutex::new(
                SqliteAuthority::open(db, std::time::Duration::from_secs(1)).unwrap(),
            ),
            partition_id: id.into(),
            owner_epoch: 1,
            max_tail_blocks: 10000,
            max_tail_bytes: 16 * 1024 * 1024,
            max_object_bytes: 1024 * 1024,
            _owner: None,
        }
    }
    async fn source() -> (RecordPartition, Arc<InMemory>, PathBuf, PathBuf, Arc<Clock>) {
        source_config(config()).await
    }
    async fn source_config(settings:RecordConfig) -> (RecordPartition, Arc<InMemory>, PathBuf, PathBuf, Arc<Clock>) {
        source_partition(settings, "source").await
    }
    async fn source_partition(settings:RecordConfig, id:&str) -> (RecordPartition, Arc<InMemory>, PathBuf, PathBuf, Arc<Clock>) {
        let root = path();
        let db = path();
        let store = Arc::new(InMemory::new());
        let p = RecordPartition::create(&root, settings).await.unwrap();
        let remote = remote(store.clone(), &db, id);
        let mut inner = p.inner.lock().await;
        let initial = encode_entry(&Entry::Checkpoint {
            config: inner.config.clone(),
            state: inner.state.clone(),
        })
        .unwrap();
        let mut authority = remote.authority.lock().await;
        authority.create_partition(id, 1).unwrap();
        remote
            .store
            .publish_bootstrap(&mut authority, id, 1, &initial, unix_time_ms_i64())
            .await
            .unwrap();
        drop(authority);
        let clock = Arc::new(Clock(AtomicU64::new(unix_time_ms_i64() as u64)));
        inner.set_clock(clock.clone());
        inner.remote = Some(remote);
        drop(inner);
        (p, store, root, db, clock)
    }
    #[tokio::test]
    async fn write_preflight_authority_mismatch_fences_existing_output() {
        for delivery in [write::IndexDelivery::Synchronous, write::IndexDelivery::Asynchronous] {
            for column in ["owner_epoch", "committed_seq"] {
                let (p, _store, _root, db, _clock) = source().await;
                let seed = write("preflight-seed", "old", "alpha", ExpectedVersion::Absent);
                p.write(seed).await.unwrap();
                let connection = rusqlite::Connection::open(&db).unwrap();
                connection.execute_batch(&format!("UPDATE partition_heads SET {column}={column}+1 WHERE partition_id='source';")).unwrap();
                let request = write("preflight-next", "new", "beta", ExpectedVersion::Absent);
                let failure = p.execute_writes_detailed(&[request], delivery).await.err().unwrap();
                assert!(matches!(failure.error, RecordError::RecoveryRequired));
                assert!(failure.scope.unwrap().persistence_attempted.is_empty());
                assert!(!p.inner.lock().await.healthy, "detected {column} mismatch must fence the owner");
                assert!(p.output_permit().is_err());
            }
        }
    }
    #[cfg(feature="fault-injection")]
    #[tokio::test(flavor="multi_thread",worker_threads=2)]
    async fn backup_joins_materializer_io_without_requiring_healthy_indexes() {
        let scope=Arc::new(crate::resources::Governor::default())
            .admit("backup-io".into(),crate::resources::Lane::Background,0).unwrap();
        scope.clone().run(async {
            let (p,_store,_root,_db,_clock)=source().await;
            let native=p.inner.lock().await.index.test_index().read().await.segments[0].lexical.clone();
            let pause=native.package_path().join(".test-visible-pause");
            std::fs::write(&pause,b"pause").unwrap();
            let request=write("backup-io","a","alpha",ExpectedVersion::Absent);
            let receipt=p.write(request.clone()).await.unwrap();
            tokio::time::timeout(std::time::Duration::from_secs(5),async {
                while !pause.with_extension("started").exists(){tokio::task::yield_now().await;}
            }).await.unwrap();
            let held = crate::resources::saturate_io_for_test(&scope).await;
            std::fs::remove_file(pause).unwrap();
            let backup=p.create_s3_backup("wait-io",100,1024*1024);
            tokio::pin!(backup);
            assert!(tokio::time::timeout(std::time::Duration::from_millis(30),&mut backup).await.is_err(),
                "backup must wait for its materializer while the shared I/O pool is full");
            drop(held);
            let (json,seq,_)=tokio::time::timeout(std::time::Duration::from_secs(10),&mut backup).await.unwrap().unwrap();
            assert_eq!(seq,receipt.seq);
            let bundle:crate::storage::s3_compatible::BackupBundle=serde_json::from_str(&json).unwrap();
            let store=p.inner.lock().await.remote.as_ref().unwrap().store.clone();
            let metadata=store.get_verified(&bundle.descriptor.metadata_snapshot).await.unwrap();
            let snapshot:crate::storage::sqlite_authority::AuthorityBackupSnapshot=serde_json::from_slice(&metadata).unwrap();
            assert_eq!(snapshot.heads[0].committed_seq,receipt.seq);
            p.indexes.fail("disposable index failed after the committed cut");
            let (_,seq,_)=p.create_s3_backup("failed-index",101,1024*1024).await.unwrap();
            assert_eq!(seq,receipt.seq);
            assert!(p.committed_progress().await.index_error.is_some(),"backup does not clear the failure fence");
            assert_eq!(p.operation(&request.operation_id).await.unwrap(),Some(receipt));
            p.finish_service_shutdown().await.unwrap();
        }).await;
    }

    #[tokio::test]
    async fn write_upload_unwind_fences_before_the_next_writer() {
        let (p,_store,root,_db,_clock)=source().await;
        std::fs::write(root.join(".test-write-upload-panic"),b"panic").unwrap();
        let result=p.execute_writes_detailed(&[write("panic-first","r","alpha",ExpectedVersion::Absent)],write::IndexDelivery::Asynchronous).await;
        let failure=result.err().unwrap();
        assert!(matches!(failure.error,RecordError::OutcomeUnknown(_)));
        assert!(failure.scope.unwrap().persistence_attempted.is_empty());
        assert!(!p.inner.lock().await.healthy,"unwind must not leave a live async batch");
        assert!(p.output_permit().is_err());
        std::fs::remove_file(root.join(".test-write-upload-panic")).unwrap();
        assert!(matches!(p.write(write("after-panic","s","beta",ExpectedVersion::Absent)).await,Err(RecordError::RecoveryRequired)));
    }

    async fn wait_write_phase(root:&Path,phase:&str) {
        tokio::time::timeout(Duration::from_secs(5),async {
            while !root.join(format!(".test-write-{phase}-started")).exists(){tokio::time::sleep(Duration::from_millis(5)).await;}
        }).await.unwrap();
    }
    #[tokio::test]
    async fn unlocked_encoding_owner_or_sequence_change_fences_before_persistence() {
        for column in ["owner_epoch", "committed_seq"] {
            let (p,_store,root,db,_clock)=source().await;
            std::fs::write(root.join(".test-write-encode-pause"),b"pause").unwrap();
            let owner=p.clone();
            let task=tokio::spawn(async move {owner.execute_writes_detailed(&[write("stale-encoding","r","alpha",ExpectedVersion::Absent)],write::IndexDelivery::Asynchronous).await});
            wait_write_phase(&root,"encode").await;
            let connection=rusqlite::Connection::open(&db).unwrap();
            connection.execute_batch(&format!("UPDATE partition_heads SET {column}={column}+1 WHERE partition_id='source';")).unwrap();
            std::fs::remove_file(root.join(".test-write-encode-pause")).unwrap();
            let failure=task.await.unwrap().err().unwrap();
            assert!(matches!(failure.error,RecordError::RecoveryRequired));
            assert!(failure.scope.unwrap().persistence_attempted.is_empty());
            assert!(!p.inner.lock().await.healthy);
            assert!(p.output_permit().is_err());
        }
    }
    #[tokio::test]
    async fn unlocked_encoding_preserves_reads_writer_order_checkpoint_and_cancellation() {
        assert_unlocked_preserves_reads_writer_order_checkpoint_and_cancellation("encode", false, false).await;
    }
    #[tokio::test]
    async fn committed_encoding_and_upload_cancellation_preserve_writer_and_cold_replay() {
        for phase in ["encode", "upload"] {
            assert_unlocked_preserves_reads_writer_order_checkpoint_and_cancellation(phase, false, true).await;
        }
    }
    async fn assert_unlocked_preserves_reads_writer_order_checkpoint_and_cancellation(phase:&str, ttl:bool, asynchronous:bool) {
        let (p,_store,root,_db,clock)=source().await;
        let mut seed=write("seed","seed","seed",ExpectedVersion::Absent);
        if ttl { seed.temporal=Some(TemporalMetadata {expire_at_ms:Some(clock.0.load(Ordering::SeqCst)+100),..Default::default()}); }
        let receipt=p.write(seed.clone()).await.unwrap();
        std::fs::write(root.join(format!(".test-write-{phase}-pause")),b"pause").unwrap();
        let first=write("off-lock-a","r","alpha",ExpectedVersion::Absent);
        let owner=p.clone();let request=first.clone();
        let waiter=tokio::spawn(async move {
            if asynchronous { owner.commit_writes(vec![request]).await.map(|_| ()) }
            else { owner.write(request).await.map(|_| ()) }
        });
        wait_write_phase(&root,phase).await;
        assert_eq!(tokio::time::timeout(Duration::from_secs(1),p.operation(&seed.operation_id)).await.unwrap().unwrap(),Some(receipt));
        assert!(p.operation(&first.operation_id).await.unwrap().is_none());
        // The upload/encoding owns writer but releases inner. Published reads
        // with no due maintenance must finish before that writer is released.
        tokio::time::timeout(Duration::from_secs(1), async {
            assert_eq!(p.get("seed").await.unwrap().unwrap().version, 1);
            let page=p.page(None,10).await.unwrap();
            assert_eq!(page.records.len(),1);
            assert_eq!(page.records[0].record_id,"seed");
            assert_eq!(p.statistics().await.unwrap().active_records,1);
            assert_eq!(p.search("seed".into(), None, SearchMode::Lexical, vec![], 10)
                .await.unwrap().hits.len(), 1);
            p.advance_time().await.unwrap();
        }).await.expect("reads queued behind a writer without due maintenance");
        let second=write("off-lock-b","r","beta",ExpectedVersion::Match(1));
        let owner=p.clone();let request=second.clone();
        let second_task=tokio::spawn(async move {owner.write(request).await});
        let owner=p.clone();
        let checkpoint=tokio::spawn(async move {owner.compact_journal().await});
        tokio::task::yield_now().await;
        assert!(!second_task.is_finished());assert!(!checkpoint.is_finished());
        waiter.abort();let _=waiter.await;
        std::fs::remove_file(root.join(format!(".test-write-{phase}-pause"))).unwrap();
        let second_receipt=tokio::time::timeout(Duration::from_secs(30),second_task).await.unwrap().unwrap().unwrap();
        assert_eq!(second_receipt.version,2);
        tokio::time::timeout(Duration::from_secs(30),checkpoint).await.unwrap().unwrap().unwrap();
        let first_receipt=p.operation(&first.operation_id).await.unwrap().unwrap();
        let p=cold(p,&root,clock).await;
        assert_eq!(p.write(first).await.unwrap(),first_receipt);
        assert_eq!(p.write(second).await.unwrap(),second_receipt);
    }
    #[tokio::test]
    async fn unlocked_encoding_discards_candidate_after_ttl_passes() {
        assert_unlocked_discards_candidate_after_ttl_passes("encode").await;
    }
    async fn assert_unlocked_discards_candidate_after_ttl_passes(phase:&str) {
        let (p,_store,root,_db,clock)=source().await;
        let now=clock.0.load(Ordering::SeqCst);
        let mut request=write("expires-in-upload","r","alpha",ExpectedVersion::Absent);
        request.temporal=Some(TemporalMetadata{expire_at_ms:Some(now+100),..Default::default()});
        std::fs::write(root.join(format!(".test-write-{phase}-pause")),b"pause").unwrap();
        let owner=p.clone();let command=request.clone();
        let task=tokio::spawn(async move {owner.write(command).await});
        wait_write_phase(&root,phase).await;
        clock.0.store(now+101,Ordering::SeqCst);
        std::fs::remove_file(root.join(format!(".test-write-{phase}-pause"))).unwrap();
        assert!(matches!(task.await.unwrap(),Err(RecordError::Busy)));
        assert!(p.operation(&request.operation_id).await.unwrap().is_none());
        let inner=p.inner.lock().await;
        assert_eq!(inner.state.seq,0);assert!(inner.healthy);
        let remote=inner.remote.as_ref().unwrap();
        assert_eq!(remote.authority.lock().await.read_head("source").unwrap().unwrap().committed_seq,0);
        drop(inner);
        assert!(matches!(p.write(request).await,Err(RecordError::Rejected(_))));
    }
    #[tokio::test]
    async fn unlocked_encoding_revalidates_ttl_without_read_persistence() {
        assert_unlocked_revalidates_ttl_without_read_persistence("encode").await;
    }
    async fn assert_unlocked_revalidates_ttl_without_read_persistence(phase:&str) {
        let (p,_store,root,_db,clock)=source().await;
        let now=clock.0.load(Ordering::SeqCst);
        let mut original=write("ttl-original","r","alpha",ExpectedVersion::Absent);
        original.temporal=Some(TemporalMetadata{expire_at_ms:Some(now+100),..Default::default()});
        p.write(original).await.unwrap();
        let replacement=write("ttl-replace","r","beta",ExpectedVersion::Match(1));
        std::fs::write(root.join(format!(".test-write-{phase}-pause")),b"pause").unwrap();
        let owner=p.clone();let command=replacement.clone();
        let task=tokio::spawn(async move {owner.write(command).await});
        wait_write_phase(&root,phase).await;
        clock.0.store(now+101,Ordering::SeqCst);
        let basis = {
            let inner = p.inner.lock().await;
            (inner.state.seq, inner.state.history.floor, inner.state.time_watermark_ms)
        };
        // Logical TTL does not wait for the writer or attempt remote persistence.
        assert!(tokio::time::timeout(Duration::from_millis(100),p.get("r")).await.unwrap().unwrap().is_none());
        tokio::time::timeout(Duration::from_secs(3), async {
            assert!(p.search("alpha".into(), None, SearchMode::Lexical, vec![], 10)
                .await.unwrap().hits.is_empty());
            p.advance_time().await.unwrap();
        }).await.expect("expired search and time observation must not wait for writer");
        {
            let inner = p.inner.lock().await;
            assert_eq!((inner.state.seq, inner.state.history.floor, inner.state.time_watermark_ms), basis);
            assert!(inner.state.records.load("r").unwrap().unwrap().document.is_some(), "reads must not reclaim the expired body");
        }
        std::fs::remove_file(root.join(format!(".test-write-{phase}-pause"))).unwrap();
        assert!(matches!(task.await.unwrap(),Err(RecordError::Busy)));
        assert!(p.operation(&replacement.operation_id).await.unwrap().is_none());
        assert!(p.get("r").await.unwrap().is_none());
        let p=cold(p,&root,clock).await;
        assert!(p.get("r").await.unwrap().is_none());
        assert!(p.operation(&replacement.operation_id).await.unwrap().is_none());
        // No durable expiry ran. The technical version still matches; a new
        // full replacement may reuse it and omission clears the elapsed TTL.
        let receipt=p.write(replacement).await.unwrap();assert_eq!(receipt.version,2);
        assert!(p.get("r").await.unwrap().unwrap().temporal.expire_at_ms.is_none());
    }

    #[tokio::test]
    async fn unlocked_upload_preserves_reads_writer_order_checkpoint_and_cancellation() {
        for ttl in [false,true] {
            assert_unlocked_preserves_reads_writer_order_checkpoint_and_cancellation("upload", ttl, false).await;
        }
    }
    #[tokio::test]
    async fn unlocked_upload_discards_candidate_after_ttl_passes() {
        assert_unlocked_discards_candidate_after_ttl_passes("upload").await;
    }
    #[tokio::test]
    async fn unlocked_upload_revalidates_ttl_without_read_persistence() {
        assert_unlocked_revalidates_ttl_without_read_persistence("upload").await;
    }

    #[tokio::test]
    async fn unlocked_upload_owner_or_head_change_never_acknowledges() {
        for owner_changed in [false,true] {
            let (p,_store,root,db,_clock)=source().await;
            std::fs::write(root.join(".test-write-upload-pause"),b"pause").unwrap();
            let request=write("stale-upload","r","alpha",ExpectedVersion::Absent);
            let owner=p.clone();let command=request.clone();
            let task=tokio::spawn(async move {owner.execute_writes_detailed(&[command],write::IndexDelivery::Asynchronous).await});
            wait_write_phase(&root,"upload").await;
            let connection=rusqlite::Connection::open(&db).unwrap();
            connection.execute_batch(if owner_changed {"UPDATE partition_heads SET owner_epoch=owner_epoch+1;"}
                else {"UPDATE partition_heads SET head_version=head_version+1;"}).unwrap();
            std::fs::remove_file(root.join(".test-write-upload-pause")).unwrap();
            let failure=task.await.unwrap().err().unwrap();
            assert!(matches!(failure.error,RecordError::OutcomeUnknown(_)));
            assert_eq!(failure.scope.unwrap().persistence_attempted,vec![0]);
            let committed:i64=connection.query_row("SELECT committed_seq FROM partition_heads WHERE partition_id='source'",[],|row|row.get(0)).unwrap();
            assert_eq!(committed,0);assert!(!p.inner.lock().await.healthy);
        }
    }

    #[tokio::test]
    async fn remote_committed_ingest_continues_rejections_and_cold_replays() {
        let (p,_store,root,_db,clock)=source().await;
        let requests=vec![write("committed-a","r","alpha",ExpectedVersion::Absent),
            write("committed-a2","t","alpha",ExpectedVersion::Absent),
            write("committed-conflict","r","bad",ExpectedVersion::Absent),
            write("committed-b","s","beta",ExpectedVersion::Absent)];
        let result=p.commit_writes(requests.clone()).await.unwrap();
        assert!(result.stop.is_none());
        assert!(matches!(&result.results[..],[CommittedItem::Committed(_),CommittedItem::Committed(_),CommittedItem::Rejected(RecordError::Conflict(_)),CommittedItem::Committed(_)]));
        {
            let inner=p.inner.lock().await; let remote=inner.remote.as_ref().unwrap();
            let authority=remote.authority.lock().await;
            let head=authority.read_head("source").unwrap().unwrap();
            let last:crate::storage::object_log::ObjectLogBlock=serde_json::from_slice(&remote.store.get_verified(head.wal_tip.as_ref().unwrap()).await.unwrap()).unwrap();
            assert_eq!((last.first_seq,last.last_seq,last.entries.len()),(3,3,1));
            let first:crate::storage::object_log::ObjectLogBlock=serde_json::from_slice(&remote.store.get_verified(last.previous.as_ref().unwrap()).await.unwrap()).unwrap();
            assert_eq!((first.first_seq,first.last_seq,first.entries.len()),(1,2,2));
            assert!(first.previous.is_none());
            for entry in &first.entries {
                assert_eq!(authority.resolve_operation("source",&entry.operation_id,entry.request_sha256).unwrap().unwrap().committed_seq,2);
            }
        }
        p.inner.lock().await.index.drain_indexes().await.unwrap();
        let p=cold(p,&root,clock).await;
        let retry=p.commit_writes(requests).await.unwrap();
        assert!(retry.stop.is_none());
        assert!(matches!(&retry.results[..],[CommittedItem::Committed(a),CommittedItem::Committed(a2),CommittedItem::Rejected(_),CommittedItem::Committed(b)] if a.seq==1 && a2.seq==2 && b.seq==3));
        p.inner.lock().await.index.drain_indexes().await.unwrap();
    }

    #[tokio::test]
    async fn remote_batch_one_block_atomic_head_and_cold_replay() {
        let (p,_store,root,_db,clock)=source().await;
        let requests=vec![write("batch-a","r","alpha",ExpectedVersion::Absent),
            write("batch-b","r","beta",ExpectedVersion::Match(1))];
        let result=p.execute_writes(requests.clone(),write::IndexDelivery::Asynchronous).await.unwrap();
        assert_eq!(result.results.len(),2);
        {
            let inner=p.inner.lock().await; let remote=inner.remote.as_ref().unwrap();
            let authority=remote.authority.lock().await;
            let head=authority.read_head("source").unwrap().unwrap();
            assert_eq!(head.committed_seq,2);
            let bytes=remote.store.get_verified(head.wal_tip.as_ref().unwrap()).await.unwrap();
            let block:crate::storage::object_log::ObjectLogBlock=serde_json::from_slice(&bytes).unwrap();
            assert_eq!((block.first_seq,block.last_seq,block.entries.len()),(1,2,2));
            assert!(block.previous.is_none());
            for entry in &block.entries {
                assert_eq!(authority.resolve_operation("source",&entry.operation_id,entry.request_sha256).unwrap().unwrap().committed_seq,2);
            }
        }
        p.inner.lock().await.index.drain_indexes().await.unwrap();
        let p=cold(p,&root,clock).await;
        for (request,result) in requests.into_iter().zip(result.results) { assert_eq!(p.write(request).await.unwrap(),result.unwrap()); }
        assert_eq!(p.get("r").await.unwrap().unwrap().version,2);
    }

    #[tokio::test]
    async fn remote_batch_cache_failure_is_durable_and_cold_retry_resolves_every_item() {
        let (p,_store,root,_db,clock)=source().await;
        let requests=vec![write("batch-cache-a","r","alpha",ExpectedVersion::Absent),
            write("batch-cache-b","r","beta",ExpectedVersion::Match(1))];
        std::fs::write(root.join(".test-cache-append-failure"),b"fail").unwrap();
        assert!(matches!(p.execute_writes(requests.clone(),write::IndexDelivery::Asynchronous).await,Err(RecordError::DurablePending(2))));
        let p=cold(p,&root,clock).await;
        assert_eq!(p.get("r").await.unwrap().unwrap().version,2);
        let result=p.execute_writes(vec![requests[0].clone(),requests[0].clone(),requests[1].clone()],write::IndexDelivery::Asynchronous).await.unwrap();
        assert_eq!(result.results.iter().map(|r|r.as_ref().unwrap().seq).collect::<Vec<_>>(),vec![1,1,2]);
        assert_eq!(p.inner.lock().await.state.seq,2);
    }

    #[tokio::test]
    async fn remote_batch_uploaded_but_unpublished_is_not_replayed() {
        let (p,_store,root,db,clock)=source().await;
        let connection=rusqlite::Connection::open(&db).unwrap();
        connection.execute_batch("CREATE TRIGGER fail_batch BEFORE UPDATE OF committed_seq ON partition_heads BEGIN SELECT RAISE(FAIL, 'injected publication failure'); END;").unwrap();
        let requests=vec![write("batch-fail-a","r","alpha",ExpectedVersion::Absent),
            write("batch-fail-b","r","beta",ExpectedVersion::Match(1))];
        let failure=p.execute_writes_detailed(&requests,write::IndexDelivery::Asynchronous).await.err().unwrap();
        assert!(matches!(failure.error,RecordError::OutcomeUnknown(_)));
        assert_eq!(failure.scope.unwrap().persistence_attempted,vec![0,1]);
        {
            let inner=p.inner.lock().await; let remote=inner.remote.as_ref().unwrap();
            let authority=remote.authority.lock().await;
            let head=authority.read_head("source").unwrap().unwrap();
            assert_eq!(head.committed_seq,0); assert!(head.wal_tip.is_none());
        }
        let registered:i64=connection.query_row("SELECT COUNT(*) FROM object_uploads WHERE state=1",[],|r|r.get(0)).unwrap();
        assert!(registered>=2,"bootstrap plus uploaded orphan remain registered");
        connection.execute_batch("DROP TRIGGER fail_batch;").unwrap(); drop(connection);
        let p=cold(p,&root,clock).await;
        assert!(p.get("r").await.unwrap().is_none());
        let retry=p.execute_writes(requests,write::IndexDelivery::Asynchronous).await.unwrap();
        assert_eq!(retry.results.iter().map(|r|r.as_ref().unwrap().seq).collect::<Vec<_>>(),vec![1,2]);
    }

    #[test]
    fn joint_closure_admits_once_and_rejects_duplicate_or_over_budget() {
        let root=path();
        let file=|name:&str,n:u64|File{path:format!("segment-{:032x}/{name}",1),length:n,sha256:[0;32],chunks:vec![ObjectRef{key:name.into(),sha256:[0;32],length:n}]};
        let base=vec![file("a",1)];let index=vec![file("a",1),file("b",1)];
        assert_eq!(combined_files(&root,&base,&index,1,2).unwrap().0.len(),2);
        assert!(matches!(combined_files(&root,&base,&index,1,1),Err(RecordError::Rejected(_))));
        assert!(combined_files(&root,&base,&[file("a",1),file("a",1)],1,3).is_err());
        assert!(combined_files(&root,&base,&[file("a",2)],1,3).is_err());
        let limit=32*1024*1024+64;
        assert!(combined_files(&root,&[],&[file("large",limit)],1,1).is_ok());
        assert!(matches!(combined_files(&root,&[],&[file("large",limit+1)],1,1),Err(RecordError::Rejected(_))));
    }
    #[tokio::test]
    async fn index_only_cas_faults_preserve_selected_cut_and_receipts() {
        for after in [false,true] {
            let (p,_,root,_,clock)=source().await;
            p.write(write("seed","seed","alpha",ExpectedVersion::Absent)).await.unwrap();
            p.compact_journal().await.unwrap();
            let request=write("tail","tail","alpha tail",ExpectedVersion::Absent);
            let receipt=p.write(request.clone()).await.unwrap();
            let fault=if after {".test-index-only-after-cas"}else{".test-index-only-before-cas"};
            std::fs::write(root.join(fault),b"fail").unwrap();
            {
                let mut inner=p.inner.lock().await;
                inner.stage_stable_tail().await.unwrap();
                assert!(inner.publish_remote_index_tail().await.is_err());
                assert_eq!(inner.healthy,!after);
                let remote=inner.remote.as_ref().unwrap();
                let head=remote.authority.lock().await.read_head("source").unwrap().unwrap();
                assert_eq!(head.log_base_seq,1);assert_eq!(head.committed_seq,2);
                assert_eq!(head.indexed_seq,if after {2}else{1});
            }
            std::fs::remove_file(root.join(fault)).unwrap();
            if !after {
                p.collect_s3_garbage().await.unwrap();
                p.inner.lock().await.publish_remote_index_tail().await.unwrap();
                assert_eq!(p.write(request.clone()).await.unwrap(),receipt);
            }
            let p=cold(p,&root,clock).await;
            assert_eq!(p.write(request).await.unwrap(),receipt);
            assert_eq!(p.statistics().await.unwrap().visible_seq,2);
        }
    }
    #[tokio::test]
    async fn index_only_backup_gc_and_same_sequence_checkpoint_preserve_history() {
        let (p,store,root,_,clock)=source().await;
        p.write(write("seed","seed","alpha seed",ExpectedVersion::Absent)).await.unwrap();
        p.compact_journal().await.unwrap();
        let request=write("tail","tail","alpha tail",ExpectedVersion::Absent);
        let receipt=p.write(request.clone()).await.unwrap();
        {let mut inner=p.inner.lock().await;inner.stage_stable_tail().await.unwrap();inner.publish_remote_index_tail().await.unwrap();}
        {
            let inner=p.inner.lock().await;let remote=inner.remote.as_ref().unwrap();
            let head=remote.authority.lock().await.read_head("source").unwrap().unwrap();
            assert_eq!((head.log_base_seq,head.indexed_seq,head.committed_seq),(1,2,2));
        }
        let expected=scores(&p).await;
        let (bundle,seq,_)=p.create_s3_backup("index-cut",100,1024*1024).await.unwrap();
        assert_eq!(seq,2);
        {
            let mut inner=p.inner.lock().await;
            let future=clock.0.load(Ordering::SeqCst)+inner.config.history.retention_ms+1;
            clock.0.store(future,Ordering::SeqCst);assert!(matches!(inner.trim_history(future).await,Err(RecordError::Busy)));
        }
        p.kick_maintenance().await;super::super::tests::wait_maintenance_idle(&p).await;
        {
            let inner=p.inner.lock().await;
            assert!(inner.state.history.floor>0);
            let remote=inner.remote.as_ref().unwrap();let head=remote.authority.lock().await.read_head("source").unwrap().unwrap();
            assert_eq!((head.log_base_seq,head.indexed_seq,head.committed_seq),(2,2,2));
            assert!(head.wal_tip.is_none());
        }
        p.write(write("later","later","alpha later",ExpectedVersion::Absent)).await.unwrap();
        p.compact_journal().await.unwrap();
        p.collect_s3_garbage().await.unwrap();
        let target=path();let db=path();
        let restored=RecordPartition::restore_s3_with_remote(&target,config(),remote(store.clone(),&db,"restored"),&bundle,1024*1024,10000,16*1024*1024).await.unwrap();
        restored.inner.lock().await.set_clock(clock.clone());
        assert_eq!(scores(&restored).await,expected);
        assert_eq!(restored.write(request).await.unwrap(),receipt);
        p.release_s3_backup_pins("index-cut").await.unwrap();
        p.collect_s3_garbage().await.unwrap();
        let restored=cold(restored,&target,clock.clone()).await;
        assert_eq!(scores(&restored).await,expected);
        let p=cold(p,&root,clock).await;
        assert_eq!(p.statistics().await.unwrap().visible_seq,3);
    }
    #[tokio::test]
    async fn background_maintenance_rejects_corrupt_selected_remote_inputs() {
        use object_store::ObjectStore;
        for damaged in ["manifest","payload","wal"] {
            let (p,backend,_root,_db,_clock)=source().await;
            p.write(write("seed","seed","alpha",ExpectedVersion::Absent)).await.unwrap();
            p.compact_journal().await.unwrap();
            p.write(write("tail","tail","beta",ExpectedVersion::Absent)).await.unwrap();
            let (before,target)={let inner=p.inner.lock().await;let remote=inner.remote.as_ref().unwrap();
                let head=remote.authority.lock().await.read_head("source").unwrap().unwrap();
                let target=match damaged {
                    "manifest"=>head.manifest.as_ref().unwrap().clone(),
                    "wal"=>head.wal_tip.as_ref().unwrap().clone(),
                    _=>remote.selected(&head,true).await.unwrap().checkpoint.files.iter()
                        .find(|file|file.path.starts_with("payload-")).unwrap().chunks[0].clone(),
                };(head,target)
            };
            backend.put(&object_store::path::Path::from(target.key),object_store::PutPayload::from_static(b"corrupt")).await.unwrap();
            p.inner.lock().await.request_checkpoint("test_remote_source");p.kick_maintenance().await;
            tokio::time::timeout(std::time::Duration::from_secs(20),async {
                while p.inner.lock().await.maintenance_scheduled {tokio::time::sleep(std::time::Duration::from_millis(5)).await;}
            }).await.unwrap();
            let inner=p.inner.lock().await;assert!(!inner.healthy,"{damaged}");assert!(inner.output.read().unwrap().fenced);
            assert_eq!(inner.state.seq,2);assert!(inner.maintenance_requested.is_some());
            let remote=inner.remote.as_ref().unwrap();
            let after=remote.authority.lock().await.read_head("source").unwrap().unwrap();
            assert_eq!(after,before,"{damaged}");
        }
    }
    #[tokio::test]
    async fn background_same_sequence_history_trim_installs_and_cold_recovers() {
        let (p,_,root,_,clock)=source().await;
        let request=write("seed","seed","alpha",ExpectedVersion::Absent);
        let receipt=p.write(request.clone()).await.unwrap();
        let future=clock.0.load(Ordering::SeqCst)+p.inner.lock().await.config.history.retention_ms+1;
        std::fs::write(root.join(".test-indexer-pause"),b"pause").unwrap();
        let before=clock.0.load(Ordering::SeqCst);
        clock.0.store(future,Ordering::SeqCst);
        // History is scheduled independently of reads and is still installed
        // through the authenticated checkpoint. A pending trim does not alter
        // visible records or block a read-only view.
        assert_eq!(p.statistics().await.unwrap().visible_seq,receipt.seq);
        p.maintenance_tick().await;
        tokio::time::timeout(Duration::from_secs(5),async {
            while !root.join(".test-indexer-started").exists(){tokio::task::yield_now().await;}
        }).await.unwrap();
        clock.0.store(before,Ordering::SeqCst);
        assert_eq!(p.page(None,10).await.unwrap().records.len(),1);
        assert_eq!(p.inner.lock().await.state.history.floor,0);
        clock.0.store(future,Ordering::SeqCst);
        std::fs::remove_file(root.join(".test-indexer-pause")).unwrap();
        tokio::time::timeout(std::time::Duration::from_secs(20),async {
            while p.inner.lock().await.maintenance_scheduled {tokio::time::sleep(std::time::Duration::from_millis(5)).await;}
        }).await.unwrap();
        {let inner=p.inner.lock().await;
            assert_eq!(inner.state.seq,receipt.seq);assert_eq!(inner.state.history.floor,receipt.seq);
            assert!(inner.maintenance_trim.is_none());assert!(inner.maintenance_requested.is_none());
            let remote=inner.remote.as_ref().unwrap();let head=remote.authority.lock().await.read_head("source").unwrap().unwrap();
            assert_eq!((head.log_base_seq,head.indexed_seq,head.committed_seq),(1,1,1));assert!(head.wal_tip.is_none());
        }
        let p=cold(p,&root,clock).await;
        assert_eq!(p.inner.lock().await.state.history.floor,receipt.seq);
        assert_eq!(p.write(request).await.unwrap(),receipt);
    }
    #[tokio::test]
    async fn resource_refused_write_keeps_head_receipt_and_retry_classification() {
        use crate::resources::{Governor, Lane};
        let (p,_,_,_,_) = source().await;
        let governor = Arc::new(Governor::default());
        let scope = governor.admit("a".into(), Lane::Foreground, 0).unwrap();
        let request = write("resource-refused", "a", "alpha", ExpectedVersion::Absent);
        let held = crate::resources::saturate_io_for_test(&scope).await;
        assert!(matches!(scope.clone().run(p.write(request.clone())).await, Err(RecordError::Busy)));
        assert_eq!(p.statistics().await.unwrap().visible_seq, 0);
        assert!(p.operation(&request.operation_id).await.unwrap().is_none());
        {
            let inner = p.inner.lock().await;
            let remote = inner.remote.as_ref().unwrap();
            assert_eq!(remote.authority.lock().await.read_head("source").unwrap().unwrap().committed_seq, 0);
        }
        drop(held);
        let receipt = scope.clone().run(p.write(request.clone())).await.unwrap();
        assert_eq!(receipt.seq, 1);
        assert_eq!(scope.run(p.write(request)).await.unwrap(), receipt);
    }
    #[tokio::test]
    async fn remote_seal_keeps_checkpoint_and_cold_replays_pending_packages() {
        let (p,_store,root,_db,clock)=source_config(config()).await;
        p.write(write("seed","seed","alpha",ExpectedVersion::Absent)).await.unwrap();
        p.compact_journal().await.unwrap();
        let before={let inner=p.inner.lock().await;let remote=inner.remote.as_ref().unwrap();let head=remote.authority.lock().await.read_head("source").unwrap().unwrap();head};
        let mut receipts=Vec::new();
        for i in 0..129 {let request=write(&format!("op{i}"),&format!("r{i}"),"alpha",ExpectedVersion::Absent);let receipt=p.write(request.clone()).await.unwrap();receipts.push((request,receipt));}
        {let inner=p.inner.lock().await;let remote=inner.remote.as_ref().unwrap();let head=remote.authority.lock().await.read_head("source").unwrap().unwrap();
            assert_eq!(head.indexed_seq,before.indexed_seq);assert_eq!(head.log_base_seq,before.log_base_seq);assert_eq!(head.manifest,before.manifest);
            assert_eq!(head.committed_seq,130);assert!(inner.index.component_count().await>1);
            let selected=remote.selected(&head,true).await.unwrap();assert_eq!(selected.checkpoint_ref,before.manifest.clone().unwrap());assert!(selected.index.is_none());}
        let expected=scores(&p).await;
        let p=cold(p,&root,clock).await;
        assert_eq!(scores(&p).await,expected);
        for (request,receipt) in receipts {assert_eq!(p.write(request).await.unwrap(),receipt);}
    }

    #[tokio::test]
    async fn remote_tail_budget_checkpoints_before_commit_and_rejects_oversize() {
        let (p,_store,root,_db,clock)=source().await;
        p.inner.lock().await.remote.as_mut().unwrap().max_tail_blocks=64;
        p.write(write("seed","seed","alpha",ExpectedVersion::Absent)).await.unwrap();
        p.compact_journal().await.unwrap();
        // Keep checkpoint chunk budget viable while reducing the independent
        // WAL byte budget to less than two ordinary operation envelopes.
        let request=write("first","a","alpha",ExpectedVersion::Absent);
        let receipt=p.write(request.clone()).await.unwrap();
        let first_bytes={let inner=p.inner.lock().await;let remote=inner.remote.as_ref().unwrap();let authority=remote.authority.lock().await;let head=authority.read_head("source").unwrap().unwrap();authority.retained_tail_size(&head).unwrap().1};
        p.inner.lock().await.remote.as_mut().unwrap().max_tail_bytes=first_bytes as usize+200;
        super::super::tests::write_after_maintenance(&p,write("second","b","alpha",ExpectedVersion::Absent)).await.unwrap();
        {let inner=p.inner.lock().await;let remote=inner.remote.as_ref().unwrap();let authority=remote.authority.lock().await;let head=authority.read_head("source").unwrap().unwrap();assert_eq!(head.log_base_seq,2);assert_eq!(head.committed_seq,3);assert_eq!(authority.retained_tail_size(&head).unwrap().0,1);}
        let p=cold(p,&root,clock).await;
        assert_eq!(p.write(request).await.unwrap(),receipt);
        let before=p.statistics().await.unwrap().visible_seq;
        p.inner.lock().await.remote.as_mut().unwrap().max_tail_bytes=1;
        assert!(matches!(p.write(write("too-big","c","alpha",ExpectedVersion::Absent)).await,Err(RecordError::Rejected(_))));
        assert_eq!(p.statistics().await.unwrap().visible_seq,before);
        assert!(p.inner.lock().await.healthy);
    }

    #[tokio::test]
    async fn automatic_ttl_checkpoint_progresses_when_remote_tail_is_full() {
        let (p,_store,root,_db,clock)=source().await;
        p.inner.lock().await.remote.as_mut().unwrap().max_tail_blocks=64;
        let now=clock.0.load(Ordering::SeqCst);
        let mut request=write("ttl","r","alpha",ExpectedVersion::Absent);
        request.temporal=Some(TemporalMetadata{expire_at_ms:Some(now+100),..Default::default()});
        let receipt=p.write(request.clone()).await.unwrap();
        let tail_bytes={let inner=p.inner.lock().await;let remote=inner.remote.as_ref().unwrap();
            let authority=remote.authority.lock().await;let head=authority.read_head("source").unwrap().unwrap();authority.retained_tail_size(&head).unwrap().1};
        p.inner.lock().await.remote.as_mut().unwrap().max_tail_bytes=tail_bytes as usize;
        clock.0.store(now+100,Ordering::SeqCst);
        assert!(p.get("r").await.unwrap().is_none());
        // The expiry append cannot fit beside the retained write. The first
        // owned job must checkpoint it rather than fail before capturing a cut.
        p.start_index_job(Duration::from_secs(20),true).unwrap().finish().await.unwrap();
        {let inner=p.inner.lock().await;assert_eq!(inner.state.seq,1);assert!(inner.state.records.load("r").unwrap().unwrap().document.is_some());
            let remote=inner.remote.as_ref().unwrap();let head=remote.authority.lock().await.read_head("source").unwrap().unwrap();assert_eq!(head.log_base_seq,1);}
        p.start_index_job(Duration::from_secs(20),true).unwrap().finish().await.unwrap();
        assert_eq!(p.inner.lock().await.state.records.load("r").unwrap().unwrap().version,2);
        let p=cold(p,&root,clock).await;
        assert!(p.get("r").await.unwrap().is_none());assert_eq!(p.write(request).await.unwrap(),receipt);
    }

    #[tokio::test]
    async fn remote_seal_resource_refusal_keeps_writer_and_corruption_fences() {
        use crate::resources::{Governor,Lane};
        let (p,backend,_root,_db,_clock)=source().await;
        p.write(write("seed","seed","alpha",ExpectedVersion::Absent)).await.unwrap();
        p.compact_journal().await.unwrap();
        p.write(write("tail","tail","alpha",ExpectedVersion::Absent)).await.unwrap();
        // Explicit compaction now uses the owned background lane. Saturate its
        // shared I/O pool to exercise refusal before accessing remote state.
        let governor=Arc::new(Governor::default());let scope=governor.admit("seal".into(),Lane::Background,0).unwrap();
        let held=crate::resources::saturate_io_for_test(&scope).await;
        let result=scope.run(p.compact_journal()).await;
        assert!(matches!(result,Err(RecordError::Busy)),"{result:?}");
        assert!(p.inner.lock().await.healthy);assert_eq!(p.statistics().await.unwrap().visible_seq,2);
        drop(held);
        p.write(write("after-busy","third","alpha",ExpectedVersion::Absent)).await.unwrap();
        let tip={let inner=p.inner.lock().await;let remote=inner.remote.as_ref().unwrap();let head=remote.authority.lock().await.read_head("source").unwrap().unwrap();head.wal_tip.unwrap()};
        use object_store::ObjectStore;
        backend.put(&object_store::path::Path::from(tip.key),object_store::PutPayload::from_static(b"corrupt")).await.unwrap();
        // Derived rotation does not certify or replace the remote WAL.
        // Authority publication must still detect corruption and fence.
        p.inner.lock().await.maintain_index_tail().await.unwrap();
        assert!(p.compact_journal().await.is_err());
        assert!(!p.inner.lock().await.healthy);
    }

    #[tokio::test]
    async fn compact_owned_job_authenticates_remote_wal_before_and_after_anchor() {
        for anchored in [false,true] {
            let (p,backend,_root,_db,_clock)=source().await;
            p.write(write("first","a","alpha",ExpectedVersion::Absent)).await.unwrap();
            if anchored {
                p.start_compact_job().unwrap().finish().await.unwrap();
                p.write(write("second","b","beta",ExpectedVersion::Absent)).await.unwrap();
            }
            let before={let inner=p.inner.lock().await;let remote=inner.remote.as_ref().unwrap();
                let head=remote.authority.lock().await.read_head("source").unwrap().unwrap();head};
            assert_eq!(before.manifest.is_some(), anchored);
            use object_store::ObjectStore;
            backend.put(&object_store::path::Path::from(before.wal_tip.as_ref().unwrap().key.clone()),object_store::PutPayload::from_static(b"corrupt")).await.unwrap();
            assert!(matches!(p.start_compact_job().unwrap().finish().await,Err(RecordError::RecoveryRequired)));
            let inner=p.inner.lock().await;assert!(!inner.healthy);assert!(inner.background.is_none());
            let remote=inner.remote.as_ref().unwrap();
            assert_eq!(remote.authority.lock().await.read_head("source").unwrap().unwrap(),before);
        }
    }

    #[tokio::test]
    async fn remote_tail_count_pressure_preserves_all_receipts() {
        let (p,_store,root,_db,clock)=source().await;
        p.inner.lock().await.remote.as_mut().unwrap().max_tail_blocks=64;
        let mut receipts=Vec::new();
        for i in 0..65 {let request=write(&format!("op{i}"),"same","alpha",if i==0 {ExpectedVersion::Absent}else{ExpectedVersion::Match(i)});let receipt=super::super::tests::write_after_maintenance(&p,request.clone()).await.unwrap();receipts.push((request,receipt));}
        {let inner=p.inner.lock().await;let remote=inner.remote.as_ref().unwrap();let authority=remote.authority.lock().await;let head=authority.read_head("source").unwrap().unwrap();assert_eq!(head.committed_seq,65);assert_eq!(head.log_base_seq,64);assert_eq!(authority.retained_tail_size(&head).unwrap().0,1);}
        let p=cold(p,&root,clock).await;
        for (request,receipt) in receipts {assert_eq!(p.write(request).await.unwrap(),receipt);}
    }

    #[tokio::test]
    async fn cold_cache_eviction_waits_for_materializer_without_checkpointing() {
        let (p, _, root, _, clock) = source().await;
        let native = p.inner.lock().await.index.test_index().read().await.segments[0].lexical.clone();
        let gate = native.package_path().join(".test-visible-workspace-ready");
        std::fs::write(&gate, b"pause").unwrap();
        let request = write("cold-owned", "r", "alpha", ExpectedVersion::Absent);
        let receipt = p.write(request.clone()).await.unwrap();
        tokio::time::timeout(Duration::from_secs(5), async {
            while !gate.with_extension("started").exists() { tokio::task::yield_now().await; }
        }).await.unwrap();
        let before = { let inner = p.inner.lock().await;
            inner.remote.as_ref().unwrap().authority.lock().await.read_head("source").unwrap().unwrap() };
        drop(native);
        let pending = cold(p, &root, clock); tokio::pin!(pending);
        assert!(futures::poll!(pending.as_mut()).is_pending());
        assert!(gate.exists(), "cold eviction must wait before deleting an active writer's files");
        std::fs::remove_file(&gate).unwrap();
        let reopened = pending.await;
        { let inner = reopened.inner.lock().await;
            assert_eq!(inner.remote.as_ref().unwrap().authority.lock().await.read_head("source").unwrap().unwrap(), before); }
        assert_eq!(reopened.write(request).await.unwrap(), receipt);
        assert_eq!(reopened.search("alpha".into(), None, SearchMode::Lexical, vec![], 10).await.unwrap().count_total, 1);
        reopened.finish_service_shutdown().await.unwrap();
    }

    #[test]
    #[ignore = "invoked by owner lifetime regression"]
    fn materializer_owner_lock_probe_worker() {
        let path = std::env::var_os("ANYSEEK_TEST_MATERIALIZER_OWNER").unwrap();
        let file = std::fs::OpenOptions::new().read(true).write(true).open(path).unwrap();
        if std::env::var_os("ANYSEEK_TEST_OWNER_LOCKED").is_some() {
            assert!(matches!(file.try_lock(), Err(std::fs::TryLockError::WouldBlock)));
        } else { file.try_lock().unwrap(); }
    }

    #[tokio::test]
    async fn dropped_partition_keeps_cross_process_owner_until_materializer_exits() {
        for pin_snapshot in [false, true] {
        let root = super::super::tests::path();
        let p = RecordPartition::create(&root, config()).await.unwrap();
        let native = p.inner.lock().await.index.test_index().read().await.segments[0].lexical.clone();
        native.flush().await.unwrap();
        // Capture before binding the owner: the shared directory token must
        // also protect an already-published empty base and its fixed readers.
        let old_snapshot = if pin_snapshot { Some(native.snapshot().await.unwrap()) } else { None };
        let running = Arc::downgrade(&native);
        let gate = native.package_path().join(".test-visible-workspace-ready");
        std::fs::write(&gate, b"pause").unwrap();
        let request = write("owned-lock", "r", "alpha", ExpectedVersion::Absent);
        let receipt = p.write(request.clone()).await.unwrap();
        tokio::time::timeout(Duration::from_secs(5), async {
            while !gate.with_extension("started").exists() { tokio::task::yield_now().await; }
        }).await.unwrap();
        drop(native); drop(p);
        let probe = |locked: bool| {
            let mut command = std::process::Command::new(std::env::current_exe().unwrap());
            command.args(["record::remote_checkpoint::tests::materializer_owner_lock_probe_worker", "--exact", "--ignored", "--nocapture"])
                .env("ANYSEEK_TEST_MATERIALIZER_OWNER", root.join("owner"));
            if locked { command.env("ANYSEEK_TEST_OWNER_LOCKED", "1"); }
            else { command.env_remove("ANYSEEK_TEST_OWNER_LOCKED"); }
            let output = command.output().unwrap();
            assert!(output.status.success(), "{}{}", String::from_utf8_lossy(&output.stdout), String::from_utf8_lossy(&output.stderr));
            assert!(String::from_utf8_lossy(&output.stdout).contains("1 passed"));
        };
        probe(true);
        std::fs::remove_file(&gate).unwrap();
        tokio::time::timeout(Duration::from_secs(10), async {
            while running.upgrade().is_some() { tokio::time::sleep(Duration::from_millis(1)).await; }
        }).await.unwrap();
        if pin_snapshot { probe(true); } // Fixed old readers retain the late-bound lock.
        drop(old_snapshot);

        tokio::time::timeout(Duration::from_secs(10), async {
            loop {
                let file = std::fs::OpenOptions::new().read(true).write(true).open(root.join("owner")).unwrap();
                match file.try_lock() {
                    Ok(()) => break,
                    Err(std::fs::TryLockError::WouldBlock) => tokio::time::sleep(Duration::from_millis(1)).await,
                    Err(error) => panic!("owner probe: {error}"),
                }
            }
        }).await.unwrap();
        probe(false);
        let reopened = RecordPartition::open(&root, config().max_journal_bytes).await.unwrap();
        assert_eq!(reopened.write(request).await.unwrap(), receipt);
        assert_eq!(reopened.search("alpha".into(), None, SearchMode::Lexical, vec![], 10).await.unwrap().count_total, 1);
        reopened.finish_service_shutdown().await.unwrap(); drop(reopened);
        std::fs::remove_dir_all(root).unwrap();
        }
    }

    async fn cold(p: RecordPartition, root: &Path, clock: Arc<Clock>) -> RecordPartition {
        // Cold cache eviction is not process death: quiesce the old owner before
        // deleting files. Dropping a public handle does not cancel materializers.
        p.finish_service_shutdown().await.unwrap();
        let remote = p.inner.lock().await.remote.take().unwrap();
        drop(p);
        std::fs::remove_dir_all(root).unwrap();
        let p = RecordPartition::open_s3_with_remote(root, config().max_journal_bytes, remote)
            .await
            .unwrap();
        p.inner.lock().await.set_clock(clock);
        p
    }
    async fn scores(p: &RecordPartition) -> Vec<serde_json::Value> {
        super::super::tests::settle_maintenance(p).await;
        let mut results = Vec::new();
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
            let vector = if mode == SearchMode::Lexical {
                None
            } else {
                Some(Embedding::F32(vec![1.0, 0.0]))
            };
            let result = p
                .query(RecordQuery {
                    temporal: None,
                    text: "alpha".into(),
                    vector,
                    mode,
                    query_type: QueryType::Union,
                    offset: 0,
                    length: 10,
                    result_type: ResultType::TopkCount,
                    fields: vec![],
                    filters: vec![],
                    sort: vec![],
                })
                .await
                .unwrap();
            results.push(serde_json::json!({"count":result.count_total,"hits":result.hits.into_iter()
                .map(|h|serde_json::json!([h.record.record_id,h.record.version,h.record.document,h.score])).collect::<Vec<_>>() }));
        }
        results
    }
    #[tokio::test]
    async fn cache_corruption_and_loss_preserve_checkpoint_tail_and_independent_records() {
        let (p,_,root,db,clock) = source().await;
        p.write(write("initial","s","plain original",ExpectedVersion::Absent)).await.unwrap();
        p.write(write("peer","d","plain original",ExpectedVersion::Absent)).await.unwrap();
        p.compact_journal().await.unwrap();
        let request = write("tail","a","alpha tail",ExpectedVersion::Absent);
        let receipt = p.write(request.clone()).await.unwrap();
        let mut deletion = write("delete-target","s","",ExpectedVersion::Match(1)); deletion.document = None;
        p.write(deletion).await.unwrap();
        let expected = scores(&p).await;
        let cache_root = db.with_extension("object-cache");
        {
            let mut inner = p.inner.lock().await;
            let remote = inner.remote.as_mut().unwrap();
            remote.store = remote.store.clone().with_cache(crate::storage::verified_cache::VerifiedCache::new(
                cache_root.clone(), &["fixture", "bucket"], 16 * 1024 * 1024,
            ));
        }
        let p = cold(p, &root, clock.clone()).await;
        assert_eq!(scores(&p).await, expected);
        let mut damaged = 0;
        for row in std::fs::read_dir(&cache_root).unwrap() {
            let row = row.unwrap();
            if row.file_name().to_string_lossy().starts_with("block-") {
                std::fs::write(row.path(), b"corrupted cached block").unwrap(); damaged += 1;
            }
        }
        assert!(damaged > 0);
        let p = cold(p, &root, clock.clone()).await;
        assert_eq!(scores(&p).await, expected);
        assert!(p.get("d").await.unwrap().is_some());
        assert_eq!(p.write(request.clone()).await.unwrap(), receipt);
        std::fs::remove_dir_all(&cache_root).unwrap();
        let p = cold(p, &root, clock).await;
        assert_eq!(scores(&p).await, expected);
        assert!(p.get("d").await.unwrap().is_some());
        assert_eq!(p.write(request).await.unwrap(), receipt);
        drop(p);
        let _ = std::fs::remove_dir_all(cache_root);
    }

    #[tokio::test]
    async fn background_index_keeps_new_commits_and_deletions_after_cache_loss() {
        let (p,_,root,_,clock)=source().await;
        p.write(write("initial","s","plain original",ExpectedVersion::Absent)).await.unwrap();
        p.write(write("peer","d","plain original",ExpectedVersion::Absent)).await.unwrap();
        std::fs::write(root.join(".test-indexer-pause"),b"pause").unwrap();
        let job=p.start_index_committed(std::time::Duration::from_secs(30)).unwrap();
        tokio::time::timeout(std::time::Duration::from_secs(5),async {
            while !root.join(".test-indexer-started").exists() { tokio::time::sleep(std::time::Duration::from_millis(5)).await; }
        }).await.unwrap();
        let request=write("concurrent","a","alpha revised",ExpectedVersion::Absent);
        let receipt=p.write(request.clone()).await.unwrap();
        let mut deletion=write("delete-target","s","",ExpectedVersion::Match(1));deletion.document=None;
        p.write(deletion).await.unwrap();
        let expected=scores(&p).await;
        assert!(matches!(p.collect_s3_garbage().await,Err(RecordError::Busy)));
        std::fs::remove_file(root.join(".test-indexer-pause")).unwrap();
        assert_eq!(job.finish().await.unwrap(),2);
        {
            let inner=p.inner.lock().await;let remote=inner.remote.as_ref().unwrap();
            let head=remote.authority.lock().await.read_head("source").unwrap().unwrap();
            assert_eq!((head.indexed_seq,head.committed_seq,head.log_base_seq),(2,4,2));
            assert!(head.wal_tip.is_some());
        }
        p.collect_s3_garbage().await.unwrap();
        let p=cold(p,&root,clock).await;
        assert_eq!(scores(&p).await,expected);
        assert!(p.get("d").await.unwrap().is_some());
        assert_eq!(p.write(request).await.unwrap(),receipt);
        p.compact_journal().await.unwrap();
    }
    #[tokio::test]
    async fn background_index_owner_rejection_during_admission_also_closes_output() {
        let (p,_,_,db,_)=source().await;
        p.write(write("first","a","alpha",ExpectedVersion::Absent)).await.unwrap();
        let output=p.output_permit().unwrap();
        let connection=rusqlite::Connection::open(db).unwrap();
        connection.execute("UPDATE partition_heads SET owner_epoch=2 WHERE partition_id='source'",[]).unwrap();
        drop(connection);
        assert!(matches!(p.index_committed(std::time::Duration::from_secs(30)).await,Err(RecordError::RecoveryRequired)));
        assert!(p.get("a").await.is_err());assert!(output.deliver(||()).is_err());
    }

    #[tokio::test]
    async fn background_index_old_owner_cannot_reopen_output_after_rejected_publication() {
        let (p,_,root,db,_)=source().await;
        p.write(write("first","a","alpha",ExpectedVersion::Absent)).await.unwrap();
        let output=p.output_permit().unwrap();
        std::fs::write(root.join(".test-indexer-pause"),b"pause").unwrap();
        let job=p.start_index_committed(std::time::Duration::from_secs(30)).unwrap();
        tokio::time::timeout(std::time::Duration::from_secs(5),async {
            while !root.join(".test-indexer-started").exists() { tokio::time::sleep(std::time::Duration::from_millis(5)).await; }
        }).await.unwrap();
        // Exercise the authority fence even if an obsolete worker is still alive.
        let connection=rusqlite::Connection::open(db).unwrap();
        connection.execute("UPDATE partition_heads SET owner_epoch=2 WHERE partition_id='source'",[]).unwrap();
        drop(connection);
        std::fs::remove_file(root.join(".test-indexer-pause")).unwrap();
        assert!(matches!(job.finish().await,Err(RecordError::RecoveryRequired)));
        assert!(p.get("a").await.is_err());assert!(output.deliver(||()).is_err());
    }

    #[tokio::test]
    async fn expired_remote_index_build_cleans_pins_without_advancing_manifest() {
        let (p,_,root,_,clock)=source().await;
        p.write(write("first","a","alpha",ExpectedVersion::Absent)).await.unwrap();
        std::fs::write(root.join(".test-indexer-pause"),b"pause").unwrap();
        let job=p.start_index_committed(std::time::Duration::from_millis(10)).unwrap();
        tokio::time::timeout(std::time::Duration::from_secs(5),async {
            while !root.join(".test-indexer-started").exists() { tokio::time::sleep(std::time::Duration::from_millis(5)).await; }
        }).await.unwrap();
        p.write(write("second","b","alpha",ExpectedVersion::Absent)).await.unwrap();
        tokio::time::sleep(std::time::Duration::from_millis(20)).await;
        std::fs::remove_file(root.join(".test-indexer-pause")).unwrap();
        assert!(matches!(job.finish().await,Err(RecordError::Busy)));
        let p=cold(p,&root,clock).await;
        assert!(p.get("a").await.unwrap().is_some());assert!(p.get("b").await.unwrap().is_some());
        assert_eq!(p.index_committed(std::time::Duration::from_secs(30)).await.unwrap(),2);
    }

    #[tokio::test]
    async fn remote_checkpoint_gc_and_cold_tail_keep_all_query_views() {
        let (p, _, root, _, clock) = source().await;
        let original = write("a", "a", "alpha old", ExpectedVersion::Absent);
        let receipt = p.write(original.clone()).await.unwrap();
        p.write(write("b", "b", "alpha beta", ExpectedVersion::Absent))
            .await
            .unwrap();
        let old = {
            let inner = p.inner.lock().await;
            let r = inner.remote.as_ref().unwrap();
            r.authority
                .lock()
                .await
                .read_head("source")
                .unwrap()
                .unwrap()
                .wal_tip
                .unwrap()
        };
        p.compact_journal().await.unwrap();
        {
            let inner = p.inner.lock().await;
            let r = inner.remote.as_ref().unwrap();
            let h = r
                .authority
                .lock()
                .await
                .read_head("source")
                .unwrap()
                .unwrap();
            assert_eq!(h.indexed_seq, 2);
            assert_eq!(h.log_base_seq, 2);
            assert!(h.wal_tip.is_none());
            assert!(r.store.get_verified(&old).await.is_err());
        }
        p.write(write(
            "update",
            "a",
            "alpha latest",
            ExpectedVersion::Match(1),
        ))
        .await
        .unwrap();
        let mut deletion = write("delete", "b", "", ExpectedVersion::Match(1));
        deletion.document = None;
        p.write(deletion).await.unwrap();
        p.write(write("c", "c", "alpha tail", ExpectedVersion::Absent))
            .await
            .unwrap();
        let expected = scores(&p).await;
        let p = cold(p, &root, clock).await;
        assert_eq!(scores(&p).await, expected);
        assert!(p.get("b").await.unwrap().is_none());
        assert_eq!(p.write(original).await.unwrap(), receipt);
        p.compact_journal().await.unwrap();
        assert_eq!(scores(&p).await, expected);
    }
    #[tokio::test]
    async fn remote_history_floor_survives_cache_loss_and_reclaims_covered_wal() {
        let (p, _, root, _, clock) = source().await;
        p.write(write("first", "a", "alpha", ExpectedVersion::Absent))
            .await
            .unwrap();
        {
            let mut inner = p.inner.lock().await;
            let future = clock.0.load(Ordering::SeqCst) + inner.config.history.retention_ms + 1;
            clock.0.store(future, Ordering::SeqCst);
            assert!(matches!(inner.trim_history(future).await, Err(RecordError::Busy)));
        }
        p.kick_maintenance().await;
        super::super::tests::settle_maintenance(&p).await;
        let (seq, floor) = {
            let inner = p.inner.lock().await;
            assert!(inner.state.history.floor > 0);
            let r = inner.remote.as_ref().unwrap();
            let h = r
                .authority
                .lock()
                .await
                .read_head("source")
                .unwrap()
                .unwrap();
            assert_eq!(h.log_base_seq, inner.state.seq);
            assert!(h.wal_tip.is_none());
            (inner.state.seq, inner.state.history.floor)
        };
        let p = cold(p, &root, clock).await;
        assert_eq!(p.inner.lock().await.state.history.floor, floor);
        assert_eq!(p.statistics().await.unwrap().visible_seq, seq);
        p.write(write("next", "b", "alpha new", ExpectedVersion::Absent))
            .await
            .unwrap();
        assert_eq!(p.statistics().await.unwrap().visible_seq, seq + 1);
    }
    #[tokio::test]
    async fn remote_checkpoint_publication_interruptions_recover_only_selected_roots() {
        for boundary in [
            ".test-remote-before-checkpoint",
            ".test-remote-after-checkpoint",
        ] {
            let (p, _, root, _, clock) = source().await;
            p.write(write("a", "a", "alpha durable", ExpectedVersion::Absent))
                .await
                .unwrap();
            std::fs::write(root.join(boundary), b"fail").unwrap();
            assert!(p.compact_journal().await.is_err());
            let r = p.inner.lock().await.remote.take().unwrap();
            let h = r
                .authority
                .lock()
                .await
                .read_head("source")
                .unwrap()
                .unwrap();
            assert_eq!(h.manifest.is_some(), boundary.ends_with("after-checkpoint"));
            drop(p);
            std::fs::remove_dir_all(&root).unwrap();
            let p = RecordPartition::open_s3_with_remote(&root, config().max_journal_bytes, r)
                .await
                .unwrap();
            p.inner.lock().await.set_clock(clock);
            assert_eq!(
                p.get("a").await.unwrap().unwrap().document.unwrap()["body"],
                "alpha durable"
            );
            p.compact_journal().await.unwrap();
            assert_eq!(query(&p, SearchMode::Lexical).await.hits.len(), 1);
        }
    }
    #[tokio::test]
    async fn remote_backup_retry_restore_isolation_and_gc_are_complete() {
        let (p, store, root, db, clock) = source().await;
        let request = write("first", "a", "alpha saved", ExpectedVersion::Absent);
        let receipt = p.write(request.clone()).await.unwrap();
        p.compact_journal().await.unwrap();
        let fail = db.with_extension("fail-backup-after-snapshot");
        std::fs::write(&fail, b"fail").unwrap();
        assert!(p.create_s3_backup("cut", 100, 1024 * 1024).await.is_err());
        p.write(write(
            "update",
            "a",
            "alpha changed",
            ExpectedVersion::Match(1),
        ))
        .await
        .unwrap();
        p.compact_journal().await.unwrap();
        std::fs::remove_file(fail).unwrap();
        let (bundle, seq, _) = p.create_s3_backup("cut", 999, 1024 * 1024).await.unwrap();
        assert_eq!(seq, receipt.seq);
        assert_eq!(
            p.create_s3_backup("cut", 1000, 1024 * 1024)
                .await
                .unwrap()
                .0,
            bundle
        );
        let restored_root = path();
        let restored_db = path();
        let restored = RecordPartition::restore_s3_with_remote(
            &restored_root,
            config(),
            remote(store.clone(), &restored_db, "restored"),
            &bundle,
            1024 * 1024,
            10000,
            16 * 1024 * 1024,
        )
        .await
        .unwrap();
        restored.inner.lock().await.set_clock(clock.clone());
        assert_eq!(
            restored.get("a").await.unwrap().unwrap().document.unwrap()["body"],
            "alpha saved"
        );
        assert_eq!(restored.write(request).await.unwrap(), receipt);
        assert!(
            restored
                .recovery_identity()
                .await
                .unwrap()
                .independent_snapshot
        );
        let expected = scores(&restored).await;
        p.release_s3_backup_pins("cut").await.unwrap();
        p.collect_s3_garbage().await.unwrap();
        let restored = cold(restored, &restored_root, clock.clone()).await;
        assert_eq!(scores(&restored).await, expected);
        restored.compact_journal().await.unwrap();
        let p = cold(p, &root, clock).await;
        assert_eq!(
            p.get("a").await.unwrap().unwrap().document.unwrap()["body"],
            "alpha changed"
        );
        // Retrying restore after activation does not rewind subsequent target writes.
        restored
            .write(write("new", "b", "alpha target", ExpectedVersion::Absent))
            .await
            .unwrap();
        restored.finish_service_shutdown().await.unwrap();
        drop(restored);
        let restored = RecordPartition::restore_s3_with_remote(
            &restored_root,
            config(),
            remote(store, &restored_db, "restored"),
            &bundle,
            1024 * 1024,
            10000,
            16 * 1024 * 1024,
        )
        .await
        .unwrap();
        assert!(restored.get("b").await.unwrap().is_some());
    }
    #[tokio::test]
    async fn shared_sqlite_collection_backup_excludes_other_heads_and_survives_global_gc() {
        let (first,store,_root,db,clock)=source_partition(config(),"tenant/shared/0000000000000001").await;
        first.write(write("first","a","alpha saved",ExpectedVersion::Absent)).await.unwrap();
        let second_root=path();
        let second=RecordPartition::create(&second_root,config()).await.unwrap();
        let persistence=remote(store.clone(),&db,"tenant/shared/0000000000000002");
        {
            let mut inner=second.inner.lock().await;
            let initial=encode_entry(&Entry::Checkpoint { config:inner.config.clone(),state:inner.state.clone() }).unwrap();
            let mut authority=persistence.authority.lock().await;
            authority.create_partition("tenant/shared/0000000000000002",1).unwrap();
            persistence.store.publish_bootstrap(&mut authority,"tenant/shared/0000000000000002",1,&initial,unix_time_ms_i64()).await.unwrap();
            drop(authority);
            inner.set_clock(clock.clone());
            inner.remote=Some(persistence);
        }
        second.write(write("tenant/shared/0000000000000002","b","beta private",ExpectedVersion::Absent)).await.unwrap();
        let (first_bundle,first_seq,_)=first.create_s3_backup("first-cut",100,1024*1024).await.unwrap();
        let bundle:crate::storage::s3_compatible::BackupBundle=serde_json::from_str(&first_bundle).unwrap();
        let metadata={
            let inner=first.inner.lock().await;
            inner.remote.as_ref().unwrap().store.get_verified(&bundle.descriptor.metadata_snapshot).await.unwrap()
        };
        let snapshot:crate::storage::sqlite_authority::AuthorityBackupSnapshot=serde_json::from_slice(&metadata).unwrap();
        assert_eq!(snapshot.heads.len(),1);
        assert_eq!(snapshot.heads[0].partition_id,"tenant/shared/0000000000000001");
        assert!(snapshot.receipts.iter().all(|r|r.partition_id=="tenant/shared/0000000000000001"));
        assert!(snapshot.objects.iter().all(|o|!object_keys::owns("tenant/shared/0000000000000002", &o.reference.key)));
        assert!(snapshot.pins.iter().all(|p|p.partition_id=="tenant/shared/0000000000000001"));
        assert_eq!(first_seq,1);
        let (second_bundle,_,_)=second.create_s3_backup("second-cut",101,1024*1024).await.unwrap();
        assert_ne!(first_bundle,second_bundle);
        let restored_root=path();
        let restored=RecordPartition::restore_s3_with_remote(&restored_root,config(),remote(store.clone(),&db,"tenant/shared/0000000000000003"),&first_bundle,1024*1024,10000,16*1024*1024).await.unwrap();
        restored.inner.lock().await.set_clock(clock.clone());
        assert!(restored.get("a").await.unwrap().is_some());
        assert!(restored.get("b").await.unwrap().is_none());
        // Another partition's registered but unpublished upload is not protected
        // by a committed head yet. This collector does not own that writer.
        let pending={
            let inner=second.inner.lock().await;
            let r=inner.remote.as_ref().unwrap();
            let mut authority=r.authority.lock().await;
            r.store.put_and_register(&mut authority,"anyseek/tenant/shared/wal/0000000000000002-pending",b"unpublished",1).await.unwrap()
        };
        RecordPartition::retire_s3_backup(&db,"first-cut").await.unwrap();
        first.collect_s3_garbage().await.unwrap();
        {
            let inner=second.inner.lock().await;
            let r=inner.remote.as_ref().unwrap();
            assert_eq!(r.store.get_verified(&pending).await.unwrap(),b"unpublished");
            r.authority.lock().await.register_durable_object(&pending,2).unwrap();
        }
        assert!(second.get("b").await.unwrap().is_some());
        assert!(restored.get("a").await.unwrap().is_some());
        assert_eq!(second.create_s3_backup("second-cut",102,1024*1024).await.unwrap().0,second_bundle);
        let other=RecordPartition::restore_s3_with_remote(&path(),config(),remote(store,&db,"tenant/shared/0000000000000004"),&second_bundle,1024*1024,10000,16*1024*1024).await.unwrap();
        other.inner.lock().await.set_clock(clock);
        assert!(other.get("b").await.unwrap().is_some());
        assert!(other.get("a").await.unwrap().is_none());
    }

    #[tokio::test]
    async fn sqlite_owner_lock_is_independent_of_partition_cache() {
        let db=path();
        let mut settings=S3CompatibleRecordConfig {
            authority_path:db.clone(),partition_id:"exclusive".into(),owner_epoch:1,
            endpoint:"http://127.0.0.1:9".into(),bucket:"test".into(),region:"us-east-1".into(),
            access_key_id:"fixture".into(),secret_access_key:"fixture-secret".into(),allow_http:true,
            max_object_bytes:1024*1024,max_tail_blocks:100,max_tail_bytes:16*1024*1024,
        };
        let first=RemotePersistence::open(&settings).unwrap();
        assert!(RemotePersistence::open(&settings).is_err());
        settings.partition_id="another-cache".into();
        let other=RemotePersistence::open(&settings).unwrap();
        assert!(RemotePersistence::open(&settings).is_err(),"the same partition remains exclusively owned");
        drop(other);
        drop(first);
        settings.partition_id="exclusive".into();
        drop(RemotePersistence::open(&settings).unwrap());
        for file in [db.clone(),db.with_extension("sqlite-wal"),db.with_extension("sqlite-shm"),db.with_extension(format!("sqlite.owner-{}",RemotePersistence::safe_backup_id("exclusive"))),db.with_extension(format!("sqlite.owner-{}",RemotePersistence::safe_backup_id("another-cache")))] {let _=std::fs::remove_file(file);}
    }

    #[tokio::test]
    async fn confirmed_remote_commit_and_expiry_survive_cache_append_failure() {
        for expiration in [false,true] {
            let (p,_,root,_,clock)=source().await;
            let mut request=write("cache-fault","a","alpha",ExpectedVersion::Absent);
            let now=clock.0.load(Ordering::SeqCst);
            if expiration {
                request.temporal=Some(TemporalMetadata {expire_at_ms:Some(now+10),..Default::default()});
                p.write(request.clone()).await.unwrap();
                clock.0.store(now+20,Ordering::SeqCst);
            }
            let permit=p.output_permit().unwrap();
            std::fs::write(root.join(".test-cache-append-failure"),b"fail cache").unwrap();
            let failed=if expiration {
                // Reads only filter TTL; reclamation belongs to an owned
                // maintenance job and must retain the confirmed-remote error.
                assert_eq!(p.statistics().await.unwrap().visible_seq,1);
                assert!(p.get("a").await.unwrap().is_none());
                assert!(permit.deliver(||()).is_ok());
                p.start_index_job(Duration::from_secs(20),true).unwrap().finish().await.map(|_|())
            } else {p.write(request.clone()).await.map(|_|())};
            assert_eq!(failed,Err(RecordError::DurablePending(if expiration {2} else {1})));
            assert!(permit.deliver(||()).is_err());
            assert!(p.output_permit().is_err());
            let p=cold(p,&root,clock).await;
            assert_eq!(p.write(request).await.unwrap().seq,1,"original receipt is retained");
            if expiration {
                assert!(p.get("a").await.unwrap().is_none());
                assert_eq!(p.statistics().await.unwrap().visible_seq,2);
            } else {assert!(p.get("a").await.unwrap().is_some());}
        }
    }

    #[tokio::test]
    async fn malformed_bootstrap_never_publishes_a_local_cache() {
        for wrong_seq in [false,true] {
            let root=path();let db=path();let store=Arc::new(InMemory::new());
            let remote=remote(store,&db,"bad-bootstrap");
            let mut settings=config();let mut state=State::default();
            if wrong_seq {state.seq=1;} else {settings.max_journal_bytes+=1;}
            let bytes=encode_entry(&Entry::Checkpoint {config:settings,state}).unwrap();
            {
                let mut authority=remote.authority.lock().await;
                authority.create_partition("bad-bootstrap",1).unwrap();
                remote.store.publish_bootstrap(&mut authority,"bad-bootstrap",1,&bytes,10).await.unwrap();
            }
            assert!(matches!(RecordPartition::open_s3_with_remote(&root,config().max_journal_bytes,remote).await,Err(RecordError::Rejected(_))));
            assert!(!root.exists(),"unusable bootstrap must not create a local authority-looking cache");
            for file in [db.clone(),db.with_extension("sqlite-wal"),db.with_extension("sqlite-shm")] {let _=std::fs::remove_file(file);}
        }
    }

    #[tokio::test]
    async fn missing_checkpoint_member_fails_closed_and_bootstrap_is_not_collectible() {
        use object_store::{ObjectStore, path::Path as ObjectPath};
        let (p, store, root, _, _) = source().await;
        p.write(write("a", "a", "alpha", ExpectedVersion::Absent))
            .await
            .unwrap();
        p.compact_journal().await.unwrap();
        let r = p.inner.lock().await.remote.take().unwrap();
        let h = r
            .authority
            .lock()
            .await
            .read_head("source")
            .unwrap()
            .unwrap();
        assert!(
            !r.authority
                .lock()
                .await
                .retire_object(&h.bootstrap.unwrap().key, 100, 100)
                .unwrap()
        );
        let bytes = r.store.get_verified(&h.manifest.unwrap()).await.unwrap();
        let c: Checkpoint = serde_json::from_slice(&bytes).unwrap();
        store
            .delete(&ObjectPath::from(
                c.files
                    .iter()
                    .flat_map(|f| &f.chunks)
                    .next()
                    .unwrap()
                    .key
                    .as_str(),
            ))
            .await
            .unwrap();
        drop(p);
        std::fs::remove_dir_all(&root).unwrap();
        assert!(
            RecordPartition::open_s3_with_remote(&root, config().max_journal_bytes, r)
                .await
                .is_err()
        );
    }
}

impl RecordPartition {
    /// Export a retained joint backup into a standalone local archive for the
    /// complete-service snapshot workflow. The caller retains the original backup
    /// pin until completion and owns the private replay directory.
    pub async fn materialize_s3_backup_archive(
        destination: &Path,
        config: RecordConfig,
        remote_config: S3CompatibleRecordConfig,
        bundle_json: &str,
    ) -> Result<(), RecordError> {
        use crate::storage::s3_compatible::BackupBundle;
        let bundle: BackupBundle = serde_json::from_str(bundle_json).map_err(storage)?;
        let mut remote = RemotePersistence::open(&remote_config)?;
        let snapshot = {
            let mut db = remote.authority.lock().await;
            remote
                .store
                .restore_backup_bundle(
                    &mut db,
                    &bundle.descriptor_ref,
                    256 * 1024 * 1024,
                    1_000_000,
                    10 * 1024 * 1024 * 1024usize,
                )
                .await
                .map_err(storage)?
        };
        if snapshot.heads.len() != 1 {
            return Err(storage("backup must contain one collection"));
        }
        remote.partition_id = snapshot.heads[0].partition_id.clone();
        remote.owner_epoch = snapshot.heads[0].owner_epoch;
        let replay = destination.with_extension("replay");
        let p = Self::open_s3_with_remote(&replay, config.max_journal_bytes, remote).await?;
        // Snapshot must not run wall-clock maintenance on historical authority.
        p.inner.lock().await.remote = None;
        {
            let mut inner = p.inner.lock().await;
            inner.state.independent_snapshot = true;
        }
        let scope = Sha256::digest(format!("backup-archive:{:?}", bundle.descriptor_ref.sha256))
            .iter().take(16).map(|b| format!("{b:02x}")).collect();
        p.checkpoint_with_scope(destination, Some(scope)).await?;
        drop(p);
        let _ = std::fs::remove_dir_all(replay);
        Ok(())
    }

    /// Activate a verified restore in its target bucket/collection generation.
    /// The service's completion certificate is the restore identity; arbitrary
    /// local caches must never be adopted through this management-only entry point.
    pub async fn adopt_s3_snapshot(
        path: &Path,
        config: RecordConfig,
        remote_config: S3CompatibleRecordConfig,
        restore_identity: &str,
    ) -> Result<Self, RecordError> {
        let mut remote = RemotePersistence::open(&remote_config)?;
        let binding: [u8; 32] = Sha256::digest(format!(
            "service:{restore_identity}:{}",
            remote.partition_id
        ))
        .into();
        remote
            .authority
            .lock()
            .await
            .bind_restore(&remote.partition_id,binding)
            .map_err(storage)?;
        let head = remote
            .authority
            .lock()
            .await
            .read_head(&remote.partition_id)
            .map_err(storage)?;
        if head.is_some_and(|h| h.manifest.is_some()) {
            let p = Self::open_s3_with_remote(path, config.max_journal_bytes, remote).await?;
            return Ok(p);
        }
        let p = Self::open_remote_cache(path, config.max_journal_bytes).await?;
        {
            let mut inner = p.inner.lock().await;
            if !inner.state.independent_snapshot {
                return Err(RecordError::Rejected(
                    "only certified independent snapshots may be adopted".into(),
                ));
            }
            let bootstrap = remote
                .authority
                .lock()
                .await
                .read_head(&remote.partition_id)
                .map_err(storage)?
                .and_then(|h| h.bootstrap);
            if let Some(reference) = bootstrap {
                let bytes = remote
                    .store
                    .get_verified(&reference)
                    .await
                    .map_err(storage)?;
                match serde_json::from_slice::<Entry>(&bytes).map_err(storage)? {
                    Entry::Checkpoint { state, .. }
                        if state.seq == 0 && state.lineage == inner.state.lineage =>
                    {
                        inner.state.history.scope = state.history.scope;
                    }
                    _ => return Err(RecordError::RecoveryRequired),
                }
            }
            inner.publish_anchor().await?;
            let mut initial = State::default();
            initial.lineage = inner.state.lineage.clone();
            initial.history = history::HistoryState {
                scope: inner.state.history.scope.clone(),
                floor: 0,
            };
            let bytes = encode_entry(&Entry::Checkpoint {
                config: inner.config.clone(),
                state: initial,
            })?;
            {
                let mut db = remote.authority.lock().await;
                if db
                    .read_head(&remote.partition_id)
                    .map_err(storage)?
                    .is_none()
                {
                    db.create_partition(&remote.partition_id, remote.owner_epoch)
                        .map_err(storage)?;
                }
                let h = db
                    .read_head(&remote.partition_id)
                    .map_err(storage)?
                    .ok_or(RecordError::RecoveryRequired)?;
                if h.bootstrap.is_none() {
                    remote
                        .store
                        .publish_bootstrap(
                            &mut db,
                            &remote.partition_id,
                            remote.owner_epoch,
                            &bytes,
                            unix_time_ms_i64(),
                        )
                        .await
                        .map_err(storage)?;
                }
            }
            remote
                .publish_anchor(
                    inner.journal.root(),
                    inner.anchor.as_ref().ok_or(RecordError::RecoveryRequired)?,
                    &inner.payloads,
                    inner.state.seq,
                    inner.config.max_journal_bytes,
                    true,
                )
                .await?;
            inner.remote = Some(remote);
        }
        Ok(p)
    }
}

/// Independent SQLite connection keeps long object I/O outside both the Record
/// guard and its foreground authority mutex. All connections use the same DB.
pub(super) struct RemoteBuild {
    source_head:crate::storage::authority::PartitionHead,
    max_tail_bytes:usize,
    pub build: crate::storage::authority::IndexBuild,
    store: crate::storage::s3_compatible::S3CompatibleStore,
    authority_path: PathBuf,
    partition_id: String,
    max_object_bytes: usize,
    max_tail_blocks: usize,
}
impl RemotePersistence {
    pub(super) async fn begin_background_build(&mut self, timeout: std::time::Duration) -> Result<RemoteBuild,RecordError> {
        let mut authority = self.authority.lock().await;
        let head=authority.read_head(&self.partition_id).map_err(storage)?.ok_or(RecordError::RecoveryRequired)?;
        if head.owner_epoch!=self.owner_epoch { return Err(RecordError::RecoveryRequired); }
        let now = unix_time_ms_i64();
        let deadline = now.checked_add(timeout.as_millis().max(1).try_into().map_err(storage)?)
            .ok_or_else(||storage("build deadline overflow"))?;
        let build = authority.begin_index_build(&self.partition_id,self.owner_epoch,now,deadline).map_err(storage)?
            .ok_or(RecordError::Busy)?;
        Ok(RemoteBuild{source_head:head,max_tail_bytes:self.max_tail_bytes,build,store:self.store.clone().background(),authority_path:authority.database_path().to_path_buf(),
            partition_id:self.partition_id.clone(),max_object_bytes:self.max_object_bytes,max_tail_blocks:self.max_tail_blocks})
    }
}
impl RemoteBuild {
    pub(super) async fn verify_source(&self,root:&Path,reference:Option<&anchor::Reference>,
        frames:&[Vec<u8>],authority_budget:u64)->Result<(),RecordError> {
        let head=&self.source_head;
        let _phase=maintenance::Phase::new("background_remote_source_authentication",head.committed_seq);
        if head.owner_epoch!=self.build.owner_epoch || head.committed_seq!=self.build.cut_seq {
            return Err(RecordError::RecoveryRequired);
        }
        let store=self.store.uncached();
        if head.manifest.is_some() {
            let selected=RemotePersistence::selected_from(&store,&self.partition_id,head,true).await?;
            let reference=reference.ok_or_else(||storage("remote source lacks local anchor"))?;
            if checkpoint_codec::json_digest(&selected.checkpoint.anchor)?!=checkpoint_codec::json_digest(reference)? {
                return Err(storage("remote source authority mismatch"));
            }
            let (files,_inventory)=combined_files(root,&selected.checkpoint.files,selected.index.as_ref().map_or(&[],|i|i.files.as_slice()),authority_budget,self.max_tail_blocks)?;
            let max_total=authority_budget.checked_mul(64).and_then(|n|n.checked_add(32*1024*1024)).ok_or_else(||storage("remote source budget overflow"))?;
            let mut count=0usize;let mut total=0u64;
            for file in files.values() {
                let mut hash=Sha256::new();let mut length=0u64;
                for chunk in &file.chunks {
                    count=count.checked_add(1).filter(|n|*n<=self.max_tail_blocks).ok_or_else(||storage("remote source chunk budget"))?;
                    let bytes=store.get_verified(chunk).await.map_err(remote_read_error)?;
                    total=total.checked_add(bytes.len() as u64).filter(|n|*n<=max_total).ok_or_else(||storage("remote source byte budget"))?;
                    length=length.checked_add(bytes.len() as u64).ok_or_else(||storage("remote source file overflow"))?;
                    hash.update(&bytes);
                }
                if length!=file.length || <[u8;32]>::from(hash.finalize())!=file.sha256 {return Err(storage("remote source file checksum"));}
            }
        } else if reference.is_some() {return Err(storage("local anchor absent from remote authority"));}
        let entries=crate::storage::object_log::load_committed_entries_after(&store,head,head.log_base_seq,self.max_tail_blocks,self.max_tail_bytes).await
            .map_err(|e|match e {crate::storage::object_log::TailError::ObjectStore(e)=>remote_read_error(e),other=>storage(other)})?;
        if frames.is_empty() || entries.len()!=frames.len()-1 {return Err(storage("remote/local source suffix length mismatch"));}
        for (entry,bytes) in entries.iter().zip(frames.iter().skip(1)) {
            if entry.payload!=*bytes || entry.request_sha256!=<[u8;32]>::from(Sha256::digest(bytes)) {return Err(storage("remote/local source suffix differs"));}
        }
        // Appends after the pinned cut are legal and proved by catch-up. A
        // different owner or selected authority is not a permissible suffix.
        let authority=crate::storage::sqlite_authority::SqliteAuthority::open_existing(&self.authority_path,std::time::Duration::from_secs(5)).map_err(storage)?;
        let current=authority.read_head(&self.partition_id).map_err(storage)?.ok_or(RecordError::RecoveryRequired)?;
        if current.owner_epoch!=head.owner_epoch || current.manifest!=head.manifest || current.indexed_seq!=head.indexed_seq || current.committed_seq<head.committed_seq {
            return Err(RecordError::RecoveryRequired);
        }
        Ok(())
    }
    pub(super) async fn publish(&self,active:&mut RemotePersistence,manifest:ObjectRef,root:&Path,expected_seq:u64) -> Result<bool,RecordError> {
        #[cfg(test)]
        if root.join(".test-remote-before-checkpoint").exists() { return Err(storage("injected before remote checkpoint publication")); }
        #[cfg(feature="fault-injection")]
        let fault_partition=std::env::var("ANYSEEK_REMOTE_CHECKPOINT_PARTITION").map(|id|id==self.partition_id).unwrap_or(true);
        #[cfg(feature="fault-injection")]
        if fault_partition && std::env::var("ANYSEEK_REMOTE_CHECKPOINT_FAULT").as_deref()==Ok("before_publish") { std::process::exit(91); }
        let published=active.authority.lock().await.publish_index_build(&self.build,manifest,unix_time_ms_i64()).map_err(storage)?;
        let Some(head)=published else {
            let head=active.authority.lock().await.read_head(&self.partition_id).map_err(storage)?
                .ok_or(RecordError::RecoveryRequired)?;
            if head.owner_epoch!=self.build.owner_epoch || head.committed_seq!=expected_seq
                || head.manifest!=self.build.base_manifest || head.indexed_seq!=self.build.base_indexed_seq {
                return Err(RecordError::RecoveryRequired);
            }
            return Ok(false);
        };
        if head.committed_seq!=expected_seq { return Err(RecordError::RecoveryRequired); }
        #[cfg(feature="fault-injection")]
        if fault_partition && std::env::var("ANYSEEK_REMOTE_CHECKPOINT_FAULT").as_deref()==Ok("after_publish") { std::process::exit(91); }
        #[cfg(test)]
        if root.join(".test-remote-after-checkpoint").exists() { return Err(RecordError::DurablePending(head.committed_seq)); }
        let _=(root,head);
        Ok(true)
    }
    pub(super) async fn upload(&self, root:&Path, reference:&anchor::Reference,
        payloads:&crate::storage::payload_pool::Closure, authority_budget:u64) -> Result<ObjectRef,RecordError> {
        let mut authority = crate::storage::sqlite_authority::SqliteAuthority::open_existing(&self.authority_path,std::time::Duration::from_secs(5)).map_err(storage)?;
        let mut files = Vec::new();
        let mut total = 0u64;
        let mut chunk_count = 0usize;
        let closure = reference.remote_files(payloads)?;
        admit_checkpoint_chunks(&closure, self.max_object_bytes, self.max_tail_blocks)?;
        for (path, length, sha256) in closure {
            total = total
                .checked_add(length)
                .filter(|n| {
                    *n <= authority_budget
                        .saturating_mul(64)
                        .saturating_add(32 * 1024 * 1024)
                })
                .ok_or_else(|| storage("checkpoint upload budget exceeded"))?;
            let target = safe_path(root, &path)?;
            let mut input = std::fs::File::open(target).map_err(storage)?;
            let mut chunks = Vec::new();
            let mut hash = Sha256::new();
            let mut actual = 0u64;
            loop {
                let _buffer = crate::resources::io_scope(crate::resources::Lane::Background)
                    .bytes((self.max_object_bytes as u64).min(length.saturating_sub(actual)).saturating_mul(2))
                    .map_err(|_| RecordError::Busy)?;
                let mut bytes = Vec::new();
                {
                    let _io = crate::resources::io_scope(crate::resources::Lane::Background).io().map_err(|_|RecordError::Busy)?;
                    (&mut input)
                        .take(self.max_object_bytes as u64)
                        .read_to_end(&mut bytes)
                        .map_err(storage)?;
                }
                if bytes.is_empty() {
                    break;
                }
                hash.update(&bytes);
                actual = actual
                    .checked_add(bytes.len() as u64)
                    .ok_or_else(|| storage("checkpoint length overflow"))?;
                if actual > length {
                    return Err(storage("checkpoint file grew during export"));
                }
                let digest = Sha256::digest(&bytes)
                    .iter()
                    .map(|b| format!("{b:02x}"))
                    .collect::<String>();
                let key = object_keys::key(&self.partition_id, object_keys::file_category(&path), &format!(
                    "build-{}/{}/{:08}-{digest}",
                    self.build.build_epoch,
                    path,
                    chunks.len()
                ));
                let planned=ObjectRef{key:key.clone(),sha256:Sha256::digest(&bytes).into(),length:bytes.len() as u64};
                authority.reserve_index_build_output(&self.build,&planned,unix_time_ms_i64()).map_err(storage)?;
                let object = self.store.put_and_register(&mut authority,&key,&bytes,unix_time_ms_i64()).await.map_err(storage)?;
                chunks.push(object);
                chunk_count=chunk_count.checked_add(1).ok_or_else(||storage("checkpoint chunk count overflow"))?;
                if chunk_count > self.max_tail_blocks {
                    return Err(storage("checkpoint chunk budget exceeded"));
                }
            }
            let actual_hash: [u8; 32] = hash.finalize().into();
            if actual != length || actual_hash != sha256 {
                return Err(storage("checkpoint export checksum mismatch"));
            }
            files.push(File {
                path,
                length,
                sha256,
                chunks,
            });
        }
        let checkpoint = Checkpoint {
            format: 1,
            partition_id: self.partition_id.clone(),
            seq: self.build.cut_seq,
            anchor: reference.clone(),
            files,
        };
        let bytes = serde_json::to_vec(&checkpoint).map_err(storage)?;
        let key = object_keys::key(&self.partition_id, "manifests", &reference.identity());
        let planned=ObjectRef{key:key.clone(),sha256:Sha256::digest(&bytes).into(),length:bytes.len() as u64};
        authority.reserve_index_build_output(&self.build,&planned,unix_time_ms_i64()).map_err(storage)?;
        let manifest = self
            .store
            .put_and_register(&mut authority, &key, &bytes, unix_time_ms_i64())
            .await
            .map_err(storage)?;
        for file in &checkpoint.files {
            for child in &file.chunks {
                authority
                    .register_object_edge(&manifest, child)
                    .map_err(storage)?;
            }
        }

        Ok(manifest)
    }
}

impl Inner {
    pub(super) async fn ensure_remote_tail_room(&mut self,seq:u64,operation_id:&str,payload:&[u8])->Result<(),RecordError> {
        let Some(remote)=self.remote.as_ref() else{return Ok(())};
        if !remote.tail_needs_checkpoint(seq,operation_id,payload).await? {return Ok(());}
        log::info!("record_maintenance cause=remote_tail_room seq={} incoming_bytes={}",self.state.seq,payload.len());
        Err(self.request_checkpoint("remote_tail_room"))
    }
}

fn remote_read_error(error:object_store::Error)->RecordError {
    if crate::storage::s3_compatible::is_resource_error(&error) {RecordError::Busy}else{storage(error)}
}

impl Inner {
    // Build persisted index-only fixtures; production only reads this format.
    #[cfg(test)]
    pub(super) async fn publish_remote_index_tail(&mut self)->Result<(),RecordError> {
        if self.remote.is_none(){return Ok(());}
        let bytes=self.index.statistics_wire_length().await?;
        let _metadata=crate::storage::build_budget::reserve_memory((bytes as u64).checked_mul(64).and_then(|n|n.checked_add(1024*1024)).ok_or_else(||storage("index statistics budget overflow"))?).map_err(|_|RecordError::Busy)?;
        let mut statistics=self.index.local_statistics().await?;
        if statistics.first().is_none_or(|s|!s.keys.is_empty()){return Err(storage("index seal successor is not empty"));}
        statistics.remove(0);
        let anchor=self.anchor.as_ref().ok_or(RecordError::RecoveryRequired)?;
        let packages=self.index.pending_seals.iter().chain(anchor.retained_packages()).cloned().collect();
        let fenced=self.output.read().map_err(|_|RecordError::RecoveryRequired)?.fenced;
        self.healthy=false;self.output.write().map_err(|_|RecordError::RecoveryRequired)?.fenced=true;
        let result=self.remote.as_mut().unwrap().publish_derived_index(self.journal.root(),&self.config,&self.state,packages,statistics).await;
        if !matches!(&result,Err(RecordError::OutcomeUnknown(_)|RecordError::RecoveryRequired)) {
            self.healthy=true;self.output.write().map_err(|_|RecordError::RecoveryRequired)?.fenced=fenced;
        }
        result
    }
}
