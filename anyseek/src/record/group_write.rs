//! A group has exactly one durable decision and one publication generation.
use super::*;
use super::write::{TailBudget, requires_recovery};
use futures::FutureExt;
impl RecordPartition {
    /// Return the retained group version, including an empty group's version.
    pub async fn group_version(&self,group_id:&str)->Result<Option<u64>,RecordError>{
        let inner=self.inner.lock().await;
        if !inner.healthy{return Err(RecordError::RecoveryRequired);}
        Ok(inner.state.groups.as_ref().and_then(|g|g.heads.get(group_id)).map(|h|h.version))
    }
    /// Atomically replace one bounded group and confirm it when searchable.
    /// Cancellation never cancels accepted work.
    pub async fn replace_group(&self,request:GroupReplace)->Result<GroupReceipt,RecordError>{
        self.mutate_group(GroupMutation::Replace(request)).await
    }

    /// Atomically withdraw exact group members at the requested version.
    pub async fn withdraw_group(&self, request: GroupWithdrawal) -> Result<GroupReceipt, RecordError> {
        self.mutate_group(GroupMutation::Withdraw(request)).await
    }

    pub(crate) async fn mutate_group(&self, request: GroupMutation) -> Result<GroupReceipt, RecordError> {
        let bytes = match &request {
            GroupMutation::Replace(request) => checkpoint_codec::json_length(request)?,
            GroupMutation::Withdraw(request) => checkpoint_codec::json_length(request)?,
        };
        if bytes>4*1024*1024 {return Err(RecordError::Rejected("group request byte budget exceeded".into()));}
        let memory=crate::storage::build_budget::reserve_memory((bytes as u64).checked_mul(32).ok_or(RecordError::Busy)?).map_err(memory_error)?;
        let permit=self.admission.clone().try_acquire_owned().map_err(|_|RecordError::Busy)?;
        let p=self.clone();
        crate::resources::spawn(async move{
            let _permit=permit;let _memory=memory;
            let _writer=p.writer.lock().await;
            let result=std::panic::AssertUnwindSafe(p.mutate_group_owned(request)).catch_unwind().await
                .unwrap_or_else(|_|Err(RecordError::OutcomeUnknown("group writer unwound".into())));
            if result.as_ref().err().is_some_and(requires_recovery) {
                p.inner.lock().await.fence_failed_write();
            }
            drop(_writer);p.kick_maintenance().await;
            result
        }).await.map_err(|e|RecordError::OutcomeUnknown(e.to_string()))?
    }
    async fn mutate_group_owned(&self,request:GroupMutation)->Result<GroupReceipt,RecordError>{
        // Keep the guard through error handling; only the unselected object upload
        // releases it, while the owned task retains the writer and admission leases.
        let mut guard=Some(self.inner.lock().await);
        let (completion, pending) = tokio::sync::watch::channel(());
        let result=std::panic::AssertUnwindSafe(self.mutate_group_locked(&mut guard,request,pending)).catch_unwind().await
            .unwrap_or_else(|_|Err(RecordError::OutcomeUnknown("group publication unwound".into())));
        if guard.is_none() {guard=Some(self.inner.lock().await);}
        let inner=guard.as_mut().unwrap();
        if result.as_ref().err().is_some_and(requires_recovery) {
            inner.fence_failed_write();
        } else {
            if result.is_err() {
                inner.index.abort_batch();
            }
            if inner.healthy {
                inner.publish_point_view(None)?;
            }
        }
        drop(completion);
        result
    }
    async fn mutate_group_locked<'a>(&'a self,guard:&mut Option<tokio::sync::MutexGuard<'a,Inner>>,request:GroupMutation,pending:tokio::sync::watch::Receiver<()>)->Result<GroupReceipt,RecordError>{
        let inner=guard.as_mut().unwrap();
        if !inner.healthy{return Err(RecordError::RecoveryRequired);}
        inner.observe_time()?;
        if matches!(request, GroupMutation::Withdraw(_)) && (inner.remote.is_some() || inner.archive.is_some()) {
            return Err(RecordError::Rejected("group withdrawal requires local storage without archival".into()));
        }
        let replay=inner.state.groups.as_ref().is_some_and(|g|g.receipt(request.operation_id()).is_some());
        if !replay && maintenance::has_expired_operations(&inner.state,current_epoch()) {return Err(inner.request_checkpoint("expired_group_receipts"));}
        let epoch = current_epoch();
        let now = inner.evaluation_time_ms;
        let plan = match request {
            GroupMutation::Replace(request) => group_plan::prepare(&inner.state, &inner.config, request, epoch, now)?,
            GroupMutation::Withdraw(request) => group_plan::prepare_withdrawal(&inner.state, &inner.config, request, epoch, now)?,
        };
        let entry = match plan {
            group_plan::Plan::Replay(receipt) => return Ok(receipt),
            group_plan::Plan::Replace(decision) => Entry::GroupApplied(decision),
            group_plan::Plan::Withdraw(decision) => Entry::GroupWithdrawal(decision),
        };
        if inner.maintenance_requested.is_some_and(|cause| cause != cache_merge::EARLY_CAUSE){return Err(RecordError::Busy);}
        let payload = encode_entry(&entry)?;
        let prepared = match entry {
            Entry::GroupApplied(decision) => group_plan::Prepared::new(&inner.state, decision, inner.snapshot_bytes)?,
            Entry::GroupWithdrawal(decision) => group_plan::Prepared::withdrawal(&inner.state, decision, inner.snapshot_bytes)?,
            _ => unreachable!("group plan produces only group entries"),
        };
        let seq = prepared.stored.receipt.seq;
        let stored = if inner.supports_queryable_tail() {
            checkpoint_codec::storage_bound(&inner.state, inner.snapshot_bytes)?.map(|base| {
                // The durable group entry carries all projected bodies and
                // member keys. Allow separate row/reference overhead.
                let rows = prepared.records.iter().try_fold(0usize, |total, row| {
                    total.checked_add(checkpoint_codec::record_storage_bound(row.wire_bytes(), row)?)
                        .ok_or_else(|| storage("group checkpoint storage overflow"))
                })?;
                base.checked_add(rows).and_then(|n| n.checked_add(payload.len().saturating_mul(2)))
                    .ok_or_else(|| storage("group checkpoint storage overflow"))
            }).transpose()?
        } else { None };
        checkpoint_codec::validate_referenced_size(prepared.snapshot_bytes, stored, prepared.reserve_bytes, inner.config.max_journal_bytes)
            .map_err(|_| RecordError::Rejected("group checkpoint budget exceeded".into()))?;
        inner.ensure_journal_room(payload.len(), prepared.reserve_bytes).await?;
        let (growth, updates) = group_index_growth(&prepared, &inner.config)?;
        let record_bytes = prepared.records.iter().filter(|row| row.document.is_some())
            .try_fold(0usize, |bytes, row| bytes.checked_add(row.wire_bytes()).ok_or(RecordError::Busy))?;
        // A valid group can exceed the queryable tail on its own. Publish
        // those groups through the indexes without splitting their decision.
        let use_tail = inner.supports_queryable_tail() && TailBudget::default().fits(record_bytes, updates);
        if !use_tail {
            inner.index.drain_indexes().await?;
        }
        inner.index.begin_batch(self.indexes.clone(), Arc::downgrade(&self.inner)).await?;
        let mut tail = if use_tail { Some(inner.tail_budget().await?) } else { None };
        inner.admit_write_tail(&self.indexes, &mut tail, (growth, updates), (record_bytes, updates), true).await?;
        let mut credits = Vec::with_capacity(prepared.records.len());
        for record in &prepared.records {
            // Admit the entire group together. Large groups use native credits
            // for every member so the visible workspace cannot fill partway.
            credits.push(inner.reserve_write_index(record, growth).await?);
        }
        inner.index.admit_batch_publication().await?;
        // Recheck deadlines after every fallible/awaiting admission, before authority.
        inner.observe_time()?;
        if prepared.records.iter().any(|r|r.document.is_some()&&r.temporal.expire_at_ms.is_some_and(|t|t<=inner.evaluation_time_ms)) {return Err(RecordError::Rejected("group deadline elapsed before commit".into()));}
        let mut deadline = None;
        for row in &prepared.records {
            let previous = inner.state.records.find(&row.record_id)?;
            let previous = previous.as_ref().filter(|r| r.visible(prepared.stored.observed_time_ms));
            deadline = [deadline, row.document.as_ref().and(row.temporal.expire_at_ms),
                previous.and_then(|r| r.temporal().expire_at_ms)].into_iter().flatten().min();
        }
        if deadline.is_some_and(|t|t<=inner.evaluation_time_ms){return Err(RecordError::Busy);}
        prepared.admit_containers(&mut inner.state)?;
        #[cfg(test)]
        let prepared_disk = disk_read_fixture::prepare_group(inner, seq, &prepared.records)?;
        if let Some(remote)=inner.remote.as_ref() {
            let id=format!("{}:{}",prepared.stored.operation_id.epoch,prepared.stored.operation_id.nonce);
            if remote.batch_tail_needs_checkpoint(&[(seq,id.clone(),&payload)]).await? {return Err(inner.request_checkpoint("group_remote_tail_room"));}
            let upload=remote.prepare_upload(seq-1,inner.journal.root()).await?;
            drop(guard.take());
            let uploaded=upload.upload_group(seq,id,&payload).await;
            *guard=Some(self.inner.lock().await);
            let inner=guard.as_mut().unwrap();
            let uploaded=uploaded?;
            if !inner.healthy || inner.state.seq.checked_add(1)!=Some(seq) {return Err(RecordError::RecoveryRequired);}
            inner.observe_time()?;
            if deadline.is_some_and(|t|t<=inner.evaluation_time_ms){return Err(RecordError::Busy);}
            let clock=inner.clock.clone();
            let min_time_ms=inner.evaluation_time_ms.max(inner.state.time_watermark_ms);
            inner.output.write().map_err(|_| RecordError::RecoveryRequired)?.point_pending = Some(output::PendingPoint::Group(pending.clone()));
            uploaded.publish_checked(inner.remote.as_mut().ok_or(RecordError::RecoveryRequired)?,move || {
                let now=temporal::checked_time(clock.as_ref(),min_time_ms)?;
                if deadline.is_some_and(|t|t<=now){return Err(RecordError::Busy);}
                Ok(())
            }).await?;
        }
        let inner=guard.as_mut().unwrap();
        inner.output.write().map_err(|_| RecordError::RecoveryRequired)?.point_pending = Some(output::PendingPoint::Group(pending));
        inner.append_operation(&payload,seq).await?;
        #[cfg(test)] if std::env::var("ANYSEEK_GROUP_CRASH_ROOT").ok().as_deref()==inner.journal.root().to_str(){std::process::exit(72);}
        #[cfg(test)] if inner.fail_after_durable {return Err(RecordError::DurablePending(seq));}
        let publication=async{
            for (record,credit) in prepared.records.iter().zip(credits){
                let (native,component)=credit.map_or((None,None),|(a,b)|(Some(a),Some(b)));
                inner.replay_context().publish_group_member(record,seq,native,component,true).await?;
            }
            let snapshot_bytes = prepared.snapshot_bytes;
            let receipt = prepared.install(&mut inner.state)?;
            inner.snapshot_bytes = snapshot_bytes;
            inner.index.finish_batch(seq, !use_tail).await?;
            #[cfg(test)]
            if let Some(view) = prepared_disk {
                inner.disk_read_fixture = Some(view);
            }
            Ok::<_, RecordError>(receipt)
        }.await;
        publication.map_err(|_| RecordError::DurablePending(seq))
    }
}
fn group_index_growth(
    prepared: &group_plan::Prepared, config: &RecordConfig,
) -> Result<(u64, usize), RecordError> {
    prepared.records.iter().try_fold((0u64, 0usize), |(bytes, updates), record| {
        let (growth, count) = build_budget::document_write_estimate(config, &record.record_id, record.document.as_ref())?;
        Ok((bytes.checked_add(growth).ok_or(RecordError::Busy)?,
            updates.checked_add(count).ok_or(RecordError::Busy)?))
    })
}
impl replay::Context<'_>{
    pub(super) async fn publish_group_member(&mut self,r:&Record,seq:u64,native:Option<lexical::memory::Admission>,component:Option<index_consumers::ComponentCredit>,publish_native:bool)->Result<(),RecordError>{
        let old=self.locations.get(&r.record_id).copied();
        if let Some(document)=&r.document {
            let id=self.index.append(r.record_id.clone(),r.version,seq,temporal::indexed(document,&r.temporal,r.ingested_at_ms),native,component,publish_native).await?;
            self.publish_location(id, &r.record_id);
        }else{self.locations.remove(&r.record_id);}
        if let Some(old)=old{self.index.retire(old).await?;}
        #[cfg(test)] if self.fail_publication_stage!=0{return Err(RecordError::DurablePending(seq));}
        Ok(())
    }
    pub(super) async fn replay_group(&mut self,prepared:group_plan::Prepared,publish_native:bool)->Result<(),RecordError>{
        let seq = prepared.stored.receipt.seq;
        let (growth, updates) = group_index_growth(&prepared, self.config)?;
        if growth>0&&!self.index.can_admit(growth,updates).await {if !publish_native{self.index.flush_replayed_native().await?;}self.stage_stable_tail().await?;}
        if growth>0&&!self.index.can_admit(growth,updates).await{return Err(storage("durable group exceeds replay tail capacity"));}
        prepared.admit_containers(self.state)?;
        for record in &prepared.records {
            self.publish_group_member(record, seq, None, None, publish_native).await?;
        }
        let snapshot_bytes = prepared.snapshot_bytes;
        prepared.install(self.state)?;
        *self.snapshot_bytes = snapshot_bytes;
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::sync::atomic::{AtomicU64, Ordering};
    use std::time::Duration;
    fn request(op:&str,version:u64,ids:&[&str])->GroupReplace {
        GroupReplace{operation_id:OperationId::new(op.into()),group_id:"group".into(),expected_group_version:version,
            records:ids.iter().map(|id|GroupRecord{record_id:(*id).into(),document:super::super::tests::write("unused",id,"alpha",ExpectedVersion::Any).document.unwrap(),temporal:None}).collect()}
    }
    #[tokio::test]
    async fn local_whole_group_retry_checkpoint_and_reopen(){
        let temp=tempfile::tempdir().unwrap();let path=temp.path().join("records");let cfg=super::super::tests::config();
        let p=RecordPartition::create(&path,cfg.clone()).await.unwrap();
        let first=request("first",0,&["a","b","c"]);let receipt=p.replace_group(first.clone()).await.unwrap();assert_eq!(receipt.seq,1);
        let next=request("next",1,&["a","d"]);let newer=p.replace_group(next.clone()).await.unwrap();assert_eq!(newer.seq,2);
        assert_eq!(p.replace_group(first).await.unwrap(),receipt);
        assert!(matches!(p.write(super::super::tests::write("ordinary","a","bad",ExpectedVersion::Any)).await,Err(RecordError::Conflict(_))));
        assert!(p.get("b").await.unwrap().is_none());assert_eq!(p.group_version("group").await.unwrap(),Some(2));
        assert_eq!(p.statistics().await.unwrap().physical_versions, 5);
        p.compact_journal().await.unwrap();
        p.finish_service_shutdown().await.unwrap();drop(p);
        let p=RecordPartition::open(&path,cfg.max_journal_bytes).await.unwrap();
        assert_eq!(p.replace_group(next).await.unwrap(),newer);assert_eq!(p.group_version("group").await.unwrap(),Some(2));
        let snapshot = p.read_groups(groups(&["group"]), read_deadline()).await.unwrap();
        assert_eq!(snapshot.visible_seq, newer.seq);
        assert_eq!(snapshot.groups[0].group_version, Some(2));
        assert_eq!(member_versions(&snapshot.groups[0]), [("a", 2), ("d", 1)]);
        assert_eq!(p.search("alpha".into(),None,SearchMode::Lexical,vec![],10).await.unwrap().count_total,2);
        let cleared=p.replace_group(request("clear",2,&[])).await.unwrap();assert_eq!(cleared.seq,3);assert_eq!(cleared.group_version,3);
        p.inner.lock().await.index.drain_indexes().await.unwrap();
        super::super::tests::wait_maintenance_idle(&p).await;
        p.finish_service_shutdown().await.unwrap();drop(p);
        let p=RecordPartition::open(&path,cfg.max_journal_bytes).await.unwrap();assert_eq!(p.group_version("group").await.unwrap(),Some(3));
        assert_eq!(p.search("alpha".into(),None,SearchMode::Lexical,vec![],10).await.unwrap().count_total,0);p.finish_service_shutdown().await.unwrap();
    }

    fn groups(ids: &[&str]) -> GroupRead {
        GroupRead { group_ids: ids.iter().map(|id| (*id).to_owned()).collect(), fields: vec!["body".into()] }
    }

    fn read_deadline() -> tokio::time::Instant {
        tokio::time::Instant::now() + Duration::from_secs(20)
    }

    fn member_versions(group: &GroupSnapshot) -> Vec<(&str, u64)> {
        group.records.iter().map(|row| (row.record_id.as_str(), row.version)).collect()
    }

    #[tokio::test]
    async fn group_read_keeps_one_cut_across_replacement_and_rejects_failed_publication() {
        let temp = tempfile::tempdir().unwrap();
        let root = temp.path().join("records");
        let p = RecordPartition::create(&root, super::super::tests::config()).await.unwrap();
        p.replace_group(request("old", 0, &["a", "b"])).await.unwrap();
        let mut other = request("other", 0, &["d"]);
        other.group_id = "second".into();
        let before = p.replace_group(other).await.unwrap().seq;
        let pause = root.join(".test-group-read-captured");
        std::fs::write(&pause, b"pause").unwrap();
        let reader = p.clone();
        let old = tokio::spawn(async move {
            reader.read_groups(groups(&["second", "group"]), read_deadline()).await.unwrap()
        });
        tokio::time::timeout(Duration::from_secs(10), async {
            while !root.join(".test-group-read-captured-entered").exists() {
                tokio::time::sleep(Duration::from_millis(5)).await;
            }
        }).await.unwrap();
        let new = p.replace_group(request("new", 1, &["a", "c"])).await.unwrap();
        std::fs::remove_file(pause).unwrap();
        let old = old.await.unwrap();
        assert_eq!(old.visible_seq, before);
        assert_eq!(old.groups[0].group_id, "second");
        assert_eq!(member_versions(&old.groups[0]), [("d", 1)]);
        assert_eq!(old.groups[1].group_version, Some(1));
        assert_eq!(member_versions(&old.groups[1]), [("a", 1), ("b", 1)]);

        let (fresh, output) = p.read_groups_with_output(groups(&["group"]), read_deadline()).await.unwrap();
        assert_eq!(fresh.visible_seq, new.seq);
        assert_eq!(fresh.groups[0].group_version, Some(2));
        assert_eq!(member_versions(&fresh.groups[0]), [("a", 2), ("c", 1)]);
        p.inner.lock().await.fail_after_durable = true;
        assert!(matches!(p.replace_group(request("failed", 2, &[])).await, Err(RecordError::DurablePending(_))));
        assert_eq!(output.deliver_after_publication(|| ()).await, Err(RecordError::RecoveryRequired));
        assert!(matches!(p.read_groups(groups(&["group"]), read_deadline()).await, Err(RecordError::RecoveryRequired)));
    }

    struct GroupClock(AtomicU64);

    impl temporal::Clock for GroupClock {
        fn now_ms(&self) -> Result<u64, RecordError> {
            Ok(self.0.load(Ordering::Acquire))
        }
    }

    #[tokio::test]
    async fn group_read_deadline_keeps_expired_group_version_without_body() {
        let temp = tempfile::tempdir().unwrap();
        let p = RecordPartition::create(&temp.path().join("records"), super::super::tests::config()).await.unwrap();
        let now = p.inner.lock().await.observe_time().unwrap();
        let clock = Arc::new(GroupClock(AtomicU64::new(now)));
        p.inner.lock().await.set_clock(clock.clone());
        let mut expiring = request("expiring", 0, &["due", "stays"]);
        let expiry = now + 1_000;
        expiring.records[0].temporal = Some(TemporalMetadata { expire_at_ms: Some(expiry), ..Default::default() });
        let receipt = p.replace_group(expiring).await.unwrap();
        let (before, output) = p.read_groups_with_output(groups(&["group"]), read_deadline()).await.unwrap();
        assert_eq!(member_versions(&before.groups[0]), [("due", 1), ("stays", 1)]);
        clock.0.store(expiry, Ordering::Release);
        assert_eq!(output.deliver_after_publication(|| ()).await, Err(RecordError::Busy));
        let after = p.read_groups(groups(&["group"]), read_deadline()).await.unwrap();
        assert_eq!(after.visible_seq, receipt.seq);
        assert_eq!(after.evaluation_time_ms, expiry);
        assert_eq!(after.groups[0].group_version, Some(1));
        assert_eq!(member_versions(&after.groups[0]), [("stays", 1)]);
    }

    #[tokio::test]
    async fn oversized_group_confirms_one_decision_after_index_publication() {
        use std::time::Duration;

        let temp = tempfile::tempdir().unwrap();
        let root = temp.path().join("records");
        let mut cfg = super::super::tests::config();
        cfg.max_record_bytes = 1024 * 1024;
        cfg.max_journal_bytes = 32 * 1024 * 1024;
        let p = RecordPartition::create(&root, cfg).await.unwrap();
        let lanes = ["lexical", "vector"];
        for lane in lanes {
            std::fs::write(root.join(format!(".test-{lane}-consumer-pause")), b"pause").unwrap();
        }
        let mut command = request("large", 0, &["a", "b", "c"]);
        for row in &mut command.records {
            row.document.insert("payload".into(), "x".repeat(768 * 1024).into());
        }
        let mut writer = {
            let p = p.clone();
            let command = command.clone();
            tokio::spawn(async move { p.replace_group(command).await })
        };
        tokio::time::timeout(Duration::from_secs(5), async {
            for lane in lanes {
                while !root.join(format!(".test-{lane}-consumer-started")).exists() {
                    if writer.is_finished() {
                        panic!("group finished before index publication: {:?}", (&mut writer).await);
                    }
                    tokio::time::sleep(Duration::from_millis(5)).await;
                }
            }
        }).await.unwrap();
        assert!(tokio::time::timeout(Duration::from_millis(20), &mut writer).await.is_err());
        for lane in lanes {
            std::fs::remove_file(root.join(format!(".test-{lane}-consumer-pause"))).unwrap();
        }
        let receipt = tokio::time::timeout(Duration::from_secs(5), writer).await.unwrap().unwrap().unwrap();
        assert_eq!((receipt.seq, receipt.group_version, receipt.record_count), (1, 1, 3));
        let progress = p.committed_progress().await;
        assert_eq!((progress.committed_seq, progress.lexical_seq, progress.vector_seq), (Some(1), 1, 1));
        assert_eq!(p.search("alpha".into(), None, SearchMode::Lexical, vec![], 10).await.unwrap().count_total, 3);
        assert_eq!(p.replace_group(command).await.unwrap(), receipt);
        p.finish_service_shutdown().await.unwrap();
    }

    #[tokio::test]
    async fn invalid_suffix_and_durable_failure_leave_no_half_group(){
        let temp=tempfile::tempdir().unwrap();let path=temp.path().join("records");let cfg=super::super::tests::config();
        let p=RecordPartition::create(&path,cfg.clone()).await.unwrap();let mut bad=request("bad",0,&["a","b"]);bad.records[1].document.insert("vector".into(),serde_json::json!([1]));
        assert!(p.replace_group(bad).await.is_err());assert_eq!(p.inner.lock().await.state.seq,0);
        let request=request("durable",0,&["a","b"]);p.inner.lock().await.fail_after_durable=true;
        assert_eq!(p.replace_group(request.clone()).await,Err(RecordError::DurablePending(1)));
        assert!(p.get("a").await.is_err());p.finish_service_shutdown().await.unwrap();drop(p);
        let p=RecordPartition::open(&path,cfg.max_journal_bytes).await.unwrap();assert_eq!(p.replace_group(request).await.unwrap().seq,1);
        assert_eq!(p.search("alpha".into(),None,SearchMode::Lexical,vec![],10).await.unwrap().count_total,2);p.finish_service_shutdown().await.unwrap();
    }
    #[tokio::test]
    #[ignore = "invoked by group WAL crash parent"]
    async fn group_wal_crash_worker(){
        let root=PathBuf::from(std::env::var("ANYSEEK_GROUP_CRASH_ROOT").unwrap());
        let config = super::super::tests::config();
        if std::env::var_os("ANYSEEK_GROUP_CRASH_WITHDRAW").is_some() {
            let p = RecordPartition::open(&root, config.max_journal_bytes).await.unwrap();
            let _ = p.withdraw_group(crash_withdrawal()).await;
        } else {
            let p = RecordPartition::create(&root, config).await.unwrap();
            let _ = p.replace_group(request("crash", 0, &["a", "b"])).await;
        }
        panic!("crash hook was not reached");
    }
    fn crash_withdrawal() -> GroupWithdrawal {
        GroupWithdrawal {
            operation_id: OperationId::new("withdraw-at-crash".into()),
            group_id: "group".into(),
            expected_group_version: 1,
            record_ids: vec!["b".into()],
        }
    }

    #[tokio::test]
    async fn group_wal_withdrawal_recovers_receipt_and_preserves_retained_records() {
        let temp = tempfile::tempdir().unwrap();
        let path = temp.path().join("records");
        let config = super::super::tests::config();
        let p = RecordPartition::create(&path, config.clone()).await.unwrap();
        p.replace_group(request("seed-withdrawal", 0, &["a", "b", "c"])).await.unwrap();
        let retained = serde_json::to_value(p.get("a").await.unwrap().unwrap()).unwrap();
        p.compact_journal().await.unwrap();
        p.finish_service_shutdown().await.unwrap();
        drop(p);

        let output = std::process::Command::new(std::env::current_exe().unwrap())
            .args(["--exact", "record::group_write::tests::group_wal_crash_worker", "--ignored", "--nocapture"])
            .env("ANYSEEK_GROUP_CRASH_ROOT", &path)
            .env("ANYSEEK_GROUP_CRASH_WITHDRAW", "1")
            .output().unwrap();
        assert_eq!(output.status.code(), Some(72), "{}", String::from_utf8_lossy(&output.stderr));

        let reopened = RecordPartition::open(&path, config.max_journal_bytes).await.unwrap();
        let receipt = reopened.withdraw_group(crash_withdrawal()).await.unwrap();
        assert_eq!((receipt.seq, receipt.group_version, receipt.record_count), (2, 2, 2));
        assert!(reopened.get("b").await.unwrap().is_none());
        assert_eq!(serde_json::to_value(reopened.get("a").await.unwrap().unwrap()).unwrap(), retained);
        assert_eq!(reopened.search("alpha".into(), None, SearchMode::Lexical, vec![], 10).await.unwrap().count_total, 2);
        let members = reopened.read_groups(groups(&["group"]), read_deadline()).await.unwrap();
        assert_eq!(members.visible_seq, 2);
        assert_eq!(member_versions(&members.groups[0]), [("a", 1), ("c", 1)]);
        assert_eq!(reopened.compact_journal().await.unwrap(), 2);
        {
            let inner = reopened.inner.lock().await;
            let certificate = serde_json::to_value(inner.anchor.as_ref().unwrap()).unwrap();
            assert_eq!(certificate["state_blocks"].as_array().unwrap().len(), 1);
        }
        reopened.finish_service_shutdown().await.unwrap();
        drop(reopened);
        let sealed = RecordPartition::open(&path, config.max_journal_bytes).await.unwrap();
        assert_eq!(sealed.withdraw_group(crash_withdrawal()).await.unwrap(), receipt);
        let members = sealed.read_groups(groups(&["group"]), read_deadline()).await.unwrap();
        assert_eq!(members.visible_seq, 2);
        assert_eq!(member_versions(&members.groups[0]), [("a", 1), ("c", 1)]);
        sealed.finish_service_shutdown().await.unwrap();
    }

    #[tokio::test]
    async fn group_wal_process_exit_recovers_single_decision(){
        let temp=tempfile::tempdir().unwrap();let path=temp.path().join("records");
        let output=std::process::Command::new(std::env::current_exe().unwrap())
            .args(["--exact","record::group_write::tests::group_wal_crash_worker","--ignored","--nocapture"])
            .env("ANYSEEK_GROUP_CRASH_ROOT",&path).output().unwrap();
        assert_eq!(output.status.code(),Some(72),"{}",String::from_utf8_lossy(&output.stderr));
        let p=RecordPartition::open(&path,super::super::tests::config().max_journal_bytes).await.unwrap();
        assert_eq!(p.replace_group(request("crash",0,&["a","b"])).await.unwrap().seq,1);
        assert_eq!(p.search("alpha".into(),None,SearchMode::Lexical,vec![],10).await.unwrap().count_total,2);
        assert_eq!(p.statistics().await.unwrap().physical_versions, 2);
        p.finish_service_shutdown().await.unwrap();
    }

}
