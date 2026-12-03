//! Numeric, attempt-local maintenance diagnostics. Never log records, queries,
//! operation IDs, object paths, credentials, or serialized State.
use std::time::Instant;

/// Exit timing includes errors/cancellation: it is not a success counter.
/// Nested phases overlap and must not be summed into total elapsed time.
pub(super) struct Phase {
    name: &'static str,
    seq: u64,
    started: Instant,
}
impl Phase {
    pub(super) fn new(name: &'static str, seq: u64) -> Self {
        #[cfg(test)] tests::trace_timings();
        log::debug!("record_maintenance phase={name} seq={seq} event=enter");
        Self {name,seq,started:Instant::now()}
    }
}
impl Drop for Phase {
    fn drop(&mut self) {
        log::info!("record_maintenance phase={} seq={} event=exit elapsed_us={}",
            self.name,self.seq,self.started.elapsed().as_micros());
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    #[tokio::test]
    async fn source_proof_budget_tracks_live_metadata_not_accumulated_payload_slack() {
        const CHILD:&str="ANYSEEK_SOURCE_PROOF_BUDGET_CHILD";
        if std::env::var_os(CHILD).is_none() {
            let output=std::process::Command::new(std::env::current_exe().unwrap())
                .args(["--exact","record::maintenance::tests::source_proof_budget_tracks_live_metadata_not_accumulated_payload_slack","--nocapture"])
                .env(CHILD,"1").output().unwrap();
            assert!(output.status.success(),"{}\n{}",String::from_utf8_lossy(&output.stdout),String::from_utf8_lossy(&output.stderr));
            return;
        }
        use crate::storage::build_budget::{fill_memory_except_for_test,fill_memory_for_test,used_memory_for_test};
        let mut outcomes=Vec::new();
        for anchored in [false,true] {
            let root=tempfile::tempdir().unwrap();let path=root.path().join("records");
            let mut settings=super::super::tests::config();
            settings.max_record_bytes=16*1024;settings.max_journal_bytes=32*1024*1024;
            let p=RecordPartition::create(&path,settings.clone()).await.unwrap();
            let mut shared_prefix=0;
            for i in 0..128 {
                p.write(super::super::tests::write(&format!("op-{i}"),&format!("r\\\"中-{i}"),
                    &"payload ".repeat(1024),ExpectedVersion::Absent)).await.unwrap();
                if anchored && i==15 {
                    p.compact_journal().await.unwrap();
                    shared_prefix=p.inner.lock().await.state.value_bytes().unwrap();
                }
            }
            // This test measures SourceProof's temporary ownership using the
            // process-wide counter. Acknowledged visible rows may still be
            // materializing; settle that unrelated owner before freezing it.
            p.inner.lock().await.index.join_materializers().await.unwrap();
            let (proof,expected)={let mut inner=p.inner.lock().await;
                assert_eq!(inner.anchor.is_some(),anchored);
                (SourceProof::capture(&mut inner).unwrap(),inner.state.try_clone().unwrap())};
            // Independent full serialization is the oracle for metadata. In
            // the empty bootstrap case only current metadata, one worst-case
            // frame and temporary decode/planning owners may fit. Anchored
            // replay keeps its existing bound for newly replayed values.
            let exact=checkpoint_codec::json_length(&expected).unwrap();
            let metadata=expected.container_bytes(exact).unwrap();
            let frame=proof.frames.iter().map(Vec::len).max().unwrap();
            let suffix_values=if anchored {expected.value_bytes().unwrap()-shared_prefix}else{0};
            let allowance=((suffix_values+metadata+3*frame) as u64)*32+4*1024*1024;
            let pressure=fill_memory_except_for_test(allowance);
            let before=used_memory_for_test();
            let result=proof.verify(&path,&settings,&expected);
            assert_eq!(used_memory_for_test(),before,"proof must release all temporary ownership");
            outcomes.push((anchored,result));
            drop(pressure);
            assert!(proof.verify(&path,&settings,&expected).is_ok());
            let full=fill_memory_for_test();
            assert!(proof.verify(&path,&settings,&expected).is_err(),"real admission must remain enforced");
            drop(full);
            assert_eq!(expected.seq,128);assert_eq!(expected.operations.len(),128);
            drop(proof);drop(expected);drop(p);
        }
        assert!(outcomes.iter().all(|(_,r)|r.is_ok()),"{outcomes:?}");
    }
    #[tokio::test]
    async fn empty_bootstrap_proof_rejects_same_size_wal_value_and_handles_updates() {
        use super::super::tests::{config,write};
        let root=tempfile::tempdir().unwrap();
        let path=root.path().join("records");
        let settings=config();
        let p=RecordPartition::create(&path,settings.clone()).await.unwrap();
        let a=p.write(write("a","a","alpha",ExpectedVersion::Absent)).await.unwrap();
        p.write(write("b","b","bravo",ExpectedVersion::Absent)).await.unwrap();
        {
            let (mut proof,expected)={
                let mut inner=p.inner.lock().await;
                (SourceProof::capture(&mut inner).unwrap(),inner.state.try_clone().unwrap())
            };
            proof.verify(&path,&settings,&expected).unwrap();
            let original=proof.frames.last().unwrap().clone();
            for change_record in [true,false] {
                let Entry::Applied(mut decision)=proof_decode::mutation(&original).unwrap() else {panic!("ordinary write frame")};
                if change_record {
                    decision.request.document.as_mut().unwrap().insert("body".into(),serde_json::json!("zebra"));
                } else {
                    decision.request.operation_id.nonce="c".into();
                }
                let changed=encode_entry(&Entry::Applied(decision)).unwrap();
                assert_eq!(changed.len(),original.len(),"length cannot distinguish these values");
                *proof.frames.last_mut().unwrap()=changed;
                assert_eq!(proof.verify(&path,&settings,&expected),Err(storage("replayed State differs from live State")));
            }
        }
        let update=write("update","a","delta",ExpectedVersion::Match(a.version));
        let latest=p.write(update.clone()).await.unwrap();
        {
            let (proof,expected)={
                let mut inner=p.inner.lock().await;
                (SourceProof::capture(&mut inner).unwrap(),inner.state.try_clone().unwrap())
            };
            // The intermediate version must be replayed from its own WAL
            // bytes, never borrowed from the final record with the same id.
            assert_eq!(expected.records.len(),2);
            assert_eq!(expected.operations.len(),3);
            proof.verify(&path,&settings,&expected).unwrap();
        }
        assert_eq!(p.compact_journal().await.unwrap(),latest.seq);
        p.finish_service_shutdown().await.unwrap();
        drop(p);
        let p=RecordPartition::open(&path,settings.max_journal_bytes).await.unwrap();
        assert_eq!(p.write(update).await.unwrap(),latest);
        assert_eq!(p.get("a").await.unwrap().unwrap().document.unwrap()["body"],"delta");
        p.finish_service_shutdown().await.unwrap();

        // An actual owned Automatic job must not select a successor when a
        // same-size live value disagrees with the still-valid committed WAL.
        let path=root.path().join("mismatch");
        let p=RecordPartition::create(&path,settings.clone()).await.unwrap();
        p.write(write("b","b","bravo",ExpectedVersion::Absent)).await.unwrap();
        let before={
            let mut inner=p.inner.lock().await;
            let length=state_proof::length(&inner.state).unwrap();
            inner.state.records.edit("b",0,|r| {
                r.document.as_mut().unwrap().insert("body".into(),serde_json::json!("zebra"));
                Ok(())
            }).unwrap();
            assert_eq!(state_proof::length(&inner.state).unwrap(),length);
            (inner.journal.generation(),inner.journal.physical_bytes())
        };
        let job=p.start_index_job(std::time::Duration::from_secs(15),true).unwrap();
        assert_eq!(job.finish().await,Err(storage("replayed State differs from live State")));
        {
            let inner=p.inner.lock().await;
            assert!(inner.anchor.is_none());
            assert_eq!((inner.journal.generation(),inner.journal.physical_bytes()),before);
        }
        p.finish_service_shutdown().await.unwrap();
        drop(p);
        let p=RecordPartition::open(&path,settings.max_journal_bytes).await.unwrap();
        assert_eq!(p.get("b").await.unwrap().unwrap().document.unwrap()["body"],"bravo");
        p.finish_service_shutdown().await.unwrap();
    }
    // One fault at every real synchronous admission site catches errors lost
    // inside serde and journal visitors, not just the first scratch reservation.
    #[tokio::test]
    async fn source_proof_bootstrap_shared_pressure_preserves_busy() {source_proof_pressure_case(false,false).await;}
    #[tokio::test]
    async fn source_proof_anchored_shared_pressure_preserves_busy() {source_proof_pressure_case(true,false).await;}
    #[tokio::test]
    async fn source_proof_expiry_and_history_suffix_preserve_busy_and_recover() {
        source_proof_pressure_case(false,true).await;
        source_proof_pressure_case(true,true).await;
    }
    async fn source_proof_pressure_case(anchored:bool,events:bool) {
        use crate::storage::build_budget::{refuse_shared_at_for_test,used_memory_for_test};
        {
            let temp=tempfile::tempdir().unwrap();let path=temp.path().join("records");
            let settings=super::super::tests::config();
            let p=RecordPartition::create(&path,settings.clone()).await.unwrap();
            struct ProofClock(std::sync::atomic::AtomicU64);
            impl temporal::Clock for ProofClock {
                fn now_ms(&self)->Result<u64,RecordError>{Ok(self.0.load(std::sync::atomic::Ordering::SeqCst))}
            }
            let now=SystemTime::now().duration_since(UNIX_EPOCH).unwrap().as_millis() as u64;
            let clock=Arc::new(ProofClock(std::sync::atomic::AtomicU64::new(now)));
            p.inner.lock().await.set_clock(clock.clone());
            let mut first=super::super::tests::write("first","a","alpha",ExpectedVersion::Absent);
            if events {first.temporal=Some(TemporalMetadata{expire_at_ms:Some(now+100),..Default::default()});}
            p.write(first).await.unwrap();
            if anchored {p.compact_journal().await.unwrap();}
            p.write(super::super::tests::write("second","b","beta",ExpectedVersion::Absent)).await.unwrap();
            if events {
                let at=now+settings.history.retention_ms+1000;clock.0.store(at,std::sync::atomic::Ordering::SeqCst);
                let _writer=p.writer.lock().await;let mut inner=p.inner.lock().await;
                inner.expire_due().await.unwrap();inner.trim_history(at).await.unwrap();
                assert_eq!(inner.state.seq,3);assert!(inner.state.records.load("a").unwrap().unwrap().expired_at_ms.is_some());assert!(inner.state.history.floor>0);
            }
            let (mut proof,expected)={let mut inner=p.inner.lock().await;
                // Settle acknowledged background owners before asserting exact
                // global accounting. Do this before applying any test pressure.
                inner.index.drain_indexes().await.unwrap();
                inner.index.join_materializers().await.unwrap();
                (SourceProof::capture(&mut inner).unwrap(),inner.state.try_clone().unwrap())};
            if !anchored && !events {
                // Include retained Shared values in the bootstrap decoder,
                // which a newly created empty bootstrap would not exercise.
                let frame=encode_entry(&Entry::Checkpoint{config:settings.clone(),state:expected.try_clone().unwrap()}).unwrap();
                proof._memory=crate::storage::build_budget::reserve_memory(frame.len() as u64).unwrap();
                proof.frames=vec![frame];
            }
            proof.verify(&path,&settings,&expected).unwrap();
            let actual_pressure=crate::storage::build_budget::fill_memory_for_test();
            assert_eq!(proof.verify(&path,&settings,&expected),Err(RecordError::Busy));
            drop(actual_pressure);proof.verify(&path,&settings,&expected).unwrap();
            let mut failures=Vec::new();let mut hits=0;let mut complete=false;
            for ordinal in 0..256 {
                let before=used_memory_for_test();
                let (result,hit)=refuse_shared_at_for_test(ordinal,||proof.verify(&path,&settings,&expected));
                assert_eq!(used_memory_for_test(),before,"leaked proof admission at {anchored}/{ordinal}");
                if !hit {result.unwrap();complete=true;break;}
                hits+=1;
                if result!=Err(RecordError::Busy){failures.push((ordinal,result));}
                proof.verify(&path,&settings,&expected).unwrap();
            }
            assert!(complete,"admission sweep exceeded its bounded probe count");
            eprintln!("proof admission sweep anchored={anchored} events={events} refusal_points={hits}");
            assert!(hits>2,"fixture must cover nested admission");
            assert!(failures.is_empty(),"anchored={anchored}, events={events}, shared refusals misclassified: {failures:?}");
            if events {
                assert!(proof.frames.iter().any(|frame|matches!(serde_json::from_slice::<Entry>(frame),Ok(Entry::Expired(_)))));
                assert!(proof.frames.iter().any(|frame|matches!(serde_json::from_slice::<Entry>(frame),Ok(Entry::HistoryTrim(_)))));
            }
            p.finish_service_shutdown().await.unwrap();drop(p);
            let reopened=RecordPartition::open(&path,settings.max_journal_bytes).await.unwrap();
            {let inner=reopened.inner.lock().await;assert_eq!(inner.state.seq,expected.seq);assert_eq!(inner.state.history.floor,expected.history.floor);
                if events {assert!(inner.state.records.load("a").unwrap().unwrap().expired_at_ms.is_some());assert!(inner.state.records.load("a").unwrap().unwrap().document.is_none());}}
            reopened.finish_service_shutdown().await.unwrap();
        }
    }
    #[tokio::test]
    async fn source_proof_busy_automatic_retry_and_cancel_preserve_authority() {
        use super::super::tests::{config,write,wait_maintenance_idle};
        for cancel in [false,true] {
            let temp=tempfile::tempdir().unwrap();let root=temp.path().join("records");
            let p=RecordPartition::create(&root,config()).await.unwrap();
            let request=write("receipt","a","alpha",ExpectedVersion::Absent);
            let receipt=p.write(request.clone()).await.unwrap();
            let before={let inner=p.inner.lock().await;(inner.journal.physical_bytes(),serde_json::to_vec(&inner.anchor).unwrap(),inner.state.seq)};
            std::fs::write(root.join(".test-source-proof-refuse"),b"0").unwrap();
            if cancel {
                std::fs::write(root.join(".test-indexer-pause"),b"pause").unwrap();
                let job=p.start_compact_job().unwrap();let completion=job.handle.abort_handle();
                tokio::time::timeout(std::time::Duration::from_secs(5),async {
                    while !root.join(".test-indexer-started").exists(){tokio::time::sleep(std::time::Duration::from_millis(5)).await;}
                }).await.unwrap();
                drop(job); // Owned work survives cancellation of its waiter.
                std::fs::remove_file(root.join(".test-indexer-pause")).unwrap();
                tokio::time::timeout(std::time::Duration::from_secs(10),async {
                    while !completion.is_finished(){tokio::time::sleep(std::time::Duration::from_millis(5)).await;}
                }).await.unwrap();
            } else {assert_eq!(p.compact_journal().await,Err(RecordError::Busy));}
            assert!(root.join(".test-source-proof-refused").exists());
            {let inner=p.inner.lock().await;assert!(inner.healthy);assert!(!inner.output.read().unwrap().fenced);assert!(inner.background.is_none());
                assert_eq!((inner.journal.physical_bytes(),serde_json::to_vec(&inner.anchor).unwrap(),inner.state.seq),before);}
            // Automatic worker sees the same pressure, retains the request and
            // remains healthy; only service ticks (no client writes) retry it.
            p.inner.lock().await.request_checkpoint("test_source_memory");
            p.maintenance_tick().await;wait_maintenance_idle(&p).await;
            {let inner=p.inner.lock().await;assert!(inner.healthy);assert!(!inner.output.read().unwrap().fenced);assert!(inner.maintenance_requested.is_some());assert_eq!(inner.state.seq,receipt.seq);}
            std::fs::remove_file(root.join(".test-source-proof-refuse")).unwrap();
            tokio::time::timeout(std::time::Duration::from_secs(20),async {
                loop {p.maintenance_tick().await;wait_maintenance_idle(&p).await;if p.inner.lock().await.maintenance_requested.is_none(){break;}}
            }).await.unwrap();
            assert_eq!(p.write(request.clone()).await.unwrap(),receipt);
            p.finish_service_shutdown().await.unwrap();drop(p);
            let p=RecordPartition::open(&root,config().max_journal_bytes).await.unwrap();
            assert_eq!(p.write(request).await.unwrap(),receipt);p.finish_service_shutdown().await.unwrap();
        }
    }
    #[tokio::test]
    async fn source_proof_pressure_does_not_certify_corrupt_selected_files() {
        use super::super::tests::{config,write};
        let temp=tempfile::tempdir().unwrap();let root=temp.path().join("records");
        let p=RecordPartition::create(&root,config()).await.unwrap();
        let request=write("receipt","a","alpha",ExpectedVersion::Absent);
        let receipt=p.write(request.clone()).await.unwrap();p.compact_journal().await.unwrap();
        let selected=p.inner.lock().await.anchor.clone().unwrap();
        let member=selected.retained_packages()[0].path(&root).unwrap().join("schema.json");
        let original=std::fs::read(&member).unwrap();
        std::fs::write(root.join(".test-indexer-pause"),b"pause").unwrap();
        std::fs::write(root.join(".test-source-proof-refuse"),b"0").unwrap();
        let job=p.start_compact_job().unwrap();
        tokio::time::timeout(std::time::Duration::from_secs(5),async {
            while !root.join(".test-indexer-started").exists(){tokio::time::sleep(std::time::Duration::from_millis(5)).await;}
        }).await.unwrap();
        std::fs::write(&member,b"corrupt").unwrap();
        std::fs::remove_file(root.join(".test-indexer-pause")).unwrap();
        assert_eq!(job.finish().await,Err(RecordError::Busy));
        {let inner=p.inner.lock().await;assert!(inner.healthy);assert_eq!(inner.anchor.as_ref().unwrap().identity(),selected.identity());}
        std::fs::remove_file(root.join(".test-source-proof-refuse")).unwrap();
        assert_eq!(p.compact_journal().await,Err(RecordError::RecoveryRequired));
        {let inner=p.inner.lock().await;assert!(!inner.healthy);assert!(inner.output.read().unwrap().fenced);assert_eq!(inner.anchor.as_ref().unwrap().identity(),selected.identity());}
        drop(p);assert!(RecordPartition::open(&root,config().max_journal_bytes).await.is_err());
        std::fs::write(&member,original).unwrap();
        let p=RecordPartition::open(&root,config().max_journal_bytes).await.unwrap();
        assert_eq!(p.write(request).await.unwrap(),receipt);p.finish_service_shutdown().await.unwrap();
    }
    struct Timings;
    impl log::Log for Timings {
        fn enabled(&self,metadata:&log::Metadata<'_>)->bool {metadata.level()<=log::Level::Debug}
        fn log(&self,record:&log::Record<'_>) {
            if self.enabled(record.metadata()) && record.args().to_string().starts_with("record_maintenance") {
                // Test evidence is an opt-in file, never library terminal output.
                // Open once: repeated Windows file opens would perturb the timing
                // being diagnosed. Unbuffered writes retain the last entered phase
                // even when the test unwinds before the worker finishes.
                use std::io::Write;
                static FILE:std::sync::LazyLock<Option<std::sync::Mutex<std::fs::File>>>=std::sync::LazyLock::new(|| {
                    let path=std::env::var_os("ANYSEEK_TEST_PHASE_TIMINGS")?;
                    std::fs::OpenOptions::new().create(true).append(true).open(path).ok().map(std::sync::Mutex::new)
                });
                if let Some(file)=FILE.as_ref() {
                    if let Ok(mut file)=file.lock() {
                        static START:std::sync::LazyLock<Instant>=std::sync::LazyLock::new(Instant::now);
                        let _=writeln!(file,"{} trace_elapsed_us={}",record.args(),START.elapsed().as_micros());
                    }
                }
            }
        }
        fn flush(&self) {}
    }
    pub(super) fn trace_timings() {
        static LOGGER:Timings=Timings;
        if std::env::var_os("ANYSEEK_TEST_PHASE_TIMINGS").is_some() && log::set_logger(&LOGGER).is_ok() {log::set_max_level(log::LevelFilter::Debug);}
    }
    #[tokio::test]
    async fn worker_rejection_retries_without_client_traffic() {
        let root=tempfile::tempdir().unwrap();
        let hot=RecordPartition::create(&root.path().join("hot"),super::super::tests::config()).await.unwrap();
        let cold=RecordPartition::create(&root.path().join("cold"),super::super::tests::config()).await.unwrap();
        let second=RecordPartition::create(&root.path().join("second"),super::super::tests::config()).await.unwrap();
        let workers=indexer::WORKERS.clone().acquire_many_owned(2).await.unwrap();
        for p in [&hot,&cold,&second] {
            p.inner.lock().await.request_checkpoint("test_worker_pressure");
            p.kick_maintenance().await;
            assert!(p.inner.lock().await.maintenance_requested.is_some());
        }
        // Repeated hot requests must deduplicate while the cold collection waits.
        for _ in 0..32 {hot.kick_maintenance().await;}
        drop(workers);
        let completed=std::sync::Arc::new(std::sync::atomic::AtomicUsize::new(0));
        let hot_completed=completed.clone();
        let hot_load=tokio::spawn(async move {
            super::super::tests::wait_maintenance_idle(&hot).await;
            for i in 0..8 {
                let expected=if i==0 {ExpectedVersion::Absent}else{ExpectedVersion::Match(i)};
                hot.write(super::super::tests::write(&format!("hot-{i}"),"hot","alpha",expected)).await.unwrap();
                hot.inner.lock().await.request_checkpoint("test_hot_checkpoint");
                hot.kick_maintenance().await;
                super::super::tests::wait_maintenance_idle(&hot).await;
                assert!(hot.inner.lock().await.maintenance_requested.is_none());
                hot_completed.fetch_add(1,std::sync::atomic::Ordering::SeqCst);
            }
        });
        let result=tokio::time::timeout(std::time::Duration::from_secs(10),async {
            for p in [&cold,&second] {
                loop {
                    if p.inner.lock().await.maintenance_requested.is_none(){break;}
                    tokio::time::sleep(std::time::Duration::from_millis(10)).await;
                }
            }
        }).await;
        assert!(result.is_ok(),"cold maintenance must progress without a new request under bounded hot load: {result:?}; cold_requested={:?} second_requested={:?} hot_completed={}",
            cold.inner.try_lock().map(|inner|inner.maintenance_requested.is_some()),
            second.inner.try_lock().map(|inner|inner.maintenance_requested.is_some()),
            completed.load(std::sync::atomic::Ordering::SeqCst));
        // Fairness is the cold collections' deadline above. Completing all
        // eight hot checkpoints is cleanup, not a cold-starvation assertion.
        tokio::time::timeout(std::time::Duration::from_secs(30),hot_load).await
            .expect("hot maintenance load did not finish during bounded cleanup")
            .expect("hot maintenance load failed");
        assert!(!cold.inner.lock().await.maintenance_pending);
    }

    #[tokio::test]
    async fn native_hard_pressure_returns_busy_before_accepting_and_worker_makes_progress() {
        trace_timings();
        use super::super::tests::{config,path,write};
        let root=path();let mut settings=config();
        let lifecycle=std::sync::Arc::new(crate::resources::Lifecycle::default());
        let activity=lifecycle.enter().unwrap();
        let (p,request,receipt)=activity.run(async {
        let p=RecordPartition::create(&root,settings.clone()).await.unwrap();
        for i in 0..1024 {
            let expected=if i==0 {ExpectedVersion::Absent}else{ExpectedVersion::Match(i)};
            p.write(write(&format!("op-{i}"),"existing","alpha",expected)).await.unwrap();
        }
        std::fs::write(root.join(".test-cache-merge-pause"),b"pause").unwrap();
        let workers=indexer::WORKERS.clone().acquire_many_owned(2).await.unwrap();
        p.write(write("op-1024","existing","alpha",ExpectedVersion::Match(1024))).await.unwrap();
        assert!(p.inner.lock().await.maintenance_pending);
        drop(workers);
        tokio::time::timeout(std::time::Duration::from_secs(5),async {
            while !root.join(".test-cache-merge-started").exists(){tokio::time::sleep(std::time::Duration::from_millis(5)).await;}
        }).await.unwrap();
        let mut last=None;
        for i in 1025..1152 {
            let request=write(&format!("op-{i}"),"existing","alpha",ExpectedVersion::Match(i));
            let receipt=p.write(request.clone()).await.unwrap();last=Some((request,receipt));
        }
        let request=write("blocked","new","beta",ExpectedVersion::Absent);
        assert!(matches!(p.write(request.clone()).await,Err(RecordError::Busy)));
        {let inner=p.inner.lock().await;assert_eq!(inner.state.seq,1152);assert!(inner.anchor.is_none());}
        assert!(tokio::time::timeout(std::time::Duration::from_secs(2),p.get("new")).await.unwrap().unwrap().is_none());
        let found=tokio::time::timeout(std::time::Duration::from_secs(2),p.search("alpha".into(),None,SearchMode::Lexical,vec![],1)).await.unwrap().unwrap();
        assert_eq!(found.hits.len(),1);
        let (old,receipt)=last.unwrap();assert_eq!(p.write(old).await.unwrap(),receipt);
        assert!(matches!(tokio::time::timeout(std::time::Duration::from_secs(2),p.write(request.clone())).await.unwrap(),Err(RecordError::Busy)));
        std::fs::remove_file(root.join(".test-cache-merge-pause")).unwrap();
        tokio::time::timeout(std::time::Duration::from_secs(20),async {
            while p.inner.lock().await.maintenance_scheduled {tokio::time::sleep(std::time::Duration::from_millis(5)).await;}
        }).await.unwrap();
        assert!(p.inner.lock().await.maintenance_requested.is_none());
        let receipt=p.write(request.clone()).await.unwrap();assert_eq!(receipt.seq,1153);
        // This newly rotated spare tail may schedule a second owned merge.
        super::super::tests::wait_maintenance_idle(&p).await;
        (p,request,receipt)
        }).await;
        // The scheduling flag may clear before a worker releases its final
        // owner. Immediate reopen requires the actual close boundary.
        lifecycle.stop();
        tokio::time::timeout(std::time::Duration::from_secs(20),lifecycle.drained()).await.unwrap();
        p.finish_service_shutdown().await.unwrap();
        drop(p);let p=RecordPartition::open(&root,settings.max_journal_bytes).await.unwrap();
        assert_eq!(p.write(request).await.unwrap(),receipt);assert!(p.get("new").await.unwrap().is_some());
        drop(p);std::fs::remove_dir_all(root).unwrap();
    }

    #[test]
    fn receipt_gc_preserves_history_and_retry_window_and_persists_rollback_floor() {
        let settings=super::super::tests::config();
        let mut state=State::default();
        for (nonce,epoch) in [("expired",100),("retained-history",100),("recent",101)] {
            let mut request=super::super::tests::write(nonce,nonce,"alpha",ExpectedVersion::Absent);
            request.operation_id.epoch=epoch;
            let mutation::PreparedWrite::Append {applied,..}=mutation::prepare_at(
                &state,&settings,checkpoint_codec::length(&settings,&state).unwrap(),request,epoch,epoch).unwrap()
                else {panic!("new operation")};
            apply(&mut state,&applied).unwrap();
        }
        state.history.floor=1;
        let before=state.operations.bytes();
        collect_operations(&mut state,102).unwrap();
        assert_eq!(state.operations.len(),2);
        assert!(state.operations.bytes()<before);
        assert_eq!(state.operations[0].request.operation_id.nonce,"retained-history");
        assert_eq!(state.operations[1].request.operation_id.nonce,"recent");
        assert_eq!(state.epoch_watermark,102);
        let encoded=encode_entry(&Entry::Checkpoint {config:settings.clone(),state}).unwrap();
        let Entry::Checkpoint {mut state,..}=serde_json::from_slice(&encoded).unwrap() else {panic!("checkpoint")};
        restore_operation_lookup(&mut state).unwrap();
        let mut expired=super::super::tests::write("expired","expired","alpha",ExpectedVersion::Absent);
        expired.operation_id.epoch=100;
        assert!(matches!(mutation::prepare(&state,&settings,encoded.len(),expired,100),Err(RecordError::OperationExpired)));
        let mut recent=super::super::tests::write("recent","recent","alpha",ExpectedVersion::Absent);
        recent.operation_id.epoch=101;
        assert!(matches!(mutation::prepare(&state,&settings,encoded.len(),recent,100),Ok(mutation::PreparedWrite::Replay(_))));
        assert_eq!(checkpoint_codec::length(&settings,&state).unwrap(),encoded.len());
        assert_eq!(state_proof::length(&state).unwrap(),checkpoint_codec::json_length(&state).unwrap());
        let mut invalid=state.try_clone().unwrap();
        invalid.retired_operation_prefix.as_mut().unwrap().seq=2;
        assert!(temporal::validate_state(&invalid).is_err());
        let mut invalid=state.try_clone().unwrap();
        invalid.retired_operation_prefix.as_mut().unwrap().time_ms=102;
        assert!(temporal::validate_state(&invalid).is_err());
        let mut invalid=state.try_clone().unwrap();
        invalid.operations.retain(|op|op.receipt.seq!=2);
        assert!(temporal::validate_state(&invalid).is_err());
        let mut invalid=state.try_clone().unwrap();
        invalid.operations.edit(0,0,|op|{op.observed_time_ms=99;Ok(())}).unwrap();
        assert!(temporal::validate_state(&invalid).is_err());
        let mut changed=state.try_clone().unwrap();
        changed.retired_operation_prefix.as_mut().unwrap().time_ms=101;
        assert_eq!(state_proof::length(&state).unwrap(),state_proof::length(&changed).unwrap());
        assert!(state_proof::verify(&settings,&state,&changed).is_err());
        let mut unordered=state.try_clone().unwrap();
        let mut reversed=state_values::Operations::default();
        for operation in state.operations.iter().rev(){reversed.push(operation.clone()).unwrap();}
        unordered.operations=reversed;
        assert!(temporal::validate_state(&unordered).is_err());
    }

    #[tokio::test]
    async fn receipt_gc_checkpoint_recovery_resolves_publication_failures() {
        use super::super::tests::{config,write,wait_maintenance_idle};
        for fault in [None,Some(".test-checkpoint-before-certificate"),Some(".test-checkpoint-after-certificate")] {
            let root=tempfile::tempdir().unwrap();
            let bootstrap=RecordPartition::create(&root.path().join("bootstrap"),config()).await.unwrap();
            let (settings,mut state)={let inner=bootstrap.inner.lock().await;(inner.config.clone(),inner.state.try_clone().unwrap())};
            drop(bootstrap);
            let epoch=current_epoch();
            let now=SystemTime::now().duration_since(UNIX_EPOCH).unwrap().as_millis() as u64;
            let mut old=write("old","old","alpha",ExpectedVersion::Absent);old.operation_id.epoch=epoch-2;
            let recent=write("recent","recent","alpha",ExpectedVersion::Absent);
            let mut receipt=None;
            for (request,at) in [(old.clone(),now-8*86_400_000),(recent.clone(),now)] {
                let mutation::PreparedWrite::Append {applied,..}=mutation::prepare_at(&state,&settings,
                    checkpoint_codec::length(&settings,&state).unwrap(),request.clone(),request.operation_id.epoch,at).unwrap()
                    else {panic!("new operation")};
                receipt=Some(applied.receipt.clone());apply(&mut state,&applied).unwrap();
            }
            state.history.floor=1;
            let path=root.path().join("partition");
            let bytes=encode_entry(&Entry::Checkpoint {config:settings.clone(),state}).unwrap();
            drop(PartitionJournal::create(&path,settings.max_journal_bytes,&bytes).unwrap());
            let p=RecordPartition::open(&path,settings.max_journal_bytes).await.unwrap();
            std::fs::write(path.join(".test-indexer-pause"),b"pause").unwrap();
            if let Some(fault)=fault {std::fs::write(path.join(fault),b"fault").unwrap();}
            assert!(matches!(p.write(write("next","next","beta",ExpectedVersion::Absent)).await,Err(RecordError::Busy)));
            tokio::time::timeout(std::time::Duration::from_secs(5),async {
                while !path.join(".test-indexer-started").exists(){tokio::task::yield_now().await;}
            }).await.unwrap();
            assert_eq!(p.inner.lock().await.state.operations.len(),2,"capture must not trim live authority");
            assert_eq!(p.write(recent.clone()).await.unwrap(),receipt.clone().unwrap());
            std::fs::remove_file(path.join(".test-indexer-pause")).unwrap();
            wait_maintenance_idle(&p).await;
            if let Some(fault)=fault {std::fs::remove_file(path.join(fault)).unwrap();}
            drop(p);
            let p=RecordPartition::open(&path,settings.max_journal_bytes).await.unwrap();
            assert_eq!(p.inner.lock().await.state.operations.len(),if fault==Some(".test-checkpoint-before-certificate"){2}else{1});
            assert!(matches!(p.write(old).await,Err(RecordError::OperationExpired)));
            assert_eq!(p.write(recent).await.unwrap(),receipt.unwrap());
            assert!(p.get("old").await.unwrap().is_some(),"receipt GC never removes authoritative bodies");
        }
    }

    #[tokio::test]
    async fn receipt_gc_remote_checkpoint_cold_recovery_preserves_time_prefix() {
        use super::super::tests::{config,write,wait_maintenance_idle};
        use crate::storage::{s3_compatible::S3CompatibleStore,sqlite_authority::SqliteAuthority};
        let temporary=tempfile::tempdir().unwrap();
        let database=temporary.path().join("authority.sqlite");
        let settings=config();
        let objects=Arc::new(object_store::memory::InMemory::new());
        let p=RecordPartition::create(&temporary.path().join("records"),settings.clone()).await.unwrap();
        let store=S3CompatibleStore::from_store(objects.clone(),1024*1024);
        let mut authority=SqliteAuthority::open(&database,std::time::Duration::from_secs(1)).unwrap();
        authority.create_partition("source",1).unwrap();
        let bootstrap={let inner=p.inner.lock().await;encode_entry(&Entry::Checkpoint {config:inner.config.clone(),state:inner.state.try_clone().unwrap()}).unwrap()};
        store.publish_bootstrap(&mut authority,"source",1,&bootstrap,unix_time_ms_i64()).await.unwrap();
        p.inner.lock().await.remote=Some(RemotePersistence {store,authority:Mutex::new(authority),partition_id:"source".into(),owner_epoch:1,
            max_tail_blocks:128,max_tail_bytes:1024*1024,max_object_bytes:1024*1024,_owner:None});
        let epoch=current_epoch();
        let now=SystemTime::now().duration_since(UNIX_EPOCH).unwrap().as_millis() as u64;
        let mut old=write("old","old","alpha",ExpectedVersion::Absent);old.operation_id.epoch=epoch-2;
        let recent=write("recent","recent","alpha",ExpectedVersion::Absent);
        let mut receipt=None;
        // Construct previously durable decisions with their original trusted
        // clocks. Recovery must accept these even though admission has expired.
        for (request,at) in [(old.clone(),now-8*86_400_000),(recent.clone(),now)] {
            let mut inner=p.inner.lock().await;
            let mutation::PreparedWrite::Append {applied,bytes,..}=mutation::prepare_at(&inner.state,&inner.config,
                inner.snapshot_bytes,request.clone(),request.operation_id.epoch,at).unwrap() else {panic!("new operation")};
            receipt=Some(applied.receipt.clone());
            inner.remote.as_mut().unwrap().commit_entry(applied.receipt.seq,
                format!("{}:{}",request.operation_id.epoch,request.operation_id.nonce),&bytes).await.unwrap();
            inner.append_operation(&bytes,applied.receipt.seq).await.unwrap();
            inner.replay_context().replay(Entry::Applied(applied)).await.unwrap();
            history::validate_state(&inner.state).unwrap();
        }
        p.maintenance_tick().await;
        wait_maintenance_idle(&p).await;
        assert_eq!(p.inner.lock().await.state.operations.len(),1);
        drop(p);
        let remote=RemotePersistence {store:S3CompatibleStore::from_store(objects,1024*1024),
            authority:Mutex::new(SqliteAuthority::open(&database,std::time::Duration::from_secs(1)).unwrap()),
            partition_id:"source".into(),owner_epoch:1,max_tail_blocks:128,max_tail_bytes:1024*1024,max_object_bytes:1024*1024,_owner:None};
        let recovered=RecordPartition::open_s3_with_remote(&temporary.path().join("empty-cache"),settings.max_journal_bytes,remote).await.unwrap();
        {let inner=recovered.inner.lock().await;assert_eq!(inner.state.operations.len(),1);assert_eq!(inner.state.retired_operation_prefix.as_ref().unwrap().seq,1);}
        assert!(matches!(recovered.write(old).await,Err(RecordError::OperationExpired)));
        assert_eq!(recovered.write(recent).await.unwrap(),receipt.unwrap());
        assert_eq!(recovered.search("alpha".into(),None,SearchMode::Lexical,vec![],10).await.unwrap().count_total,2);
    }
}

use super::*;
/// Captured committed frames own independent raw-buffer admission. The source
/// journal is never read by the background worker through a second cursor.
pub(super) struct SourceProof {
    anchor:Option<anchor::Reference>,
    local_unarchived:bool,
    pending:Vec<segment::Package>,
    frames:Vec<Vec<u8>>,
    _memory:crate::storage::build_budget::MemoryLease,
}
pub(super) struct SourceCapture {
    cut:crate::storage::partition::CommittedCut,
    proof:SourceProof,
}
impl SourceCapture {
    pub(super) fn capture(inner:&Inner)->Result<Self,RecordError> {
        let cut=inner.journal.capture_cut().map_err(storage)?;
        let memory=crate::storage::build_budget::reserve_memory((inner.index.pending_seals.len() as u64)
            .checked_mul((2*std::mem::size_of::<segment::Package>()) as u64).ok_or_else(||storage("source package inventory overflow"))?).map_err(memory_error)?;
        Ok(Self{cut,proof:SourceProof{anchor:inner.anchor.clone(),local_unarchived:inner.remote.is_none() && inner.archive.is_none(),
            pending:inner.index.pending_seals.clone(),frames:Vec::new(),_memory:memory}})
    }
    pub(super) async fn collect(mut self,owner:&Arc<Mutex<Inner>>,id:u128,deadline:std::time::Instant)->Result<SourceProof,RecordError> {
        let _memory=crate::storage::build_budget::reserve_memory(crate::storage::journal::READ_CHUNK as u64).map_err(memory_error)?;
        let mut buffer=vec![0;crate::storage::journal::READ_CHUNK];
        let mut scan=self.cut.scan();let mut offset=0;let mut published=false;
        #[cfg(test)]
        let root=owner.lock().await.journal.root().to_path_buf();
        while offset<self.cut.end() {
            if std::time::Instant::now()>=deadline {return Err(RecordError::Busy);}
            let length=(self.cut.end()-offset).min(buffer.len() as u64) as usize;
            {
                let mut inner=owner.lock().await;
                let _phase=Phase::new("source_chunk_read_locked",inner.state.seq);
                if !inner.healthy {return Err(RecordError::RecoveryRequired);}
                if inner.background.as_ref().is_none_or(|tail|tail.id!=id || tail.overflowed) {return Err(RecordError::Busy);}
                if let Err(error)=inner.journal.read_cut_chunk(&self.cut,offset,&mut buffer[..length]) {
                    // read_cut_chunk restores the append cursor before returning
                    // the read error. A typed I/O admission refusal is retryable;
                    // restoration errors deliberately lose that Busy identity.
                    if error.get_ref().is_some_and(|cause|cause.is::<crate::resources::Busy>()) {
                        return Err(RecordError::Busy);
                    }
                    inner.healthy=false;
                    inner.output.write().map_err(|_|RecordError::RecoveryRequired)?.fenced=true;
                    log::warn!("captured source read failed: {error}");
                    return Err(RecordError::RecoveryRequired);
                }
            }
            scan.push(&buffer[..length],|ordinal,bytes| {
                if crate::storage::partition::CommittedCut::is_publication(ordinal,bytes)? {published=true;return Ok(());}
                let charge=bytes.len().checked_add(2*std::mem::size_of::<Vec<u8>>()).ok_or_else(||std::io::Error::other("source frame inventory overflow"))?;
                self.proof._memory.grow(charge as u64)?;
                self.proof.frames.push(bytes.to_vec());Ok(())
            }).map_err(|error|if error.kind()==std::io::ErrorKind::InvalidData {RecordError::RecoveryRequired}else{memory_error(error)})?;
            offset+=length as u64;
            #[cfg(test)]
            if offset==length as u64 && root.join(".test-source-chunk-pause").exists() {
                std::fs::write(root.join(".test-source-chunk-started"),b"first source chunk parsed outside lock").map_err(storage)?;
                while root.join(".test-source-chunk-pause").exists() && std::time::Instant::now()<deadline {
                    tokio::time::sleep(std::time::Duration::from_millis(5)).await;
                }
            }
            tokio::task::yield_now().await;
        }
        scan.finish().map_err(|_|RecordError::RecoveryRequired)?;
        if !published {return Err(RecordError::RecoveryRequired);}
        Ok(self.proof)
    }
}
impl SourceProof {
    pub(super) fn anchor(&self)->Option<&anchor::Reference> {self.anchor.as_ref()}
    pub(super) fn frames(&self)->&[Vec<u8>] {&self.frames}
    pub(super) fn capture(inner:&mut Inner)->Result<Self,RecordError> {
        let _phase=Phase::new("source_frames_capture_locked",inner.state.seq);
        let mut memory=crate::storage::build_budget::reserve_memory(0).map_err(memory_error)?;
        let mut frames=Vec::new();
        inner.journal.visit_committed(|bytes|{
            let charge=bytes.len().checked_add(2*std::mem::size_of::<Vec<u8>>()).ok_or_else(||std::io::Error::other("source frame inventory overflow"))?;
            memory.grow(charge as u64)?;
            frames.push(bytes.to_vec());Ok(())
        }).map_err(memory_error)?;
        memory.grow((inner.index.pending_seals.len() as u64).checked_mul((2*std::mem::size_of::<segment::Package>()) as u64).ok_or_else(||storage("source package inventory overflow"))?).map_err(memory_error)?;
        Ok(Self{anchor:inner.anchor.clone(),local_unarchived:inner.remote.is_none() && inner.archive.is_none(),
            pending:inner.index.pending_seals.clone(),frames,_memory:memory})
    }
    pub(super) async fn verify_remote(&self,remote:&remote_checkpoint::RemoteBuild,root:&Path,config:&RecordConfig)->Result<(),RecordError> {
        remote.verify_source(root,self.anchor.as_ref(),&self.frames,config.max_journal_bytes).await
    }
    pub(super) fn verify(&self,root:&Path,config:&RecordConfig,expected:&State)->Result<(),RecordError> {
        #[cfg(test)]
        if root.join(".test-source-proof-refuse").exists() {
            let ordinal=std::fs::read_to_string(root.join(".test-source-proof-refuse")).map_err(storage)?.parse::<usize>().map_err(storage)?;
            let (result,hit)=crate::storage::build_budget::refuse_shared_at_for_test(ordinal,||self.verify_inner(root,config,expected));
            if hit {std::fs::write(root.join(".test-source-proof-refused"),b"typed refusal").map_err(storage)?;}
            return result;
        }
        self.verify_inner(root,config,expected)
    }
    fn verify_inner(&self,root:&Path,config:&RecordConfig,expected:&State)->Result<(),RecordError> {
        let _phase=Phase::new("background_source_proof",expected.seq);
        if let Some(anchor)=&self.anchor {return anchor.verify_captured_suffix(root,config,expected,&self.frames,&self.pending);}
        let mut replayed=None;
        let mut share_creates=false;
        for frame in &self.frames {
            let _decode=crate::storage::build_budget::reserve_memory((frame.len() as u64).checked_mul(32).ok_or_else(||storage("source proof decode overflow"))?).map_err(memory_error)?;
            if replayed.is_none() {
                let (source,mut state)=proof_decode::bootstrap(frame)?;
                if checkpoint_codec::json_digest(&source)?!=checkpoint_codec::json_digest(config)?{return Err(storage("captured bootstrap configuration mismatch"));}
                state.admit_bytes(checkpoint_codec::json_length(&state)?)?;
                restore_operation_lookup(&mut state)?;
                state.admit_bytes(checkpoint_codec::json_length(&state)?)?;
                share_creates=self.local_unarchived && state.seq==0 && state.records.len()==0
                    && state.operations.is_empty() && state.groups.is_none()
                    && expected.groups.is_none() && expected.expirations.is_empty()
                    && expected.records.live_ttl_count()==0
                    && expected.records.len()==expected.operations.len()
                    && usize::try_from(expected.seq).ok()==Some(expected.records.len());
                replayed=Some(state);continue;
            }
            let entry=proof_decode::mutation(frame)?;
            let state=replayed.as_mut().unwrap();
            let state_bytes = state.admit_replay_frame(checkpoint_codec::json_length(&entry)?)?;
            match entry {
                Entry::Applied(op) if share_creates && op.receipt.version==1
                    && op.request.document.is_some() && op.request.vector_patch.is_none()
                    && op.request.temporal.as_ref().is_none_or(|t| t.expire_at_ms.is_none()) => {
                    apply_proven_create(state, expected, &op)?;
                }
                Entry::Applied(op)=>apply(state,&op)?,
                Entry::GroupApplied(d)=>group_plan::apply(state,d,state_bytes)?,
                Entry::GroupWithdrawal(d)=>group_plan::apply_withdrawal(state,d,state_bytes)?,
                Entry::Expired(event)=>temporal::apply(state,&event)?,
                Entry::HistoryTrim(event)=>history::apply_trim(state,&config.history,&event)?,
                _=>return Err(storage("unexpected captured source authority")),
            }
        }
        state_proof::verify(config,expected,&replayed.ok_or_else(||storage("empty captured source journal"))?)
    }
}
pub(super) fn apply_proven_create(state: &mut State, expected: &State, op: &Applied) -> Result<(), RecordError> {
    let mut prepared = state_memory::Prepared::new(state, op)?;
    // Replay and compare each value exactly before borrowing the immutable
    // owner. The expected State is not a substitute for the WAL proof.
    if prepared.previous.is_none() {
        if let Some(value) = expected.records.load(&op.receipt.record_id)?
            && value.same_value(&prepared.record)? { prepared.record = value; }
        if let Some(&position) = expected.operation_lookup.get(&op.request.operation_id) {
            let value = expected.operations.load(position)?;
            if value.same_value(&prepared.operation)? { prepared.operation = value; }
        }
    }
    apply_prepared(state, op, Some(prepared))
}
impl Inner {
    pub(super) fn request_checkpoint(&mut self,cause:&'static str)->RecordError {
        if self.maintenance_requested == Some(cache_merge::EARLY_CAUSE) {
            self.maintenance_requested = None;
        }
        self.maintenance_requested.get_or_insert(cause);
        log::info!("record_maintenance event=backpressure cause={} seq={}",cause,self.state.seq);
        RecordError::Busy
    }
}
pub(super) const STATE_RESIDENCY_CAUSE: &str = "state_residency";

impl RecordPartition {
    /// A bounded service sweep may ask for expiry/history reclamation. Busy
    /// partitions are skipped; logical TTL exclusion does not depend on this.
    pub async fn maintenance_tick(&self) {
        let Ok(mut inner)=self.inner.try_lock() else {return;};
        if !inner.healthy {return;}
        let Ok(evaluation)=inner.observe_time() else {return;};
        if inner.state.records.may_have_due_ttl(evaluation)
            || history::committed_floor(&inner.state,evaluation,inner.config.history.retention_ms).is_some() {
            inner.maintenance_requested.get_or_insert("time_reclamation");
        }
        if inner.maintenance_requested.is_none_or(|cause| cause == cache_merge::EARLY_CAUSE)
            && inner.supports_queryable_tail() && index_manifest::pure_creates(&inner.state) {
            // Retained canonical copies remain live until a recovery checkpoint
            // seals their payloads. Leave room for proving and loading the next
            // State while keeping the existing process and HTTP ceilings.
            let rooted = inner.anchor.as_ref().map_or(Ok(0), anchor::Reference::rooted_value_bytes);
            if let (Ok(whole), Ok(rooted), Ok((shared_used, shared_limit))) = (
                inner.state.value_bytes(), rooted, crate::storage::build_budget::shared_memory_usage(),
            ) {
                let recent = (whole.saturating_sub(rooted) as u64).saturating_mul(32);
                if recent >= shared_limit / 3 {
                    log::info!("record_maintenance cause={STATE_RESIDENCY_CAUSE} seq={} recent_value_charge={recent} shared_used={shared_used} shared_limit={shared_limit}", inner.state.seq);
                    inner.maintenance_requested = Some(STATE_RESIDENCY_CAUSE);
                }
            }
        }
        self.schedule_maintenance(&mut inner);
    }
    pub(super) async fn kick_maintenance(&self) {
        let mut inner=self.inner.lock().await;
        self.schedule_maintenance(&mut inner);
    }
    pub(super) fn schedule_maintenance(&self,inner:&mut Inner) {
        crate::resources::lifecycle::automatic(|| self.schedule_maintenance_admitted(inner));
    }
    fn schedule_maintenance_admitted(&self,inner:&mut Inner) {
        if inner.healthy {
            self.schedule_index_manifest(inner);
        }
        if !inner.healthy || inner.maintenance_requested.is_none()
            || inner.background.is_some() || inner.index_manifest_active
            || inner.maintenance_scheduled || inner.maintenance_pending {return;}
        inner.maintenance_scheduled=true;
        #[cfg(test)]
        {
            tests::trace_timings();
            log::info!("record_maintenance event=scheduled seq={} cause={:?}",inner.state.seq,inner.maintenance_requested);
        }
        let job=if matches!(inner.maintenance_requested, Some(cache_merge::CAUSE | cache_merge::EARLY_CAUSE)) {
            self.start_cache_merge_job(std::time::Duration::from_secs(300))
        } else {self.start_index_job(std::time::Duration::from_secs(300),true)};
        match job {
            Ok(job)=>{
                log::info!("record_maintenance event=worker_started seq={}",inner.state.seq);
                drop(job);
            },
            Err(RecordError::Busy)=>{
                inner.maintenance_pending=self.defer_maintenance();
                inner.maintenance_scheduled=inner.maintenance_pending;
            }
            Err(error)=>{inner.maintenance_scheduled=false;log::warn!("record_maintenance event=admission_failed error={error}");}
        }
    }
}

/// A same-sequence transition is proved against the authenticated source cut,
/// then installed with the new certificate, never applied to live State early.
pub(super) struct Intent {
    trim:Option<history::Trim>,
    operations:Option<OperationGc>,
}
impl Intent {
    pub(super) fn capture(inner:&Inner,automatic:bool)->Result<Self,RecordError> {
        Ok(Self{
            trim:if automatic {inner.maintenance_trim.clone()}else{None},
            operations:if automatic {Some(OperationGc::capture(&inner.state,current_epoch(),
                inner.maintenance_trim.as_ref().map_or(inner.state.history.floor,|trim|trim.floor))?)}else{None}})
    }
    pub(super) fn apply(&self,state:&mut State,config:&RecordConfig)->Result<(),RecordError> {
        if let Some(trim)=&self.trim {history::apply_trim(state,&config.history,trim)?;}
        if let Some(operations)=&self.operations {operations.apply(state)?;}
        Ok(())
    }
    pub(super) fn archive_gc_epoch(&self) -> Result<Option<u64>, RecordError> {
        if self.trim.is_some() {
            return Err(storage("remote checkpoint trim cannot enter a local archive"));
        }
        Ok(self.operations.as_ref().filter(|gc| gc.prefix.is_some()).map(|gc| gc.epoch))
    }
    #[cfg(feature="fault-injection")]
    pub(super) fn trims_history(&self)->bool {self.trim.is_some()}
}

fn expired_operation(op:&Applied,history_floor:u64,epoch:u64)->bool {
    // Retain receipt history until its authenticated GC boundary advances.
    op.receipt.seq<=history_floor
        && op.request.operation_id.epoch.saturating_add(1)<epoch
}
pub(super) fn has_expired_operations(state: &State, epoch: u64) -> bool {
    let epoch=epoch.max(state.epoch_watermark);
    let floor = state.history.floor;
    state.operation_epochs.has_expired(floor, epoch)
        || state.groups.as_ref().is_some_and(|groups| groups.has_expired_receipts(floor, epoch))
}
struct OperationGc {
    epoch:u64,
    selected:std::collections::BTreeSet<u64>,
    prefix:Option<temporal::RetiredPrefix>,
    _memory:crate::storage::build_budget::MemoryLease,
}
impl OperationGc {
    fn capture(state:&State,epoch:u64,floor:u64)->Result<Self,RecordError> {
        let epoch=epoch.max(state.epoch_watermark);
        let memory=crate::storage::build_budget::reserve_memory((state.operations.len().saturating_add(state.groups.as_ref().map_or(0,|g|g.receipts.len())) as u64)
            .checked_mul(512).ok_or_else(||storage("receipt GC inventory overflow"))?).map_err(storage)?;
        let selected:std::collections::BTreeSet<_>=state.operations.iter()
            .filter(|op|expired_operation(op,floor,epoch))
            .map(|op|op.receipt.seq)
            .chain(state.groups.iter().flat_map(|g|g.receipts.iter()).filter(|r|r.receipt.seq<=floor&&r.operation_id.epoch.saturating_add(1)<epoch).map(|r|r.receipt.seq)).collect();
        let prefix=state.operations.iter().filter(|op|selected.contains(&op.receipt.seq)).map(|op|(op.receipt.seq,op.observed_time_ms))
            .chain(state.groups.iter().flat_map(|g|g.receipts.iter()).filter(|r|selected.contains(&r.receipt.seq)).map(|r|(r.receipt.seq,r.observed_time_ms)))
            .max_by_key(|(seq,_)|*seq).map(|(seq,time_ms)|temporal::RetiredPrefix {seq,time_ms});
        Ok(Self{epoch,selected,prefix,_memory:memory})
    }
    fn apply(&self,state:&mut State)->Result<(),RecordError> {
    let Some(prefix)=&self.prefix else {return Ok(());};
    // SourceProof validated the full source cut before this transition. Retain
    // its compressed committed-time boundary inside the authenticated image.
    temporal::validate_state(state)?;
    if state.retired_operation_prefix.as_ref().is_none_or(|old|old.seq<prefix.seq) {
        state.retired_operation_prefix=Some(prefix.clone());
    }
    state.operations.retain(|op|!self.selected.contains(&op.receipt.seq));
    if let Some(groups)=state.groups.as_mut(){groups.receipts.retain(|r|!self.selected.contains(&r.receipt.seq));}
    // The fixed floor travels in the selected checkpoint. Recovery never uses
    // its own wall clock; rollback cannot admit a forgotten operation again.
    state.epoch_watermark=state.epoch_watermark.max(self.epoch);
    restore_operation_lookup(state)
    }
}
pub(super) fn collect_operations(state:&mut State,epoch:u64)->Result<(),RecordError> {
    OperationGc::capture(state,epoch,state.history.floor)?.apply(state)
}

#[cfg(test)]
#[path = "maintenance_gc_tests.rs"]
mod gc_tests;

#[path = "maintenance_pending.rs"]
mod pending;

pub(super) fn worker_outcome(result:&Result<u64,RecordError>)->&'static str {
    match result {
        Ok(_)=>"installed",Err(RecordError::Busy)=>"execution_busy",
        Err(RecordError::RecoveryRequired)=>"recovery_required",
        Err(RecordError::DurablePending(_))=>"durable_pending",
        Err(RecordError::OutcomeUnknown(_))=>"outcome_unknown",Err(_)=>"failed",
    }
}
pub(super) fn log_worker_result(result:&Result<u64,RecordError>,seq:u64) {
    let outcome=worker_outcome(result);
    if result.is_ok() {log::info!("record_maintenance event=worker_finished outcome={outcome} seq={seq}");}
    else if let Err(error)=result {log::warn!("record_maintenance event=worker_finished outcome={outcome} seq={seq} error={error} action=inspect_then_retry_checkpoint");}
}
