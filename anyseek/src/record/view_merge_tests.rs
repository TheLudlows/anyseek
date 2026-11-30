use super::*;
use crate::record::tests::{config, write};

async fn freeze(p: &RecordPartition) {
    let mut inner = p.inner.lock().await;
    let root = inner.journal.root().to_owned();
    let target = root.join(format!("cache-{:032x}", rand::random::<u128>()));
    let (tail, _) = build_at(&root, &target, &inner.config, &State::default()).await.unwrap();
    let Inner { index, ordinals, locations, state, .. } = &mut *inner;
    index.seal_cache_into_successor(tail, ordinals, locations,
        RotationBudget { max_segments: 16, max_address_slots: 100_000 }, state.seq).await.unwrap();
}
async fn prepare(p: &RecordPartition) -> (MergeSources, VectorIndexArc) {
    let (sources, state, settings, root) = {
        let inner = p.inner.lock().await;
        (inner.index.capture_merge(16384).await.unwrap().unwrap(), inner.state.try_clone().unwrap(),
            inner.config.clone(), inner.journal.root().to_owned())
    };
    let snapshot = cache_merge::Snapshot::capture(&state, &settings, &sources).unwrap();
    let candidate = cache_merge::build_candidate(&root, &settings, &snapshot).await.unwrap();
    (sources, candidate)
}
async fn install(p: &RecordPartition, sources: &MergeSources, candidate: VectorIndexArc) {
    let mut inner = p.inner.lock().await;
    assert!(inner.install_cache_merge(sources, candidate, 100_000).await.unwrap());
}
async fn entered(root: &Path, gate: &str) {
    tokio::time::timeout(std::time::Duration::from_secs(10), async {
        while !root.join(format!("{gate}-entered")).exists() {
            tokio::time::sleep(std::time::Duration::from_millis(5)).await;
        }
    }).await.unwrap();
}
async fn seeded(root: &Path) -> RecordPartition {
    let p = RecordPartition::create(root, config()).await.unwrap();
    for id in ["a", "b"] { p.write(write(id, id, "alpha", ExpectedVersion::Absent)).await.unwrap(); }
    freeze(&p).await;
    for id in ["c", "d"] { p.write(write(id, id, "alpha", ExpectedVersion::Absent)).await.unwrap(); }
    freeze(&p).await;
    p
}
async fn update_delete(p: &RecordPartition) {
    p.write(write("update-a", "a", "beta", ExpectedVersion::Match(1))).await.unwrap();
    let mut delete = write("delete-b", "b", "", ExpectedVersion::Match(1));
    delete.document = None;
    p.write(delete).await.unwrap();
}

#[tokio::test]
async fn merge_install_discards_concurrent_updates_and_deletes() {
    let temporary = tempfile::tempdir().unwrap();
    let p = seeded(&temporary.path().join("records")).await;
    let (sources, candidate) = prepare(&p).await;
    update_delete(&p).await;
    let seq = p.inner.lock().await.state.seq;
    install(&p, &sources, candidate).await;
    assert_eq!(p.inner.lock().await.state.seq, seq, "cache merge is not a Record commit");
    assert_eq!(p.inner.lock().await.index.component_count().await, 2);
    let found = p.search("alpha".into(), None, SearchMode::Lexical, vec![], 10).await.unwrap();
    assert_eq!(found.hits.iter().map(|hit| hit.record.record_id.as_str()).collect::<BTreeSet<_>>(), BTreeSet::from(["c", "d"]));
    assert_eq!(p.search("beta".into(), None, SearchMode::Lexical, vec![], 10).await.unwrap().hits.len(), 1);
}

#[tokio::test]
async fn readback_statistics_follow_the_selected_view_after_same_sequence_merge() {
    for fixed in [false, true] {
        assert_readback_statistics_after_merge(fixed).await;
    }
}

async fn assert_readback_statistics_after_merge(fixed: bool) {
    let temporary = tempfile::tempdir().unwrap();
    let root = temporary.path().join("records");
    let p = seeded(&root).await;
    update_delete(&p).await;
    if !fixed {
        let mut expiring = write("expiry", "extra", "unrelated", ExpectedVersion::Absent);
        let now = p.inner.lock().await.observe_time().unwrap();
        expiring.temporal = Some(TemporalMetadata {
            expire_at_ms: Some(now + 60_000),
            ..Default::default()
        });
        p.write(expiring).await.unwrap();
    }
    let (sources, candidate) = prepare(&p).await;
    let before = p.statistics().await.unwrap();
    let gate = ".test-blocking-readback-pause";
    std::fs::write(root.join(gate), b"pause").unwrap();
    let owner = p.clone();
    let query = tokio::spawn(async move {
        owner.search("alpha".into(), None, SearchMode::Lexical, vec![], 10).await
    });
    entered(&root, gate).await;
    install(&p, &sources, candidate).await;
    let after = p.statistics().await.unwrap();
    assert_eq!(before.visible_seq, after.visible_seq);
    assert!(after.physical_versions < before.physical_versions);
    std::fs::remove_file(root.join(gate)).unwrap();
    let result = query.await.unwrap().unwrap();
    assert_eq!(result.visible_seq, after.visible_seq);
    let selected = if fixed { before } else { after };
    assert_eq!(result.statistics.physical_versions, selected.physical_versions);
    assert_eq!(result.hits.iter().map(|h| h.record.record_id.as_str()).collect::<BTreeSet<_>>(),
               BTreeSet::from(["c", "d"]));
}

#[tokio::test]
async fn old_reader_retirement_survives_merge_rotation_and_second_merge() {
    for (gate, result_type) in [
        (".test-query-scoring-pause", ResultType::Topk),
        (".test-lexical-capture-pause", ResultType::TopkCount),
        (".test-lexical-capture-pause", ResultType::Count),
        (".test-query-candidates-pause", ResultType::Topk),
    ] {
        let temporary = tempfile::tempdir().unwrap();
        let root = temporary.path().join("records");
        let p = seeded(&root).await;
        std::fs::write(root.join(gate), b"pause").unwrap();
        let held = { let p = p.clone(); let result_type = result_type.clone(); tokio::spawn(async move {
            p.query(RecordQuery {
                temporal: None, text: "alpha".into(), vector: None, mode: SearchMode::Lexical,
                query_type: QueryType::Union, offset: 0, length: 10, result_type,
                fields: vec![], filters: vec![], sort: vec![],
            }).await
        }) };
        entered(&root, gate).await;
        // The capture gate is inside runtime_query, after component guards
        // end and before native statistics/scoring. Mutation must finish while
        // that query remains paused; the outer gates alone cannot prove this.
        let mutation = tokio::time::timeout(std::time::Duration::from_secs(10), async {
            let (sources, candidate) = prepare(&p).await;
            install(&p, &sources, candidate).await;
            // A new rotation and another merge must keep the exact same
            // liveness tokens, including for the captured native Searcher.
            p.write(write("e", "e", "alpha", ExpectedVersion::Absent)).await.unwrap();
            freeze(&p).await;
            let (next, candidate) = prepare(&p).await;
            install(&p, &next, candidate).await;
            update_delete(&p).await;
        }).await;
        std::fs::remove_file(root.join(gate)).unwrap();
        let found = held.await.unwrap();
        mutation.expect("captured lexical scoring must release component guards");
        let found = found.unwrap();
        let expected = BTreeSet::from(["a", "b", "c", "d"]);
        assert_eq!(found.visible_seq, 4);
        if result_type == ResultType::Count { assert!(found.hits.is_empty()); }
        else { assert_eq!(found.hits.iter().map(|hit| hit.record.record_id.as_str()).collect::<BTreeSet<_>>(), expected); }
        assert_eq!(found.count_total, 4);
        let fresh = p.search("alpha".into(), None, SearchMode::Lexical, vec![], 10).await.unwrap();
        assert_eq!(fresh.hits.iter().map(|h| h.record.record_id.as_str()).collect::<BTreeSet<_>>(),
                   BTreeSet::from(["c", "d", "e"]));
    }
}

#[tokio::test]
async fn merge_keeps_unconsumed_tail_addresses_and_live_tokens() {
    let temporary = tempfile::tempdir().unwrap();
    let root = temporary.path().join("records");
    let p = seeded(&root).await;

    let (sources, candidate) = prepare(&p).await;
    std::fs::write(root.join(".test-vector-consumer-pause"), b"pause").unwrap();
    p.commit_writes(vec![write("queued", "queued", "alpha", ExpectedVersion::Absent)]).await.unwrap();
    {
        let inner = p.inner.lock().await;
        let components = inner.index.components().await;
        assert_eq!(components[0].read().await.indexed_doc_count, 0);
        assert!(inner.locations.contains_key("queued"));
    }
    install(&p, &sources, candidate).await;
    std::fs::remove_file(root.join(".test-vector-consumer-pause")).unwrap();
    p.inner.lock().await.index.drain_indexes().await.unwrap();
    let found = p.search("".into(), Some(Embedding::F32(vec![1.0, 0.0])), SearchMode::Vector {
        similarity_threshold: None, ann_mode: crate::vector_similarity::AnnMode::All,
    }, vec![], 10).await.unwrap();
    assert_eq!(found.hits.len(), 5);
    assert!(found.hits.iter().any(|hit| hit.record.record_id == "queued"));
    assert_eq!(p.search("alpha".into(), None, SearchMode::Lexical, vec![], 10).await.unwrap().hits.len(), 5);
}



#[tokio::test]
async fn merge_rejection_keeps_addresses_and_reader_pins_protect_retired_files() {
    let temporary = tempfile::tempdir().unwrap();
    let root = temporary.path().join("records");
    let p = seeded(&root).await;
    let held = p.inner.lock().await.index.capture_query(10).await.unwrap();
    let (sources, candidate) = prepare(&p).await;
    let paths = sources.segments.iter().map(|segment| segment.lexical.package_path().to_owned()).collect::<Vec<_>>();
    {
        let mut inner = p.inner.lock().await;
        let old_ordinals = inner.ordinals.clone();
        let old_locations = inner.locations.clone();
        let Inner { index, ordinals, locations, .. } = &mut *inner;
        assert!(index.install_merge(&sources, candidate.clone(), ordinals, locations, 1).await.is_err());
        assert_eq!(*ordinals, old_ordinals);
        assert_eq!(*locations, old_locations);
        assert_eq!(index.component_count().await, 3);
    }
    install(&p, &sources, candidate).await;
    drop(sources);
    p.inner.lock().await.reclaim_anchor_objects().await.unwrap();
    assert!(paths.iter().all(|path| path.exists()), "captured reader pins removed source caches");
    drop(held);
    p.inner.lock().await.reclaim_anchor_objects().await.unwrap();
    assert!(paths.iter().all(|path| !path.exists()), "unselected unpinned source caches were not reclaimed");
    assert_eq!(p.search("alpha".into(), None, SearchMode::Lexical, vec![], 10).await.unwrap().hits.len(), 4);
}

#[tokio::test]
async fn same_version_vector_patch_retires_premerge_reader_row() {
    let temporary = tempfile::tempdir().unwrap();
    let root = temporary.path().join("records");
    let p = RecordPartition::create(&root, config()).await.unwrap();
    let mut initial = write("a", "a", "alpha", ExpectedVersion::Absent);
    initial.document.as_mut().unwrap().shift_remove("vector");
    p.write(initial).await.unwrap(); freeze(&p).await;
    p.write(write("b", "b", "alpha", ExpectedVersion::Absent)).await.unwrap(); freeze(&p).await;
    let gate = ".test-query-scoring-pause";
    std::fs::write(root.join(gate), b"pause").unwrap();
    let held = { let p = p.clone(); tokio::spawn(async move {
        p.search("alpha".into(), None, SearchMode::Lexical, vec![], 10).await
    }) };
    entered(&root, gate).await;
    let (sources, candidate) = prepare(&p).await; install(&p, &sources, candidate).await;
    let mut patch = write("patch", "a", "", ExpectedVersion::Match(1));
    patch.document = None;
    patch.vector_patch = Some(serde_json::from_value(serde_json::json!({"vector": [1.0, 0.0]})).unwrap());
    assert_eq!(p.write(patch).await.unwrap().version, 1);
    for source in &sources.segments {
        let shard = source.vector.read().await;
        let active = shard.active.as_ref().unwrap();
        for (local, key) in active.keys.iter().enumerate().filter(|(_, key)| key.as_str() == "a") {
            assert!(!active.is_live(local), "same-version patch must retire the old reader's physical row");
            let _ = key;
        }
    }
    std::fs::remove_file(root.join(gate)).unwrap();
    let found = held.await.unwrap().unwrap();
    // The physical row has retired for new readers. The in-flight query
    // still owns the older read view and record source.
    assert_eq!(found.visible_seq, 2);
    assert_eq!(found.count_total, 2);
    assert_eq!(found.hits.len(), 2);
    assert!(!found.hits.iter().find(|hit| hit.record.record_id == "a").unwrap()
        .record.document.as_ref().unwrap().contains_key("vector"));
    let fresh = p.search("alpha".into(), None, SearchMode::Lexical, vec![], 10).await.unwrap();
    assert_eq!(fresh.count_total, 2);
    assert!(fresh.hits.iter().find(|hit| hit.record.record_id == "a").unwrap()
        .record.document.as_ref().unwrap().contains_key("vector"));
}

#[tokio::test]
async fn detached_merge_keeps_unrelated_authority_corruption_fail_closed() {
    let temporary = tempfile::tempdir().unwrap();
    let root = temporary.path().join("records");
    let settings = config();
    let p = RecordPartition::create(&root, settings.clone()).await.unwrap();
    for id in ["a", "b", "c"] { p.write(write(id, id, "alpha", ExpectedVersion::Absent)).await.unwrap(); }
    p.compact_journal().await.unwrap();
    let authority = p.inner.lock().await.anchor.clone().unwrap();
    let selected = authority.retained_packages()[0].clone();
    let selected_path = selected.path(&root).unwrap();
    p.write(write("d", "d", "alpha", ExpectedVersion::Absent)).await.unwrap(); freeze(&p).await;
    p.write(write("e", "e", "alpha", ExpectedVersion::Absent)).await.unwrap(); freeze(&p).await;
    let (sources, candidate) = prepare(&p).await;
    assert!(sources.segments.iter().all(|segment| segment.lexical.package_path() != selected_path));
    install(&p, &sources, candidate).await;
    assert!(p.inner.lock().await.index.detached_cache);
    let file = selected_path.join("schema.json");
    let original = std::fs::read(&file).unwrap();
    let mut changed = original.clone(); changed.push(b' ');
    std::fs::write(&file, changed).unwrap();
    assert!(p.compact_journal().await.is_err(), "detached view must not bypass full source authentication");
    assert_eq!(p.inner.lock().await.anchor.as_ref().unwrap().identity(), authority.identity());
    drop(sources); drop(p);
    assert!(RecordPartition::open(&root, settings.max_journal_bytes).await.is_err(), "cold recovery must authenticate non-participating selected packages");
    // Only this test's temporary fixture is restored, allowing an independent
    // positive reopen oracle instead of leaving a corruption-only assertion.
    std::fs::write(&file, original).unwrap();
    let recovered = RecordPartition::open(&root, settings.max_journal_bytes).await.unwrap();
    assert_eq!(recovered.search("alpha".into(), None, SearchMode::Lexical, vec![], 10).await.unwrap().count_total, 5);
}
