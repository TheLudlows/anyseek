use super::*;
use serde_json::json;
use std::time::Duration;

pub(super) fn request(nonce: &str, command: CatalogCommand) -> CatalogRequest {
    CatalogRequest {
        operation_id: OperationId::new(nonce.into()),
        command,
    }
}
pub(super) fn config() -> RecordConfig {
    serde_json::from_value(json!({"index":{"name":"shared","lexical_similarity":"Bm25f","tokenizer":"TantivySimpleV1","text_normalization":"None","field_length_normalization":"Shared","stop_words":"None","frequent_words":"None","ngram_indexing":0,"clustering":"None","inference":"None"},"schema":[{"field":"body","field_type":"Text","store":false,"index_lexical":true}],"embedding_space_id":null,"max_records":32,"max_record_bytes":4096,"max_operations":100,"max_journal_bytes":1048576,"max_candidates":100})).unwrap()
}
async fn setup(path: &Path) -> Catalog {
    Catalog::create(path).await.unwrap()
}
async fn create(catalog: &Catalog, tenant: &str, id: &str) -> CatalogReceipt {
    let receipt = catalog
        .execute(request(
            &format!("create-{id}"),
            CatalogCommand::PrepareCollection {
                tenant_id: tenant.into(),
                collection_id: id.into(),
                config: config(),
            },
        ))
        .await
        .unwrap();
    catalog
        .execute(request(
            &format!("activate-{id}"),
            CatalogCommand::ActivateCollection {
                tenant_id: tenant.into(),
                collection_id: id.into(),
            },
        ))
        .await
        .unwrap();
    receipt
}

#[tokio::test]
async fn cancelled_reclamation_waiter_keeps_lifecycle_guard_until_cleanup_finishes() {
    let parent = tempfile::tempdir().unwrap();
    let c = Arc::new(setup(&parent.path().join("service")).await);
    create(&c,"alpha","one").await; create(&c,"alpha","two").await; create(&c,"alpha","active").await;
    for id in ["one","two"] {
        c.execute(request(&format!("delete-{id}"),CatalogCommand::DeleteCollection {tenant_id:"alpha".into(),collection_id:id.into()})).await.unwrap();
    }
    let one = c.next_deleted_collection(0).await.unwrap().unwrap();
    let two = c.next_deleted_collection(one.generation).await.unwrap().unwrap();
    assert_ne!(one.generation,two.generation);
    assert_eq!(c.next_deleted_collection(two.generation).await.unwrap().unwrap().generation,one.generation);
    let (started,entered) = tokio::sync::oneshot::channel();
    let (resume,finish) = tokio::sync::oneshot::channel();
    let owner = c.clone(); let old = one.clone();
    let keepalive = Arc::new(()); let root_owner = Arc::downgrade(&keepalive);
    let caller = tokio::spawn(async move { owner.reclaim_deleted(old, keepalive, |_| async move {
        started.send(()).unwrap(); finish.await.unwrap(); Ok(true)
    }).await });
    tokio::time::timeout(Duration::from_secs(2),entered).await.unwrap().unwrap();
    caller.abort(); assert!(caller.await.unwrap_err().is_cancelled());
    assert!(root_owner.upgrade().is_some(), "accepted reclamation retains its root owner");
    tokio::time::timeout(Duration::from_secs(2),c.execute(request("recreate-one",CatalogCommand::PrepareCollection {
        tenant_id:"alpha".into(),collection_id:"one".into(),config:config(),
    }))).await.unwrap().unwrap();
    tokio::time::timeout(Duration::from_secs(2),c.execute(request("reactivate-one",CatalogCommand::ActivateCollection {
        tenant_id:"alpha".into(),collection_id:"one".into(),
    }))).await.unwrap().unwrap();
    assert!(tokio::time::timeout(Duration::from_secs(2),c.authorized("alpha".into(),"one".into(),|_|async {true}))
        .await.unwrap().unwrap(),"old-incarnation cleanup must not block the replacement's requests");
    let owner = c.clone(); let snapshot = tokio::spawn(async move { owner.execution.freeze().await });
    tokio::task::yield_now().await; assert!(!snapshot.is_finished(),"cleanup still owns the snapshot barrier");
    resume.send(()).unwrap();
    let guard = tokio::time::timeout(Duration::from_secs(2),snapshot).await.unwrap().unwrap();
    drop(guard);
    assert!(!c.collections().await.unwrap().iter().any(|entry| entry.generation==one.generation));
    assert_eq!(c.next_deleted_collection(0).await.unwrap().unwrap().generation,two.generation);
}

#[tokio::test]
async fn reclamation_keeps_backup_and_receipt_fences_and_resumes_after_restart() {
    let parent = tempfile::tempdir().unwrap(); let root = parent.path().join("service");
    let c = setup(&root).await; create(&c,"alpha","retired").await;
    let old = c.listing("alpha").await.unwrap().remove(0);
    let backup = "f".repeat(64);
    c.execute(request("backup",CatalogCommand::RegisterBackup {tenant_id:"alpha".into(),collection_id:"retired".into(),backup_id:backup.clone()})).await.unwrap();
    let delete = request("delete",CatalogCommand::DeleteCollection {tenant_id:"alpha".into(),collection_id:"retired".into()});
    let receipt = c.execute(delete.clone()).await.unwrap();
    assert!(!c.reclaim_deleted(old.clone(), (), |_| async { panic!("live backup protects the incarnation"); #[allow(unreachable_code)] Ok(true) }).await.unwrap());
    c.execute(request("retire-backup",CatalogCommand::RetireBackup{backup_id:backup})).await.unwrap();
    assert!(c.reclaim_deleted(old.clone(), (), |_| async { Err("injected cleanup interruption".into()) }).await.is_err());
    assert!(c.collections().await.unwrap()[0].reclaiming);
    drop(c);
    let c = Catalog::open(&root).await.unwrap();
    assert!(c.collections().await.unwrap()[0].reclaiming);
    // New backups omit the in-progress deleted incarnation.
    let archive = parent.path().join("archive");
    let snapshot = c.backup_service(root.clone(),archive.clone(),"reclaim-archive".into(),BTreeMap::new()).await.unwrap();
    assert!(snapshot.record_seqs.is_empty());
    let restored = Catalog::open(&archive).await.unwrap(); assert!(restored.collections().await.unwrap().is_empty()); drop(restored);
    let fresh = c.execute(request("recreate",CatalogCommand::PrepareCollection {tenant_id:"alpha".into(),collection_id:"retired".into(),config:config()})).await.unwrap();
    assert!(c.reclaim_deleted(old.clone(), (), |_| async { Ok(true) }).await.unwrap());
    assert_eq!(c.execute(delete).await.unwrap(), receipt);
    assert_eq!(c.collections().await.unwrap().len(),1);
    assert_eq!(c.collections().await.unwrap()[0].generation,fresh.seq);
    assert!(c.reclaim_deleted(old, (), |_| async { panic!("already reclaimed"); #[allow(unreachable_code)] Ok(true) }).await.unwrap());
}
#[test]
fn tenant_and_collection_names_reject_invalid_path_components() {
    for value in [
        "a",
        "documents",
        "knowledge-base",
        "user_memory",
        &"a".repeat(63),
    ] {
        validate_name(value).unwrap();
    }
    for value in [
        "",
        "A",
        "0name",
        "../x",
        "a/b",
        "a\\b",
        "a.b",
        "a b",
        "中文",
        &"a".repeat(64),
    ] {
        assert!(validate_name(value).is_err(), "{value}");
    }
}
#[test]
fn tenant_uuid_names_remain_safe_path_components() {
    for value in ["12345678-1234-4234-8234-123456789012", "0name", "tenant"] {
        validate_tenant(value).unwrap();
    }
    for value in ["", "../x", "A", "@master", "a/b", "a\\b", "中文", &"a".repeat(64)] {
        assert!(validate_tenant(value).is_err(), "{value}");
    }
}
#[tokio::test]
async fn tenant_namespaces_same_name_collections_and_scoped_retries_survive_reopen() {
    let parent = tempfile::tempdir().unwrap();
    let path = parent.path().join("service");
    let catalog = setup(&path).await;
    let alpha = create(&catalog, "12345678-1234-4234-8234-123456789012", "documents").await;
    let beta = create(&catalog, "beta", "documents").await;
    assert_ne!(alpha.seq, beta.seq);
    assert_eq!(catalog.listing("12345678-1234-4234-8234-123456789012").await.unwrap().len(), 1);
    assert_eq!(
        catalog
            .authorized("12345678-1234-4234-8234-123456789012".into(), "documents".into(), |e| async move {
                e.tenant_id
            })
            .await
            .unwrap(),
        "12345678-1234-4234-8234-123456789012"
    );
    assert!(
        catalog
            .authorized("12345678-1234-4234-8234-123456789012".into(), "missing".into(), |_| async {})
            .await
            .is_err()
    );
    assert!(catalog.listing(MASTER).await.is_err());
    let retry = request(
        "create-documents",
        CatalogCommand::PrepareCollection {
            tenant_id: "12345678-1234-4234-8234-123456789012".into(),
            collection_id: "documents".into(),
            config: config(),
        },
    );
    assert_eq!(catalog.execute(retry.clone()).await.unwrap(), alpha);
    let mut different = retry.clone();
    different.command = CatalogCommand::DeleteCollection {
        tenant_id: "12345678-1234-4234-8234-123456789012".into(),
        collection_id: "documents".into(),
    };
    assert!(matches!(
        catalog.execute(different).await,
        Err(CatalogError::Conflict(_))
    ));
    drop(catalog);
    let catalog = Catalog::open(&path).await.unwrap();
    assert_eq!(catalog.execute(retry).await.unwrap(), alpha);
    assert_eq!(catalog.listing("beta").await.unwrap()[0].tenant_id, "beta");
    let entries = catalog.collections().await.unwrap();
    assert_eq!(entries.iter().filter(|entry| entry.collection_id == "documents").count(), 2);
    assert!(path.join("metadata.sqlite").exists());
}
#[tokio::test]
async fn cancelled_namespace_work_does_not_block_unrelated_collection_control() {
    let parent = tempfile::tempdir().unwrap();
    let catalog = setup(&parent.path().join("service")).await;
    create(&catalog, "alpha", "documents").await;
    let (entered, ready) = tokio::sync::oneshot::channel();
    let (release, wait) = tokio::sync::oneshot::channel();
    let owner = catalog.clone();
    let caller = tokio::spawn(async move {
        owner.authorized("alpha".into(), "documents".into(), |_| async move {
            entered.send(()).unwrap(); wait.await.unwrap(); 42
        }).await
    });
    ready.await.unwrap(); caller.abort(); let _ = caller.await;
    tokio::time::timeout(Duration::from_secs(2), create(&catalog, "beta", "independent"))
        .await.unwrap();
    assert_eq!(catalog.listing("alpha").await.unwrap().len(), 1);
    release.send(()).unwrap();
    let _barrier = catalog.execution.freeze().await;
}
#[tokio::test]
async fn tenant_backup_ownership_and_restore_intents_survive_restart() {
    let parent = tempfile::tempdir().unwrap();
    let path = parent.path().join("service");
    let catalog = setup(&path).await;
    create(&catalog, "alpha", "documents").await;
    let id = "f".repeat(64);
    catalog
        .execute(request(
            "backup",
            CatalogCommand::RegisterBackup {
                tenant_id: "alpha".into(),
                collection_id: "documents".into(),
                backup_id: id.clone(),
            },
        ))
        .await
        .unwrap();
    catalog.require_backup("alpha", &id).await.unwrap();
    assert!(catalog.require_backup("beta", &id).await.is_err());
    let restore = |tenant: &str| {
        request(
            "restore",
            CatalogCommand::PrepareRestore {
                tenant_id: tenant.into(),
                collection_id: "restored".into(),
                config: config(),
                backup_id: id.clone(),
            },
        )
    };
    assert!(catalog.execute(restore("beta")).await.is_err());
    catalog.execute(restore("alpha")).await.unwrap();
    assert!(matches!(
        catalog
            .execute(request(
                "retire",
                CatalogCommand::RetireBackup {
                    backup_id: id.clone()
                }
            ))
            .await,
        Err(CatalogError::Conflict(_))
    ));
    drop(catalog);
    let catalog = Catalog::open(&path).await.unwrap();
    catalog.require_backup("alpha", &id).await.unwrap();
    assert!(catalog.require_backup("beta", &id).await.is_err());
}
#[tokio::test]
async fn invalid_configuration_is_rejected_without_poisoning_catalog() {
    let parent = tempfile::tempdir().unwrap();
    let path = parent.path().join("service");
    let catalog = setup(&path).await;
    for boost in [f32::NAN, f32::INFINITY, -1.0] {
        let mut config = config();
        config.schema[0].boost = boost;
        assert!(
            catalog
                .execute(request(
                    "invalid",
                    CatalogCommand::PrepareCollection {
                        tenant_id: "alpha".into(),
                        collection_id: "invalid".into(),
                        config
                    }
                ))
                .await
                .is_err()
        );
    }
    assert!(catalog.listing("alpha").await.unwrap().is_empty());
    drop(catalog);
    assert!(
        Catalog::open(&path)
            .await
            .unwrap()
            .collections()
            .await
            .unwrap()
            .is_empty()
    );
}
#[tokio::test]
async fn complete_service_restore_retains_namespace_ownership_and_fences_historical_operations() {
    let parent = tempfile::tempdir().unwrap();
    let root = parent.path().join("service");
    let catalog = setup(&root).await;
    create(&catalog, "alpha", "documents").await;
    let entry = catalog.listing("alpha").await.unwrap().pop().unwrap();
    entry.prepare_parent(&root).unwrap();
    let partition = crate::record::RecordPartition::create(&root.join(entry.directory()), config())
        .await
        .unwrap();
    let archive = parent.path().join("archive");
    let backup = catalog
        .backup_service(
            root.clone(),
            archive.clone(),
            "backup".into(),
            BTreeMap::from([(entry.scope(), partition.clone())]),
        )
        .await
        .unwrap();
    let restored = parent.path().join("restored");
    let receipt = Catalog::restore_service(archive, restored.clone(), "restore".into())
        .await.unwrap();
    assert_eq!(receipt.source_catalog_hash.as_ref(), backup.objects.get(""));
    assert!(!restored.join("authority-at-backup").exists());
    let catalog = Catalog::open(&restored).await.unwrap();
    catalog.require_service_completion(&restored).await.unwrap();
    assert_eq!(catalog.listing("alpha").await.unwrap().len(), 1);
    assert!(catalog.listing("beta").await.unwrap().is_empty());
    assert!(matches!(catalog.execute(request("create-documents", CatalogCommand::PrepareCollection {
        tenant_id: "alpha".into(), collection_id: "documents".into(), config: config(),
    })).await, Err(CatalogError::Conflict(_))));

}
#[tokio::test]
async fn receipt_pruning_retains_tenant_ownership_and_rejects_expired_retry() {
    let parent = tempfile::tempdir().unwrap();
    let root = parent.path().join("service");
    let catalog = setup(&root).await;
    create(&catalog, "alpha", "documents").await;
    let id = OperationId::new("create-documents".into());
    catalog.inner.lock().await.compact(id.epoch + 2).unwrap();
    drop(catalog);
    let catalog = Catalog::open(&root).await.unwrap();
    assert_eq!(
        catalog.operation_for("alpha", &id).await.unwrap_err(),
        CatalogError::OperationExpired
    );
    assert_eq!(catalog.listing("alpha").await.unwrap().len(), 1);
}
#[tokio::test]
async fn panicking_owned_collection_work_fences_new_operations() {
    let parent = tempfile::tempdir().unwrap();
    let root = parent.path().join("service");
    let catalog = setup(&root).await;
    create(&catalog, "alpha", "documents").await;
    let outcome = catalog
        .authorized("alpha".into(), "documents".into(), |_| async {
            panic!("injected");
        })
        .await;
    assert!(matches!(outcome, Err(CatalogError::OutcomeUnknown(_))));
    assert_eq!(
        catalog.listing("alpha").await.unwrap_err(),
        CatalogError::RecoveryRequired
    );
}
#[tokio::test]
#[ignore = "subprocess worker invoked by sqlite_process_exit_preserves_collection_and_receipt_atomicity"]
async fn sqlite_crash_worker() {
    let root = std::path::PathBuf::from(std::env::var_os("ANYSEEK_CATALOG_CHILD_PATH").unwrap());
    let catalog = Catalog::open(&root).await.unwrap();
    unsafe { std::env::set_var("ANYSEEK_CATALOG_CRASH", std::env::var("ANYSEEK_CATALOG_CHILD_STAGE").unwrap()); }
    let _ = catalog
        .execute(request(
            "crash-delete",
            CatalogCommand::DeleteCollection { tenant_id: "alpha".into(), collection_id: "documents".into() },
        ))
        .await;
    panic!("boundary not reached");
}
#[tokio::test]
async fn sqlite_process_exit_preserves_collection_and_receipt_atomicity() {
    for stage in ["before_commit", "after_commit"] {
        let parent = tempfile::tempdir().unwrap();
        let root = parent.path().join("service");
        let original = setup(&root).await;
        create(&original, "alpha", "documents").await;
        drop(original);
        let output = std::process::Command::new(std::env::current_exe().unwrap())
            .args([
                "--exact",
                "catalog::tests::sqlite_crash_worker",
                "--ignored",
            ])
            .env("ANYSEEK_CATALOG_CHILD_PATH", &root)
            .env("ANYSEEK_CATALOG_CHILD_STAGE", stage)
            .output()
            .unwrap();
        assert_eq!(
            output.status.code(),
            Some(73),
            "{}",
            String::from_utf8_lossy(&output.stderr)
        );
        let catalog = Catalog::open(&root).await.unwrap();
        let receipt = catalog
            .operation_for("alpha", &OperationId::new("crash-delete".into()))
            .await
            .unwrap();
        assert_eq!(
            !catalog.listing("alpha").await.unwrap().is_empty(),
            receipt.is_none()
        );
        if stage == "after_commit" {
            assert!(receipt.is_some());
        }
        if stage == "before_commit" { assert!(receipt.is_none()); }
    }
}

#[tokio::test]
async fn complete_service_snapshot_drains_owned_lifecycle_work_and_excludes_queued_writes() {
    use crate::record::{RecordPartition, RecordWrite};
    let parent = tempfile::tempdir().unwrap();
    let root = parent.path().join("service");
    let catalog = setup(&root).await;
    let mut records = BTreeMap::new();
    for tenant in ["alpha", "beta"] {
        let receipt = create(&catalog, tenant, "documents").await;
        let entry = catalog.listing(tenant).await.unwrap().remove(0);
        entry.prepare_parent(&root).unwrap();
        let partition = RecordPartition::create(&root.join(entry.directory()), config())
            .await
            .unwrap();
        records.insert(
            format!("{tenant}/documents/{:016x}", receipt.seq),
            partition,
        );
    }
    let write = |nonce: &str| {
        serde_json::from_value::<RecordWrite>(json!({"operation_id":OperationId::new(nonce.into()),"record_id":"r","expected":"Absent","document":{"body":"alpha"}})).unwrap()
    };
    let alpha = catalog.listing("alpha").await.unwrap().remove(0);
    let beta = catalog.listing("beta").await.unwrap().remove(0);
    let first = records[&alpha.scope()].clone();
    let command = write("owned");
    let second = records[&beta.scope()].clone();
    let queued_command = write("queued");
    let (entered, ready) = tokio::sync::oneshot::channel();
    let (release, wait) = tokio::sync::oneshot::channel();
    let owner = catalog.clone();
    let caller = tokio::spawn(async move {
        owner
            .authorized("alpha".into(), "documents".into(), |_| async move {
                entered.send(()).unwrap();
                wait.await.unwrap();
                first.write(command).await
            })
            .await
    });
    ready.await.unwrap();
    caller.abort();
    let _ = caller.await;
    let owner = catalog.clone();
    let archive = parent.path().join("archive");
    let snapshot = tokio::spawn(async move {
        owner
            .backup_service(root, archive, "cut".into(), records)
            .await
    });
    tokio::time::timeout(Duration::from_secs(5), async {
        while catalog.execution.global.clone().try_read_owned().is_ok() {
            tokio::task::yield_now().await;
        }
    })
    .await
    .unwrap();
    let owner = catalog.clone();
    let ran = Arc::new(AtomicBool::new(false));
    let flag = ran.clone();
    let queued = tokio::spawn(async move {
        owner
            .authorized("beta".into(), "documents".into(), |_| async move {
                flag.store(true, Ordering::Release);
                second.write(queued_command).await
            })
            .await
    });
    assert!(!snapshot.is_finished());
    assert!(!ran.load(Ordering::Acquire));
    release.send(()).unwrap();
    let receipt = snapshot.await.unwrap().unwrap();
    assert_eq!(receipt.record_seqs[&alpha.scope()], 1);
    assert_eq!(receipt.record_seqs[&beta.scope()], 0);
    queued.await.unwrap().unwrap().unwrap();
    assert!(ran.load(Ordering::Acquire));
}

#[tokio::test]
async fn service_backup_waits_for_io_during_retained_record_validation() {
    use crate::record::{RecordPartition, RecordWrite};
    use crate::resources::{Governor, Lane, saturate_io_for_test};

    let parent = tempfile::tempdir().unwrap();
    let root = parent.path().join("service");
    let catalog = setup(&root).await;
    let partition = RecordPartition::create(&parent.path().join("seed"), config())
        .await
        .unwrap();
    let write: RecordWrite = serde_json::from_value(json!({
        "operation_id": OperationId::new("backup-io".into()),
        "record_id": "record", "expected": "Absent",
        "document": {"body": "sealed source"}
    })).unwrap();
    let receipt = partition.write(write).await.unwrap();
    let id = "a".repeat(64);
    let retained = root.join(format!("backup-{id}"));
    partition.checkpoint(&retained).await.unwrap();
    partition.finish_service_shutdown().await.unwrap();
    drop(partition);

    let marker = retained.join(".test-open-final-validation-pause");
    let entered = retained.join(".test-open-final-validation-pause-entered");
    std::fs::write(&marker, b"pause before validating the selected Record cut").unwrap();
    let scope = Arc::new(Governor::default()).admit("service".into(), Lane::Background, 0).unwrap();
    let destination = parent.path().join("archive");
    let mut backup = {
        let destination = destination.clone();
        tokio::spawn(scope.clone().run(async move {
            catalog.backup_service(root, destination, "cut".into(), BTreeMap::new()).await
        }))
    };
    tokio::time::timeout(Duration::from_secs(10), async {
        while !entered.exists() {
            assert!(!backup.is_finished());
            tokio::time::sleep(Duration::from_millis(5)).await;
        }
    }).await.unwrap();
    let io = tokio::time::timeout(Duration::from_secs(10), saturate_io_for_test(&scope)).await.unwrap();
    std::fs::remove_file(marker).unwrap();
    let early = tokio::time::timeout(Duration::from_millis(100), &mut backup).await;
    assert!(early.is_err(), "the same backup must wait for the file transaction, got {early:?}");
    assert!(!destination.exists());
    drop(io);

    let snapshot = tokio::time::timeout(Duration::from_secs(10), backup)
        .await.unwrap().unwrap().unwrap();
    assert_eq!(snapshot.collection_backups[&id], receipt.seq);
    assert_eq!(Catalog::completed_service_backup(&destination).unwrap(), Some(snapshot));
}

#[tokio::test]
async fn service_backup_uses_sealed_cut_under_io_pressure() {
    use crate::record::{RecordPartition, RecordWrite};
    use crate::resources::{Governor, Lane, saturate_io_for_test};

    let parent = tempfile::tempdir().unwrap();
    let root = parent.path().join("service");
    let catalog = setup(&root).await;
    create(&catalog, "alpha", "documents").await;
    let entry = catalog.listing("alpha").await.unwrap().pop().unwrap();
    entry.prepare_parent(&root).unwrap();
    let partition = RecordPartition::create(&root.join(entry.directory()), config())
        .await
        .unwrap();
    let write: RecordWrite = serde_json::from_value(json!({
        "operation_id": OperationId::new("sealed-backup".into()),
        "record_id": "record", "expected": "Absent",
        "document": {"body": "sealed source"}
    }))
    .unwrap();
    let receipt = partition.write(write.clone()).await.unwrap();
    assert_eq!(partition.compact_journal().await.unwrap(), receipt.seq);
    partition.finish_service_shutdown().await.unwrap();
    drop(partition);
    let partition = RecordPartition::open(&root.join(entry.directory()), config().max_journal_bytes)
        .await
        .unwrap();

    let archive = parent.path().join("archive");
    let scope = Arc::new(Governor::default())
        .admit("service".into(), Lane::Background, 0)
        .unwrap();
    let io = saturate_io_for_test(&scope).await;
    let mut backup = {
        let archive = archive.clone();
        let records = BTreeMap::from([(entry.scope(), partition.clone())]);
        tokio::spawn(scope.run(async move {
            catalog.backup_service(root, archive, "backup".into(), records).await
        }))
    };
    let early = tokio::time::timeout(Duration::from_millis(100), &mut backup).await;
    assert!(early.is_err(), "the admitted backup must wait for file I/O, got {early:?}");
    assert!(!archive.exists());
    drop(io);

    let snapshot = tokio::time::timeout(Duration::from_secs(10), backup)
        .await
        .unwrap()
        .unwrap()
        .unwrap();
    assert_eq!(snapshot.record_seqs[&entry.scope()], receipt.seq);
    assert_eq!(Catalog::completed_service_backup(&archive).unwrap(), Some(snapshot));

    let restored = parent.path().join("restored");
    Catalog::restore_service(archive, restored.clone(), "restore".into())
        .await
        .unwrap();
    let restored = RecordPartition::open(&restored.join(entry.directory()), config().max_journal_bytes)
        .await
        .unwrap();
    assert_eq!(restored.write(write).await.unwrap(), receipt);
    let record = restored.get("record").await.unwrap().unwrap();
    assert_eq!(record.version, receipt.version);
    assert_eq!(record.document.unwrap()["body"], json!("sealed source"));
    restored.finish_service_shutdown().await.unwrap();
    partition.finish_service_shutdown().await.unwrap();
}

#[tokio::test]
async fn collection_recreation_keeps_generations_receipts_and_backups_separate() {
    use crate::record::{RecordPartition, RecordWrite};
    let parent = tempfile::tempdir().unwrap();
    let root = parent.path().join("service");
    let catalog = setup(&root).await;
    let first = create(&catalog, "alpha", "documents").await;
    let old = catalog.listing("alpha").await.unwrap().remove(0);
    old.prepare_parent(&root).unwrap();
    let partition = RecordPartition::create(&root.join(old.directory()), config())
        .await
        .unwrap();
    let write: RecordWrite = serde_json::from_value(json!({
        "operation_id":OperationId::new("same-write".into()), "record_id":"r",
        "expected":"Absent", "document":{"body":"old"}
    }))
    .unwrap();
    partition.write(write.clone()).await.unwrap();
    let backup_id = "e".repeat(64);
    catalog
        .execute(request(
            "old-backup",
            CatalogCommand::RegisterBackup {
                tenant_id: "alpha".into(),
                collection_id: "documents".into(),
                backup_id: backup_id.clone(),
            },
        ))
        .await
        .unwrap();
    let delete = request(
        "delete",
        CatalogCommand::DeleteCollection {
            tenant_id: "alpha".into(),
            collection_id: "documents".into(),
        },
    );
    catalog.execute(delete.clone()).await.unwrap();
    let second = catalog
        .execute(request(
            "recreate",
            CatalogCommand::PrepareCollection {
                tenant_id: "alpha".into(),
                collection_id: "documents".into(),
                config: config(),
            },
        ))
        .await
        .unwrap();
    catalog
        .execute(request(
            "reactivate",
            CatalogCommand::ActivateCollection {
                tenant_id: "alpha".into(),
                collection_id: "documents".into(),
            },
        ))
        .await
        .unwrap();
    let new = catalog.listing("alpha").await.unwrap().remove(0);
    assert_ne!(old.generation, new.generation);
    assert_ne!(old.directory(), new.directory());
    assert_eq!(new.generation, second.seq);
    // A captured old handle cannot enter work under the replacement's guard.
    assert!(matches!(
        catalog
            .authorized_generation(
                "alpha".into(),
                "documents".into(),
                old.generation,
                |_| async { panic!("stale work ran") }
            )
            .await,
        Err(CatalogError::Unauthorized)
    ));
    let current = RecordPartition::create(&root.join(&new.directory()), config())
        .await
        .unwrap();
    assert!(
        current
            .operation(&write.operation_id)
            .await
            .unwrap()
            .is_none()
    );
    let mut fresh = write.clone();
    fresh.document = Some(serde_json::from_value(json!({"body":"new"})).unwrap());
    current.write(fresh).await.unwrap();
    assert_eq!(
        partition.get("r").await.unwrap().unwrap().document.unwrap()["body"],
        "old"
    );
    assert_eq!(
        current.get("r").await.unwrap().unwrap().document.unwrap()["body"],
        "new"
    );
    assert!(
        catalog
            .execute(request(
                "reuse-backup",
                CatalogCommand::RegisterBackup {
                    tenant_id: "alpha".into(),
                    collection_id: "documents".into(),
                    backup_id: backup_id.clone(),
                }
            ))
            .await
            .is_err()
    );
    // Old control retries return their original outcome without mutating the new lifecycle.
    assert_eq!(
        catalog
            .execute(request(
                "create-documents",
                CatalogCommand::PrepareCollection {
                    tenant_id: "alpha".into(),
                    collection_id: "documents".into(),
                    config: config(),
                }
            ))
            .await
            .unwrap(),
        first
    );
    catalog.execute(delete).await.unwrap();
    assert_eq!(
        catalog.listing("alpha").await.unwrap()[0].generation,
        new.generation
    );
    catalog.require_backup("alpha", &backup_id).await.unwrap();
    drop(catalog);
    let catalog = Catalog::open(&root).await.unwrap();
    assert_eq!(catalog.collections().await.unwrap().len(), 2);
    assert_eq!(
        catalog.listing("alpha").await.unwrap()[0].generation,
        new.generation
    );
    // Complete-service snapshots retain both physical lifecycles and certify distinct cuts.
    let archive = parent.path().join("archive");
    let receipt = catalog
        .backup_service(
            root,
            archive.clone(),
            "generations".into(),
            BTreeMap::from([(old.scope(), partition), (new.scope(), current)]),
        )
        .await
        .unwrap();
    assert_eq!(receipt.record_seqs.len(), 2);
}
