//! Advisory immutable index selection for an authenticated local WAL prefix.
//! This directory protocol never writes or retires a journal generation.
use super::*;
use crate::active::ActiveStatistics;
use std::collections::BTreeSet;
use futures::FutureExt;

const HEAD: &str = "index-view-";
const PART: &str = "index-part-";
const MAX_METADATA: u64 = 16 * 1024 * 1024;

#[derive(Clone, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct Part {
    package: String,
    metadata: String,
    rows: usize,
    checksum: [u8; 32],
}
#[derive(Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct PackageMetadata {
    files: segment::Inventory,
    active: ActiveStatistics,
}
#[derive(Clone, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub(super) struct Manifest {
    generation: u64,
    cut: u64,
    revision: u64,
    lineage: String,
    config: [u8; 32],
    parts: Vec<Part>,
}
#[derive(Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct CheckedManifest {
    format: u32,
    checksum: [u8; 32],
    manifest: Manifest,
}

pub(super) type LoadedIndex = (VectorIndexArc, Vec<String>, BTreeMap<String, usize>);
pub(super) struct RecoveredPrefix {
    pub manifest: Manifest,
    pub state: State,
    pub index: LoadedIndex,
    pub packages: Vec<segment::Package>,
    pub consumed: usize,
}

pub(super) async fn recover_prefix(
    root: &Path, config: &RecordConfig, generation: u64, base: &State, frames: &[Vec<u8>],
) -> Result<Option<RecoveredPrefix>, RecordError> {
    let Some(head) = Manifest::read(root, config, generation, base)? else { return Ok(None); };
    let length = usize::try_from(head.cut - base.seq).map_err(storage)?;
    let frames = frames.get(..length).ok_or_else(|| storage("index manifest advances beyond the committed WAL"))?;
    if !pure_creates(base) {
        return Ok(None);
    }
    let mut state = base.try_clone()?;
    crate::resources::file_transaction(|| replay::apply_manifest_prefix(config, &mut state, frames))
        .await.map_err(|_| RecordError::Busy)??;
    let (index, packages) = head.load(root, config, &state).await?;
    log::info!("record_index_view event=recovered generation={generation} seq={} parts={}", head.cut, head.parts.len());
    Ok(Some(RecoveredPrefix { manifest: head, state, index, packages, consumed: length }))
}

fn hex(s: &str, length: usize) -> bool {
    s.len() == length && s.bytes().all(|b| b.is_ascii_digit() || (b'a'..=b'f').contains(&b))
}
fn package_name(s: &str) -> bool {
    s.strip_prefix("segment-").or_else(|| s.strip_prefix("cache-")).is_some_and(|id| hex(id, 32))
}
fn name_id(s: &str, prefix: &str) -> bool {
    s.strip_prefix(prefix).is_some_and(|id| hex(id, 32))
}
fn parse_head(name: &str) -> Option<(u64, u64, u64)> {
    let mut parts = name.strip_prefix(HEAD)?.split('-');
    let parse = |s: &str| hex(s, 16).then(|| u64::from_str_radix(s, 16).ok()).flatten();
    let values = (parse(parts.next()?)?, parse(parts.next()?)?, parse(parts.next()?)?);
    parts.next().is_none().then_some(values)
}
fn metadata_limit(config: &RecordConfig) -> u64 { config.max_journal_bytes.min(MAX_METADATA) }

fn read_metadata<T: serde::de::DeserializeOwned>(
    root: &Path, name: &str, limit: u64,
) -> Result<(T, crate::storage::build_budget::MemoryLease), RecordError> {
    let dir = root.join(name);
    let path = dir.join("metadata");
    let file = std::fs::symlink_metadata(&path).map_err(storage)?;
    if !std::fs::symlink_metadata(&dir).map_err(storage)?.file_type().is_dir()
        || !file.file_type().is_file() || file.len() > limit {
        return Err(storage("invalid index metadata path"));
    }
    let memory = crate::storage::build_budget::reserve_memory(file.len() * 32 + 1024)
        .map_err(memory_error)?;
    let bytes = segment::read_bounded(&path, file.len())?;
    Ok((serde_json::from_slice(&bytes).map_err(storage)?, memory))
}
fn publish_metadata(
    root: &Path, name: &str, value: &impl Serialize, limit: u64,
) -> Result<(), RecordError> {
    if !checkpoint_codec::json_fits(value, limit)? {
        return Err(RecordError::Busy);
    }
    let prepared = root.join(format!(".index-view-prepare-{:032x}", rand::random::<u128>()));
    let _pin = package_pins::Pin::acquire(std::slice::from_ref(&prepared))?;
    std::fs::create_dir(&prepared).map_err(storage)?;
    segment::write_json(&prepared.join("metadata"), value)?;
    crate::storage::partition::publish_bundle(&prepared, &root.join(name)).map_err(storage)
}

pub(super) fn pure_creates(state: &State) -> bool {
    usize::try_from(state.seq).ok() == Some(state.records.len())
        && state.operations.len() == state.records.len()
        && state.groups.is_none() && state.records.live_ttl_count() == 0
}

impl Manifest {
    pub(super) fn merge_inventory(&self, root: &Path, package: &Path, config: &RecordConfig)
        -> Result<Option<segment::Inventory>, RecordError> {
        let Some(part) = self.parts.iter().find(|part| package.file_name().is_some_and(|name| name == part.package.as_str()))
            else { return Ok(None); };
        let (value, _memory): (PackageMetadata, _) = read_metadata(root, &part.metadata, metadata_limit(config))?;
        if checkpoint_codec::json_digest(&value)? != part.checksum || value.active.keys.len() != part.rows {
            return Err(storage("independent index package metadata mismatch"));
        }
        Ok(Some(value.files))
    }
    fn name(&self) -> String {
        format!("{HEAD}{:016x}-{:016x}-{:016x}", self.generation, self.cut, self.revision)
    }
    pub(super) fn protects(&self, name: &str) -> bool {
        self.parts.iter().any(|part| part.package == name || part.metadata == name)
    }
    #[cfg(test)]
    fn cut(&self) -> u64 { self.cut }

    pub(super) fn reclaim(
        root: &Path, name: &str, current: Option<&Self>,
    ) -> Result<(), RecordError> {
        let current_name = current.is_some_and(|head| head.name() == name || head.protects(name));
        if !current_name && (parse_head(name).is_some() || name_id(name, PART)
            || name_id(name, ".index-view-prepare-")) {
            let path = root.join(name);
            package_pins::retire_if_unpinned(&path, || {
                match std::fs::symlink_metadata(&path) {
                    Ok(metadata) if metadata.file_type().is_dir() => std::fs::remove_dir_all(&path),
                    Ok(_) => std::fs::remove_file(&path),
                    Err(error) if error.kind() == std::io::ErrorKind::NotFound => Ok(()),
                    Err(error) => Err(error),
                }
                .map_err(storage)
            })?;
        }
        Ok(())
    }

    pub(super) fn read(
        root: &Path, config: &RecordConfig, generation: u64, state: &State,
    ) -> Result<Option<Self>, RecordError> {
        let mut latest = None;
        for entry in std::fs::read_dir(root).map_err(storage)? {
            let name = entry.map_err(storage)?.file_name();
            if let Some(key) = name.to_str().and_then(parse_head)
                && key.0 == generation && latest.is_none_or(|previous| key > previous) {
                latest = Some(key);
            }
        }
        let Some(key) = latest else { return Ok(None); };
        let name = format!("{HEAD}{:016x}-{:016x}-{:016x}", key.0, key.1, key.2);
        let (checked, _memory): (CheckedManifest, _) = read_metadata(root, &name, metadata_limit(config))?;
        let head = checked.manifest;
        let mut paths = BTreeSet::new();
        let rows = head.parts.iter().try_fold(0u64, |n, p| {
            package_name(&p.package).then_some(())?;
            name_id(&p.metadata, PART).then_some(())?;
            paths.insert(&p.package).then_some(())?;
            n.checked_add(p.rows as u64)
        });
        let identities = usize::try_from(head.cut).map_err(storage)?;
        if checked.format != 1 || (head.generation, head.cut, head.revision) != key
            || head.lineage != state.lineage || head.cut < state.seq || head.parts.is_empty()
            || head.config != checkpoint_codec::json_digest(config)?
            || checked.checksum != checkpoint_codec::json_digest(&head)?
            || rows != Some(head.cut) || head.parts.len() > capacity::package_target(identities) {
            return Err(storage("incompatible independent index manifest"));
        }
        Ok(Some(head))
    }

    async fn load(
        &self, root: &Path, config: &RecordConfig, state: &State,
    ) -> Result<(LoadedIndex, Vec<segment::Package>), RecordError> {
        if state.seq != self.cut || !pure_creates(state) {
            return Err(storage("index manifest is outside the ordinary create prefix"));
        }
        let (metadata, _memory) = crate::resources::file_transaction(|| {
            let mut metadata = Vec::new();
            let mut memory = Vec::new();
            for part in &self.parts {
                let (value, lease): (PackageMetadata, _) =
                    read_metadata(root, &part.metadata, metadata_limit(config))?;
                if checkpoint_codec::json_digest(&value)? != part.checksum
                    || value.active.keys.len() != part.rows {
                    return Err(storage("independent index package metadata mismatch"));
                }
                verify_population(&value.active, state)?;
                metadata.push(value);
                memory.push(lease);
            }
            Ok::<_, RecordError>((metadata, memory))
        }).await.map_err(|_| RecordError::Busy)??;
        let (files, statistics): (Vec<_>, Vec<_>) = metadata.into_iter()
            .map(|meta| (meta.files, meta.active)).unzip();
        let parts = self.parts.iter().zip(&files).map(|(part, inventory)| {
            (root.join(&part.package), inventory)
        }).collect();
        let index = anchor::Reference::load_index_parts(config, state, parts, statistics).await?;
        // The view's authenticated inventories remain usable as optional
        // package witnesses after replay. Candidate checkpoint preparation
        // revalidates their files and exact live row fingerprints.
        let packages = self.parts.iter().zip(files).filter_map(|(part, files)| {
            part.package.strip_prefix("segment-").map(|id| segment::Package { id: id.to_owned(), files })
        }).collect();
        Ok((index, packages))
    }
}

fn verify_population(active: &ActiveStatistics, state: &State) -> Result<(), RecordError> {
    active.validate().map_err(storage)?;
    for (position, id) in active.keys.iter().enumerate() {
        let row = state.records.find(id)?.ok_or_else(|| storage("index row is absent from the WAL cut"))?;
        let fingerprint = active.fingerprints[position];
        let matches = match &row {
            state_values::CurrentRow::Sealed(_) => row.matches_candidate(1, fingerprint),
            state_values::CurrentRow::Recent(record) => {
                let document = record.document.as_ref().ok_or_else(|| storage("index row is deleted"))?;
                let _memory = build_budget::admit_memory(record.wire_bytes() as u64 * 2 + 1024,
                    crate::resources::Scope::current().as_ref())?;
                let indexed = temporal::indexed(document, &record.temporal, record.ingested_at_ms);
                crate::active::fingerprint(&indexed).map_err(storage)? == fingerprint
            }
        };
        if !matches || !active.is_live(position) || active.revisions[position].0 != 1
            || active.revisions[position].1 > state.seq || row.version() != 1 {
            return Err(storage("independent index row differs from the WAL cut"));
        }
    }
    Ok(())
}

struct Plan {
    root: PathBuf,
    generation: u64,
    cut: u64,
    config: RecordConfig,
    lineage: String,
    previous: Option<Manifest>,
    packages: Vec<segment::Package>,
    components: Vec<crate::component::RetrievalSegment>,
    _owner: Arc<std::fs::File>,
}
struct Published {
    manifest: Manifest,
    _pins: Vec<Arc<package_pins::Pin>>,
}

impl Plan {
    async fn capture(inner: &Inner) -> Option<Self> {
        let cut = inner.index.frozen_through()?;
        if cut == 0 || !inner.supports_queryable_tail() || !pure_creates(&inner.state) {
            return None;
        }
        let _phase = maintenance::Phase::new("independent_index_capture_locked", cut);
        let generation = inner.journal.generation();
        Some(Self {
            root: inner.journal.root().to_owned(),
            generation,
            cut,
            config: inner.config.clone(),
            lineage: inner.state.lineage.clone(),
            previous: inner.index.index_manifest.as_ref().filter(|head| head.generation == generation).cloned(),
            packages: inner.anchor.iter().flat_map(anchor::Reference::retained_packages)
                .chain(&inner.index.merge_packages).chain(&inner.index.pending_seals).cloned().collect(),
            components: inner.index.frozen_components().await,
            _owner: inner.journal.owner_guard(),
        })
    }
    async fn publish(self) -> Result<Published, RecordError> {
        let _phase = maintenance::Phase::new("independent_index_manifest_io", self.cut);
        let root = self.root.canonicalize().map_err(storage)?;
        let disk_limit = anchor::closure_limit(self.config.max_journal_bytes)?;
        let _disk = crate::storage::build_budget::ensure_scope(&root, disk_limit).map_err(storage)?;
        let limit = metadata_limit(&self.config);
        let revision = self.previous.as_ref().map_or(0, |head| head.revision.saturating_add(1));
        let mut parts = Vec::new();
        let mut pins = Vec::new();
        for component in &self.components {
            let path = component.lexical.package_path().canonicalize().map_err(storage)?;
            let name = path.file_name().and_then(|value| value.to_str())
                .filter(|name| package_name(name) && path.parent() == Some(root.as_path()))
                .ok_or_else(|| storage("invalid independent index package name"))?;
            if let Some(known) = self.previous.as_ref().and_then(|head| head.parts.iter().find(|part| part.package == name)) {
                pins.push(package_pins::Pin::acquire(&[path.clone(), root.join(&known.metadata)])?);
                parts.push(known.clone());
                continue;
            }
            let (active, _memory) = {
                let shard = component.vector.read().await;
                let active = shard.active.as_ref().ok_or_else(|| storage("missing view statistics"))?;
                if active.keys.is_empty() { continue; }
                let bytes = checkpoint_codec::json_length(active)? as u64;
                if bytes > limit { return Err(RecordError::Busy); }
                let memory = crate::storage::build_budget::reserve_memory(bytes * 32 + 1024).map_err(memory_error)?;
                (active.clone_local(), memory)
            };
            active.validate().map_err(storage)?;
            if active.revisions.iter().enumerate().any(|(id, (version, seq))| {
                *version != 1 || *seq > self.cut || !active.is_live(id)
            }) { return Err(storage("non-create rows in independent index prefix")); }
            let sidecar = format!("{PART}{:032x}", rand::random::<u128>());
            pins.push(package_pins::Pin::acquire(&[path.clone(), root.join(&sidecar)])?);
            let known = self.packages.iter().find(|package| name.strip_prefix("segment-") == Some(package.id.as_str()));
            let io = crate::resources::io_scope(crate::resources::Lane::Background)
                .journal_io().await.map_err(|_| RecordError::Busy)?;
            let part = io.run_blocking(|| {
                let files = match known {
                    Some(package) => package.files.clone(),
                    None => {
                        segment::sync_tree(&path)?;
                        segment::files(&path, disk_limit)?
                    }
                };
                let rows = active.keys.len();
                let value = PackageMetadata { files, active };
                let checksum = checkpoint_codec::json_digest(&value)?;
                publish_metadata(&root, &sidecar, &value, limit)?;
                Ok::<_, RecordError>(Part { package: name.to_owned(), metadata: sidecar, rows, checksum })
            })?;
            parts.push(part);
        }
        if parts.iter().map(|part| part.rows as u64).sum::<u64>() != self.cut {
            return Err(storage("index parts do not cover the complete WAL prefix"));
        }
        let manifest = Manifest {
            generation: self.generation, cut: self.cut, revision, lineage: self.lineage,
            config: checkpoint_codec::json_digest(&self.config)?, parts,
        };
        let name = manifest.name();
        let checked = CheckedManifest { format: 1, checksum: checkpoint_codec::json_digest(&manifest)?, manifest };
        pins.push(package_pins::Pin::acquire(&[root.join(&name)])?);
        index_manifest_boundary(&root, "before_manifest").await;
        let io = crate::resources::io_scope(crate::resources::Lane::Background)
            .journal_io().await.map_err(|_| RecordError::Busy)?;
        io.run_blocking(|| publish_metadata(&root, &name, &checked, limit))?;
        index_manifest_boundary(&root, "after_manifest").await;
        Ok(Published { manifest: checked.manifest, _pins: pins })
    }
}

impl Inner {
    pub(super) fn request_index_manifest(&mut self) {
        if self.supports_queryable_tail() && pure_creates(&self.state) {
            self.index_manifest_dirty = true;
        }
    }
}

impl RecordPartition {
    pub(super) fn schedule_index_manifest(&self, inner: &mut Inner) {
        if !inner.index_manifest_dirty || inner.index_manifest_active || inner.background.is_some() {
            return;
        }
        inner.index_manifest_dirty = false;
        inner.index_manifest_active = true;
        let partition = self.clone();
        drop(crate::resources::spawn_background(async move {
            let result = std::panic::AssertUnwindSafe(async {
                let plan = {
                    let inner = partition.inner.lock().await;
                    Plan::capture(&inner).await
                };
                if let Some(plan) = plan { plan.publish().await.map(Some) } else { Ok(None) }
            }).catch_unwind().await;
            let mut inner = partition.inner.lock().await;
            inner.index_manifest_active = false;
            match result {
                Ok(Ok(Some(published))) if inner.healthy && inner.journal.generation() == published.manifest.generation => {
                    let _phase = maintenance::Phase::new("independent_index_select_locked", published.manifest.cut);
                    let Manifest { generation, cut, revision, ref parts, .. } = published.manifest;
                    log::info!("record_index_view event=published generation={generation} seq={cut} revision={revision} parts={}", parts.len());
                    inner.index.index_manifest = Some(published.manifest);
                }
                Ok(Err(error)) => log::warn!("record_index_view event=publication_deferred error={error}"),
                Err(_) => log::warn!("record_index_view event=publication_unwound"),
                _ => {}
            }
            partition.schedule_maintenance(&mut inner);
        }));
    }
}

async fn index_manifest_boundary(_root: &Path, _name: &str) {
    #[cfg(feature = "fault-injection")]
    if std::env::var("ANYSEEK_INDEX_MANIFEST_PAUSE").as_deref() == Ok(_name) {
        let marker = _root.join(".test-index-manifest-boundary");
        if std::fs::write(&marker, _name).is_ok() {
            let deadline = std::time::Instant::now() + std::time::Duration::from_secs(15);
            while std::time::Instant::now() < deadline && marker.exists() {
                tokio::time::sleep(std::time::Duration::from_millis(5)).await;
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::record::tests::{config, query, write};
    use crate::vector_similarity::AnnMode;

    async fn rotate(partition: &RecordPartition) {
        {
            let mut inner = partition.inner.lock().await;
            inner.maintain_index_tail().await.unwrap();
            partition.schedule_index_manifest(&mut inner);
        }
        tokio::time::timeout(std::time::Duration::from_secs(20), async {
            while partition.inner.lock().await.index_manifest_active {
                tokio::time::sleep(std::time::Duration::from_millis(5)).await;
            }
        }).await.unwrap();
    }

    #[tokio::test]
    async fn independently_published_prefix_replays_group_and_tombstone_suffix() {
        let directory = tempfile::tempdir().unwrap();
        let root = directory.path().join("records");
        let settings = config();
        let partition = RecordPartition::create(&root, settings.clone()).await.unwrap();
        let create = write("create", "a", "alpha pinned before rotation", ExpectedVersion::Absent);
        let first = partition.write(create.clone()).await.unwrap();
        let generation = partition.inner.lock().await.journal.generation();
        rotate(&partition).await;
        {
            let inner = partition.inner.lock().await;
            assert_eq!(inner.index.index_manifest.as_ref().unwrap().cut(), first.seq);
            assert_eq!(inner.journal.generation(), generation);
            assert!(inner.anchor.is_none());
        }
        let mut deleted = write("delete", "a", "", ExpectedVersion::Match(1));
        deleted.document = None;
        let tombstone = partition.write(deleted.clone()).await.unwrap();
        let group = GroupReplace {
            operation_id: OperationId::new("make-group".into()), group_id: "g".into(),
            expected_group_version: 0,
            records: ["b", "c"].into_iter().map(|id| group_plan::GroupRecord {
                record_id: id.into(),
                document: write(id, id, "alpha group", ExpectedVersion::Absent).document.unwrap(),
                temporal: None,
            }).collect(),
        };
        let grouped = partition.replace_group(group.clone()).await.unwrap();
        partition.inner.lock().await.index.drain_indexes().await.unwrap();
        crate::record::tests::wait_maintenance_idle(&partition).await;
        partition.finish_service_shutdown().await.unwrap();
        drop(partition);

        let reopened = RecordPartition::open(&root, settings.max_journal_bytes).await.unwrap();
        let progress = reopened.committed_progress().await;
        assert_eq!(progress.committed_seq, Some(grouped.seq));
        assert_eq!(progress.lexical_seq, grouped.seq);
        assert_eq!(progress.vector_seq, grouped.seq);
        assert_eq!(reopened.inner.lock().await.index.index_manifest.as_ref().unwrap().cut(), first.seq);
        assert!(reopened.get("a").await.unwrap().is_none());
        assert_eq!(reopened.operation(&create.operation_id).await.unwrap(), Some(first));
        assert_eq!(reopened.operation(&deleted.operation_id).await.unwrap(), Some(tombstone));
        assert_eq!(reopened.replace_group(group).await.unwrap(), grouped);
        assert_eq!(query(&reopened, SearchMode::Lexical).await.count_total, 2);
        reopened.finish_service_shutdown().await.unwrap();
    }

    #[tokio::test]
    async fn old_query_keeps_its_cut_when_the_next_index_manifest_is_selected() {
        let directory = tempfile::tempdir().unwrap();
        let root = directory.path().join("records");
        let partition = RecordPartition::create(&root, config()).await.unwrap();
        let first = partition.write(write("a", "a", "alpha old", ExpectedVersion::Absent)).await.unwrap();
        rotate(&partition).await;
        let gate = root.join(".test-lexical-capture-pause");
        std::fs::write(&gate, b"pause").unwrap();
        let reader = {
            let partition = partition.clone();
            tokio::spawn(async move {
                partition.search("alpha".into(), None, SearchMode::Lexical, vec![], 10).await
            })
        };
        let reached = tokio::time::timeout(std::time::Duration::from_secs(10), async {
            while !root.join(".test-lexical-capture-pause-entered").exists() {
                tokio::time::sleep(std::time::Duration::from_millis(5)).await;
            }
        }).await;
        let changed = if reached.is_ok() {
            tokio::time::timeout(std::time::Duration::from_secs(10), async {
                let last = partition.write(write("b", "b", "alpha new", ExpectedVersion::Absent)).await.unwrap();
                rotate(&partition).await;
                assert_eq!(partition.inner.lock().await.index.index_manifest.as_ref().unwrap().cut(), last.seq);
            }).await
        } else { reached };
        std::fs::remove_file(gate).unwrap();
        changed.expect("the new manifest must publish while the old view is pinned");
        let old = reader.await.unwrap().unwrap();
        assert_eq!(old.visible_seq, first.seq);
        assert_eq!(old.hits.len(), 1);
        assert_eq!(old.hits[0].record.record_id, "a");
        assert_eq!(query(&partition, SearchMode::Lexical).await.count_total, 2);
    }

    #[tokio::test]
    async fn early_compaction_publishes_fewer_components_and_keeps_wal_authority() {
        for refuse in [false, true] {
            let directory = tempfile::tempdir().unwrap();
            let root = directory.path().join("records");
            let mut settings = config();
            settings.schema.push(SchemaField::new("label".into(), false, false, false, crate::index::FieldType::String, true, 1.0));
            let partition = RecordPartition::create(&root, settings.clone()).await.unwrap();
            if refuse {
                std::fs::write(root.join(".test-cache-merge-build-budget"), b"1").unwrap();
            }
            for ordinal in 0..6 {
                let id = format!("id-{ordinal}");
                let mut request = write(&id, &id, &format!("alpha term{ordinal}"), ExpectedVersion::Absent);
                let document = request.document.as_mut().unwrap();
                document.insert("label".into(), serde_json::json!(id));
                if ordinal == 5 { document.insert("vector".into(), serde_json::json!([0.0, 3.0])); }
                partition.write(request).await.unwrap();
                rotate(&partition).await;
            }
            tokio::time::timeout(std::time::Duration::from_secs(10), async {
                loop {
                    let inner = partition.inner.lock().await;
                    if !inner.maintenance_scheduled && !inner.index_manifest_active
                        && inner.maintenance_requested.is_none() { break; }
                    drop(inner);
                    tokio::time::sleep(std::time::Duration::from_millis(5)).await;
                }
            }).await.unwrap();
            {
                let inner = partition.inner.lock().await;
                assert_eq!(inner.journal.generation(), 0);
                assert!(inner.anchor.is_none());
                let head = inner.index.index_manifest.as_ref().unwrap();
                assert_eq!(head.cut(), 6);
                assert_eq!(head.parts.len(), if refuse { 6 } else { 5 });
                assert_eq!(inner.index.component_count().await, head.parts.len() + 1);
            }
            let last = partition.write(write("next", "next", "alpha", ExpectedVersion::Absent)).await.unwrap();
            assert_eq!(last.seq, 7);
            assert_eq!(query(&partition, SearchMode::Lexical).await.count_total, 7);
            partition.finish_service_shutdown().await.unwrap();
            drop(partition);
            let reopened = RecordPartition::open(&root, settings.max_journal_bytes).await.unwrap();
            assert_eq!(reopened.inner.lock().await.index.index_manifest.as_ref().unwrap().cut(), 6);
            for ordinal in [4, 5] {
                let id = format!("id-{ordinal}");
                let filters = vec![FacetFilter::String { field: "label".into(), filter: vec![id.clone()] }];
                let lexical = reopened.search(format!("term{ordinal}"), None, SearchMode::Lexical, filters.clone(), 10).await.unwrap();
                assert_eq!(lexical.hits.len(), 1);
                assert_eq!(lexical.hits[0].record.record_id, id);
                let vector = reopened.search(String::new(), Some(Embedding::F32(vec![0.0, 1.0])),
                    SearchMode::Vector { similarity_threshold: Some(0.75), ann_mode: AnnMode::All }, filters, 10).await.unwrap();
                assert_eq!(vector.hits.len(), usize::from(ordinal == 5));
            }
            crate::record::tests::wait_maintenance_idle(&reopened).await;
            reopened.finish_service_shutdown().await.unwrap();
        }
    }

    #[tokio::test]
    async fn corrupted_advisory_segment_falls_back_without_changing_wal_authority() {
        let directory = tempfile::tempdir().unwrap();
        let root = directory.path().join("records");
        let settings = config();
        let partition = RecordPartition::create(&root, settings.clone()).await.unwrap();
        let mut last = None;
        for id in ["a", "b"] {
            let request = write(id, id, "alpha", ExpectedVersion::Absent);
            last = Some((request.operation_id.clone(), partition.write(request).await.unwrap()));
            rotate(&partition).await;
        }
        let (operation_id, receipt) = last.unwrap();
        let (generation, corrupt) = {
            let inner = partition.inner.lock().await;
            let manifest = inner.index.index_manifest.as_ref().unwrap();
            assert_eq!(manifest.cut(), receipt.seq);
            assert_eq!(manifest.parts.len(), 2);
            (inner.journal.generation(), root.join(&manifest.parts[0].package))
        };
        partition.finish_service_shutdown().await.unwrap();
        drop(partition);
        std::fs::write(corrupt.join("schema.json"), b"damaged test index").unwrap();
        let reopened = RecordPartition::open(&root, settings.max_journal_bytes).await.unwrap();
        assert!(reopened.inner.lock().await.index.index_manifest.is_none());
        assert_eq!(reopened.inner.lock().await.journal.generation(), generation);
        assert_eq!(reopened.operation(&operation_id).await.unwrap(), Some(receipt));
        assert!(!corrupt.exists());
        assert_eq!(query(&reopened, SearchMode::Lexical).await.count_total, 2);
        assert_eq!(query(&reopened, SearchMode::Vector { similarity_threshold: None, ann_mode: AnnMode::All }).await.count_total, 2);
        reopened.finish_service_shutdown().await.unwrap();
    }

    #[tokio::test]
    async fn residency_checkpoint_reuses_native_compaction_and_seals_receipt_values() {
        use crate::record::tests::wait_maintenance_idle;
        let directory = tempfile::tempdir().unwrap();
        let root = directory.path().join("records");
        let settings = config();
        let partition = RecordPartition::create(&root, settings.clone()).await.unwrap();
        for ordinal in 0..6 {
            let key = format!("row-{ordinal}");
            partition.write(write(&key, &key, "alpha", ExpectedVersion::Absent)).await.unwrap();
            rotate(&partition).await;
        }
        wait_maintenance_idle(&partition).await;
        let expected = write("row-0", "row-0", "alpha", ExpectedVersion::Absent);
        let original = partition.operation(&expected.operation_id).await.unwrap().unwrap();
        let package = {
            let inner = partition.inner.lock().await;
            let native = inner.index.merge_packages.first().unwrap().clone();
            let path = native.path(&root).unwrap().join("native/record-native.json");
            let manifest: serde_json::Value = serde_json::from_slice(&std::fs::read(path).unwrap()).unwrap();
            assert!(manifest[0].get("source_ordinals").is_none());
            native
        };
        partition.finish_service_shutdown().await.unwrap();
        drop(partition);
        let partition = RecordPartition::open(&root, settings.max_journal_bytes).await.unwrap();
        {
            let mut inner = partition.inner.lock().await;
            assert_eq!(inner.journal.generation(), 0);
            assert!(inner.index.merge_packages.iter().any(|recovered| recovered.id == package.id));
            inner.maintenance_requested = Some(maintenance::STATE_RESIDENCY_CAUSE);
            partition.schedule_maintenance(&mut inner);
        }
        wait_maintenance_idle(&partition).await;
        {
            let inner = partition.inner.lock().await;
            assert_eq!(inner.journal.generation(), 1);
            assert!(inner.anchor.as_ref().unwrap().retained_packages().iter().any(|selected| selected.id == package.id));
            assert_eq!(inner.state.operations.recent_count(), 0);
            assert!(inner.state.records.has_sealed_base());
        }
        partition.finish_service_shutdown().await.unwrap();
        drop(partition);
        let reopened = RecordPartition::open(&root, settings.max_journal_bytes).await.unwrap();
        assert_eq!(reopened.write(expected).await.unwrap(), original);
        assert_eq!(query(&reopened, SearchMode::Lexical).await.count_total, 6);
        wait_maintenance_idle(&reopened).await;
        reopened.finish_service_shutdown().await.unwrap();
    }

    #[tokio::test]
    async fn referenced_checkpoint_crosses_expanded_limit_and_authenticates_payloads() {
        use crate::record::tests::wait_maintenance_idle;
        use std::io::{Read, Seek, SeekFrom, Write};
        let temporary = tempfile::tempdir().unwrap();
        let root = temporary.path().join("records");
        let mut settings = config();
        settings.max_records = 100;
        settings.max_operations = 120;
        settings.max_record_bytes = 8192;
        settings.max_journal_bytes = 512 * 1024;
        let partition = RecordPartition::create(&root, settings.clone()).await.unwrap();
        let create = |ordinal: usize| {
            let key = format!("row-{ordinal:03}");
            write(&key, &key, &format!("alpha {key} {}", "padding ".repeat(450)), ExpectedVersion::Absent)
        };
        for i in 0..64 { partition.write(create(i)).await.unwrap(); }
        partition.compact_journal().await.unwrap();
        for i in 64..72 { partition.write(create(i)).await.unwrap(); }
        let latest = partition.operation(&create(71).operation_id).await.unwrap().unwrap();
        {
            let inner = partition.inner.lock().await;
            assert!(inner.snapshot_bytes as u64 > settings.max_journal_bytes);
            assert!(checkpoint_codec::storage_bound(&inner.state, inner.snapshot_bytes).unwrap().unwrap() as u64 <= settings.max_journal_bytes);
        }
        partition.compact_journal().await.unwrap();
        let tombstone = write("delete-extra", "extra", "", ExpectedVersion::Match(1));
        let mut tombstone = tombstone;
        tombstone.document = None;
        partition.write(write("create-extra", "extra", "alpha", ExpectedVersion::Absent)).await.unwrap();
        let deleted = partition.write(tombstone.clone()).await.unwrap();
        let group = GroupReplace {
            operation_id: OperationId::new("group".into()), group_id: "g".into(), expected_group_version: 0,
            records: vec![group_plan::GroupRecord { record_id: "member".into(),
                document: write("unused", "member", "alpha", ExpectedVersion::Absent).document.unwrap(), temporal: None }],
        };
        let grouped = partition.replace_group(group.clone()).await.unwrap();
        partition.compact_journal().await.unwrap();
        let payload_path = {
            let inner = partition.inner.lock().await;
            let anchor = inner.anchor.as_ref().unwrap();
            let manifest = root.join(format!("anchor-{}", anchor.identity())).join("manifest");
            let wire: serde_json::Value = serde_json::from_slice(&std::fs::read(manifest).unwrap()).unwrap();
            assert_eq!(wire["state"]["base"]["format"], 13);
            let id = inner.payloads.objects.keys().next().unwrap();
            root.join(format!("payload-{id}"))
        };
        wait_maintenance_idle(&partition).await;
        partition.finish_service_shutdown().await.unwrap();
        drop(partition);
        let reopened = RecordPartition::open(&root, settings.max_journal_bytes).await.unwrap();
        assert_eq!(reopened.write(create(71)).await.unwrap(), latest);
        assert_eq!(reopened.write(tombstone).await.unwrap(), deleted);
        assert!(reopened.get("extra").await.unwrap().is_none());
        assert_eq!(reopened.replace_group(group).await.unwrap(), grouped);
        assert_eq!(reopened.get("row-071").await.unwrap().unwrap().document, create(71).document);
        wait_maintenance_idle(&reopened).await;
        reopened.finish_service_shutdown().await.unwrap();
        drop(reopened);
        let mut file = std::fs::OpenOptions::new().read(true).write(true).open(payload_path).unwrap();
        let mut byte = [0];
        file.seek(SeekFrom::Start(16)).unwrap();
        file.read_exact(&mut byte).unwrap();
        file.seek(SeekFrom::Start(16)).unwrap();
        file.write_all(&[byte[0] ^ 1]).unwrap();
        file.sync_all().unwrap();
        assert!(RecordPartition::open(&root, settings.max_journal_bytes).await.is_err());
    }

    #[tokio::test]
    async fn shrinking_a_referenced_checkpoint_uses_an_ordinary_full_base() {
        use crate::record::tests::wait_maintenance_idle;

        for grouped in [false, true] {
            let temporary = tempfile::tempdir().unwrap();
            let root = temporary.path().join("records");
            let mut settings = config();
            settings.max_records = 100;
            settings.max_operations = 120;
            settings.max_record_bytes = 8192;
            settings.max_journal_bytes = 512 * 1024;
            let partition = RecordPartition::create(&root, settings.clone()).await.unwrap();
            let create = |ordinal: usize| {
                let key = format!("row-{ordinal:03}");
                write(&key, &key, &format!("alpha {key} {}", "padding ".repeat(450)), ExpectedVersion::Absent)
            };
            let read_manifest = |anchor: &anchor::Reference| -> serde_json::Value {
                let path = root.join(format!("anchor-{}", anchor.identity())).join("manifest");
                serde_json::from_slice(&std::fs::read(path).unwrap()).unwrap()
            };
            for i in 0..64 {
                partition.write(create(i)).await.unwrap();
            }
            partition.compact_journal().await.unwrap();
            for i in 64..72 {
                partition.write(create(i)).await.unwrap();
            }
            let group = if grouped {
                let request = GroupReplace {
                    operation_id: OperationId::new("group".into()),
                    group_id: "g".into(),
                    expected_group_version: 0,
                    records: vec![group_plan::GroupRecord {
                        record_id: "member".into(),
                        document: write("unused", "member", "alpha", ExpectedVersion::Absent).document.unwrap(),
                        temporal: None,
                    }],
                };
                let receipt = partition.replace_group(request.clone()).await.unwrap();
                Some((request, receipt))
            } else {
                None
            };
            let referenced_cut = partition.compact_journal().await.unwrap();
            let generation = {
                let inner = partition.inner.lock().await;
                assert_eq!(read_manifest(inner.anchor.as_ref().unwrap())["state"]["base"]["format"],
                    12 + u32::from(grouped));
                assert!(inner.snapshot_bytes as u64 > settings.max_journal_bytes);
                inner.journal.generation()
            };

            let update = write("shrink", "row-000", "short", ExpectedVersion::Match(1));
            let updated = partition.write(update.clone()).await.unwrap();
            let mut tombstones = Vec::new();
            for i in 1..=24 {
                let key = format!("row-{i:03}");
                let mut delete = write(&format!("delete-{i}"), &key, "", ExpectedVersion::Match(1));
                delete.document = None;
                let receipt = partition.write(delete.clone()).await.unwrap();
                tombstones.push((delete, receipt));
                let inner = partition.inner.lock().await;
                if checkpoint_codec::validate_size(inner.snapshot_bytes, 0, settings.max_journal_bytes).is_ok() {
                    break;
                }
            }
            let cut = {
                let inner = partition.inner.lock().await;
                assert_eq!(inner.journal.generation(), generation);
                assert!(inner.state.seq > referenced_cut);
                checkpoint_codec::validate_size(inner.snapshot_bytes, 0, settings.max_journal_bytes).unwrap();
                inner.state.seq
            };
            assert_eq!(partition.compact_journal().await.unwrap(), cut);
            {
                let inner = partition.inner.lock().await;
                assert_eq!(inner.journal.generation(), generation + 1);
                let manifest = read_manifest(inner.anchor.as_ref().unwrap());
                assert_eq!(manifest["state"]["base"]["format"], 10 + u32::from(grouped));
                assert!(manifest["state"]["deltas"].as_array().unwrap().is_empty());
            }
            wait_maintenance_idle(&partition).await;
            partition.finish_service_shutdown().await.unwrap();
            drop(partition);

            let reopened = RecordPartition::open(&root, settings.max_journal_bytes).await.unwrap();
            let row = reopened.get("row-000").await.unwrap().unwrap();
            assert_eq!(row.version, 2);
            assert_eq!(row.document, update.document);
            assert_eq!(reopened.write(update).await.unwrap(), updated);
            for (request, receipt) in tombstones {
                assert!(reopened.get(&request.record_id).await.unwrap().is_none());
                assert_eq!(receipt.version, 2);
                assert_eq!(reopened.write(request).await.unwrap(), receipt);
            }
            let recreated = reopened.write(write("recreate", "row-001", "new", ExpectedVersion::Absent)).await.unwrap();
            assert_eq!(recreated.version, 3);
            if let Some((request, receipt)) = group {
                assert_eq!(reopened.replace_group(request).await.unwrap(), receipt);
            }
            wait_maintenance_idle(&reopened).await;
            reopened.finish_service_shutdown().await.unwrap();
        }
    }

    #[cfg(all(unix, feature = "fault-injection"))]
    #[tokio::test]
    async fn hard_kill_before_and_after_manifest_authority_unchanged() {
        use std::os::unix::process::ExitStatusExt;
        use std::time::Duration;

        if let Some(root) = std::env::var_os("ANYSEEK_TEST_INDEX_MANIFEST_ROOT") {
            let partition = RecordPartition::create(Path::new(&root), config()).await.unwrap();
            partition.write(write("first", "a", "alpha durable", ExpectedVersion::Absent)).await.unwrap();
            rotate(&partition).await;
            panic!("the parent must kill the paused worker");
        }
        for stage in ["before_manifest", "after_manifest"] {
            let directory = tempfile::tempdir().unwrap();
            let root = directory.path().join("records");
            let mut child = std::process::Command::new(std::env::current_exe().unwrap())
                .args(["--exact", "record::index_manifest::tests::hard_kill_before_and_after_manifest_authority_unchanged"])
                .env("ANYSEEK_TEST_INDEX_MANIFEST_ROOT", &root)
                .env("ANYSEEK_INDEX_MANIFEST_PAUSE", stage)
                .spawn().unwrap();
            let marker = root.join(".test-index-manifest-boundary");
            let reached = tokio::time::timeout(Duration::from_secs(10), async {
                loop {
                    if std::fs::read_to_string(&marker).is_ok_and(|text| text == stage) { break true; }
                    if child.try_wait().unwrap().is_some() { break false; }
                    tokio::time::sleep(Duration::from_millis(5)).await;
                }
            }).await;
            if child.try_wait().unwrap().is_none() { child.kill().unwrap(); }
            assert!(matches!(reached, Ok(true)), "child never reached {stage}");
            assert_eq!(child.wait().unwrap().signal(), Some(9));
            std::fs::remove_file(marker).unwrap();

            let partition = RecordPartition::open(&root, config().max_journal_bytes).await.unwrap();
            {
                let inner = partition.inner.lock().await;
                assert_eq!(inner.journal.generation(), 0);
                assert!(inner.anchor.is_none());
                assert_eq!(inner.index.index_manifest.as_ref().map(Manifest::cut),
                           (stage == "after_manifest").then_some(1));
            }
            let record = partition.get("a").await.unwrap().unwrap();
            assert_eq!(record.version, 1);
            assert_eq!(record.document.unwrap()["body"], "alpha durable");
            let receipt = partition.operation(&OperationId::new("first".into())).await.unwrap().unwrap();
            assert_eq!((receipt.record_id.as_str(), receipt.version, receipt.seq), ("a", 1, 1));
            assert_eq!(query(&partition, SearchMode::Lexical).await.count_total, 1);
            partition.finish_service_shutdown().await.unwrap();
        }
    }
}
