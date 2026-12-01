//! Merge the immutable Tantivy postings and keep their output row mapping.
use super::*;
use tantivy::directory::Directory;

impl Runtime {
    pub(in crate::record) fn validate_merge_statistics(&self, active: &crate::active::ActiveStatistics) -> Result<(), RecordError> {
        let published = self.published.read().map_err(|_| RecordError::RecoveryRequired)?;
        let snapshot = published.as_ref().ok_or_else(|| storage("merged snapshot missing"))?;
        if snapshot.identities.len() != active.keys.len()
            || snapshot.identities.iter().zip(&active.keys).zip(&active.revisions)
                .any(|((identity, key), &(version, revision))| identity.id != *key || (identity.version, identity.revision) != (version, revision)) {
            return Err(storage("native and vector merge identities disagree"));
        }
        Ok(())
    }

    pub(in crate::record) async fn merge_frozen(
        path: &Path, config: &RecordConfig, inputs: &[Arc<Self>; 2], limit: u64,
    ) -> Result<(Arc<Self>, Vec<(usize, usize)>), RecordError> {
        let mut sources = Vec::new();
        for input in inputs {
            let data = input.data.lock().await;
            if data.write_state != WriteState::Sealed || data.writer.is_some() || data.index.settings().sort_by_field.is_some() {
                return Err(RecordError::Busy);
            }
            let snapshot = input.published.read().map_err(|_| RecordError::RecoveryRequired)?
                .clone().ok_or_else(|| storage("sealed lexical merge source has no snapshot"))?;
            if !snapshot.overlay.is_empty() {
                return Err(RecordError::Busy);
            }
            sources.push((data.index.clone(), snapshot));
        }
        let io = crate::resources::io_scope(crate::resources::Lane::Background)
            .journal_io().await.map_err(|_| RecordError::Busy)?;
        io.run_blocking(|| {
            let mut segments = Vec::new();
            let mut source_rows = Vec::new();
            let mut source_ordinals = Vec::new();
            let mut identities = Vec::new();
            for (source, (index, snapshot)) in sources.iter().enumerate() {
                let mut native = index.searchable_segments().map_err(storage)?;
                for (segment, reader) in snapshot.searcher.segment_readers().iter().enumerate() {
                    let position = native.iter().position(|item| item.id() == reader.segment_id())
                        .ok_or_else(|| storage("sealed native index changed its segment set"))?;
                    segments.push(native.swap_remove(position));
                    let column = reader.fast_fields().u64("identity").map_err(storage)?;
                    for doc in 0..reader.max_doc() {
                        let ordinal = snapshot.addresses[segment][doc as usize];
                        let raw = column.first(doc).and_then(|n| u32::try_from(n).ok())
                            .ok_or_else(|| storage("missing sealed source ordinal"))?;
                        source_rows.push((source, ordinal));
                        source_ordinals.push(raw);
                        identities.push(snapshot.identities[ordinal].clone());
                    }
                }
                if !native.is_empty() {
                    return Err(storage("unexpected segment outside the sealed searcher"));
                }
            }
            if source_rows.is_empty() { return Err(RecordError::Busy); }
            let manifest = Manifest {
                format: FORMAT,
                engine: ENGINE.into(),
                cut: sources.iter().map(|(_, snapshot)| snapshot.cut).max_by_key(|cut| cut.sequence)
                    .ok_or_else(|| storage("native merge source cut missing"))?,
                fields: sources[0].1.names.as_ref().clone(),
                identities,
                source_ordinals: Some(source_ordinals),
            };
            std::fs::create_dir(path).map_err(storage)?;
            let directory = super::super::directory::BudgetDirectory::persistent(path, limit, 65536, 0)?;
            let filters = vec![None; segments.len()];
            // Default unsorted Tantivy 0.27 stacks supplied segments and their
            // alive physical rows. The output fast fields are checked below.
            let output = tantivy::indexer::merge_filtered_segments(
                &segments, sources[0].0.settings().clone(), filters, directory.clone(),
            ).map_err(storage)?;
            drop(output);
            let bytes = serde_json::to_vec(&(
                manifest, (&config.index, &config.schema, crate::tokenizer::standard::identity(config.index.tokenizer)),
            )).map_err(storage)?;
            if bytes.len() as u64 > config.max_journal_bytes { return Err(RecordError::Busy); }
            directory.atomic_write(Path::new("record-native.json"), &bytes).map_err(storage)?;
            directory.sync_directory().map_err(storage)?;
            let merged = Self::open(path, config)?;
            let published = merged.published.read().map_err(|_| RecordError::RecoveryRequired)?;
            let snapshot = published.as_ref().ok_or_else(|| storage("merged native snapshot missing"))?;
            for (row, &(source, ordinal)) in source_rows.iter().enumerate() {
                let original = &sources[source].1;
                if snapshot.identities[row] != original.identities[ordinal]
                    || snapshot.lengths_for(row) != original.lengths_for(ordinal) {
                    return Err(storage("native merge changed row identity or field lengths"));
                }
            }
            drop(published);
            Ok((merged, source_rows))
        })
    }
}
