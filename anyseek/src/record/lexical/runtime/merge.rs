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
            let mut manifest = Manifest {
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
            // Verify Tantivy preserved the physical source order, then replace
            // just the two kinds of numeric fast field. The durable runtime
            // keeps the legacy dense identity column and on-disk manifest.
            let reader: IndexReader = output.reader_builder().reload_policy(ReloadPolicy::Manual).try_into().map_err(storage)?;
            let stacked = capture(reader.searcher(), &manifest, None)?;
            for (row, &(source, ordinal)) in source_rows.iter().enumerate() {
                if stacked.lengths_for(row) != sources[source].1.lengths_for(ordinal) {
                    return Err(storage("native merge changed source field lengths"));
                }
            }
            let lengths = stacked.lengths.clone();
            drop(stacked);
            drop(reader);
            write_dense_ordinals(&output, &lengths, &manifest.fields)?;
            drop(output);
            manifest.source_ordinals = None;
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

fn write_dense_ordinals(index: &NativeIndex, row_lengths: &[Vec<u64>], fields: &[String]) -> Result<(), RecordError> {
    let schema = index.schema();
    let identity = schema.get_field("identity").map_err(storage)?;
    let lengths = (0..fields.len()).map(|i| schema.get_field(&format!("length_{i}")).map_err(storage))
        .collect::<Result<Vec<_>, _>>()?;
    let mut writer = tantivy::fastfield::FastFieldsWriter::from_schema_and_tokenizer_manager(
        &schema, index.tokenizers().clone(),
    ).map_err(storage)?;
    for (row, values) in row_lengths.iter().enumerate() {
        let mut document = TantivyDocument::default();
        document.add_u64(identity, row as u64);
        for (&field, &value) in lengths.iter().zip(values) {
            document.add_u64(field, value);
        }
        writer.add_document(&document).map_err(storage)?;
    }
    let [segment]: [tantivy::Segment; 1] = index.searchable_segments().map_err(storage)?.try_into()
        .map_err(|_| storage("native merge must emit exactly one segment"))?;
    let component = tantivy::index::SegmentComponent::FastFields;
    index.directory().delete(&segment.relative_path(component.clone())).map_err(storage)?;
    let mut file = segment.open_write(component).map_err(storage)?;
    writer.serialize(&mut file, None).map_err(storage)?;
    tantivy::directory::TerminatingWrite::terminate(file).map_err(storage)
}
