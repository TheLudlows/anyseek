use super::*;
use crate::record::lexical::runtime_query::{
    MAX_OVERLAY_BYTES, MAX_OVERLAY_ROWS, PinnedCorpus, WalTail,
};

/// The selected record directory and committed rows at the query cut.
pub(super) struct FixedLexical {
    pub(super) corpus: PinnedCorpus,
    pub(super) statistics: RecordStatistics,
    base: Option<Arc<state_rows::Base>>,
    suffix: Vec<state_memory::Shared<Record>>,
    output: DataOutputPermit,
    _memory: crate::resources::MemoryReservation,
}

impl FixedLexical {
    pub(super) async fn capture(
        partition: &RecordPartition,
        inner: &Inner,
        handle: &Handle,
        query: &RecordQuery,
        time_filters: &[FacetFilter],
    ) -> Result<Option<Self>, RecordError> {
        use std::sync::atomic::Ordering::Acquire;
        let cut = inner.state.seq;
        let records = &inner.state.records;
        // Select local indexes and ordering over captured identities and scores.
        if !matches!(query.mode, SearchMode::Lexical)
            || inner.remote.is_some()
            || inner.archive.is_some()
            || records.live_ttl_count() != 0
            || query.sort.iter().any(|sort| !matches!(sort.field.as_str(), "_id" | "_score"))
        {
            return Ok(None);
        }
        let base = records.sealed_base();
        let segment_count = handle.index.read().await.segments.len();
        let index_seq = match (base, &inner.anchor, inner.index.frozen_through()) {
            (Some(base), Some(anchor), Some(sequence)) => {
                let certified = anchor.checkpoint_state()?;
                if certified.seq > sequence
                    || !certified.records.sealed_base().is_some_and(|owner| Arc::ptr_eq(owner, base))
                {
                    return Ok(None);
                }
                sequence
            }
            // The initial mutable segment can be reconstructed entirely from
            // committed records. After rotation, the frozen prefix is retained.
            (None, _, Some(sequence)) => sequence,
            (None, _, None) if segment_count == 1 => 0,
            _ => return Ok(None),
        };
        let caught_up = partition.indexes.lexical.load(Acquire) == cut
            && partition.indexes.vector.load(Acquire) == cut;
        if index_seq > cut || (!caught_up && index_seq == cut) {
            return Ok(None);
        }
        let (suffix, memory) = {
            let recent = records.recent_rows()?;
            if recent.len() > MAX_OVERLAY_ROWS {
                return Ok(None);
            }
            let bytes = recent.values().try_fold(0usize, |bytes, row| {
                bytes.checked_add(row.wire_bytes()).filter(|bytes| *bytes <= MAX_OVERLAY_BYTES)
            });
            let Some(bytes) = bytes else {
                return Ok(None);
            };
            let copies = if caught_up { 1 } else { 2 };
            let buffers = recent.len() * size_of::<state_memory::Shared<Record>>() * copies;
            let memory = build_budget::admit_memory(
                (bytes + buffers) as u64,
                crate::resources::Scope::current().as_ref(),
            )?;
            (recent.values().cloned().collect(), memory)
        };
        let tail = if caught_up {
            None
        } else {
            Some(WalTail::capture(
                inner,
                index_seq,
                segment_count,
                query.filters.clone(),
                time_filters.to_vec(),
                None,
            )?)
        };
        let filters: Vec<_> = query.filters.iter().chain(time_filters).cloned().collect();
        let corpus = PinnedCorpus::capture(
            &handle.index,
            lexical::Cut {
                sequence: cut,
                evaluation_time_ms: inner.evaluation_time_ms,
            },
            Some((&filters, None)),
            tail,
            true,
            false,
        )
        .await?;
        if corpus.live_count() != Some(inner.locations.len()) {
            return Err(RecordError::Busy);
        }
        Ok(Some(Self {
            corpus,
            statistics: inner.statistics()?,
            base: base.cloned(),
            suffix,
            output: partition
                .output_permit()?
                .with_publication_wait(Arc::downgrade(&partition.inner)),
            _memory: memory,
        }))
    }

    pub(super) fn source(&self, id: &str) -> Result<state_values::RecordSource, RecordError> {
        state_values::RecordSource::pinned(self.base.as_ref(), &self.suffix, id)
    }

    pub(super) async fn deliver(
        self,
        partition: &RecordPartition,
        result: RecordSearch,
    ) -> Result<RecordSearch, RecordError> {
        self.output
            .deliver_after_publication(|| {
                if partition.indexes.error().is_some() {
                    return Err(RecordError::RecoveryRequired);
                }
                Ok(result)
            })
            .await?
    }
}
