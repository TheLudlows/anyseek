use super::*;
use crate::record::lexical::runtime_query::{MAX_OVERLAY_ROWS, PinnedCorpus, WalTail};

/// The selected record directory and committed rows at the query cut.
pub(super) struct FixedQuery {
    pub(super) corpus: PinnedCorpus,
    pub(super) statistics: RecordStatistics,
    records: state_values::RecordSnapshot,
    output: DataOutputPermit,
    expiry: Option<Expiry>,
}

struct Expiry {
    clock: Arc<dyn temporal::Clock>,
    observed: temporal::ObservedTime,
    certified_floor: u64,
    observed_at: tokio::time::Instant,
}

impl FixedQuery {
    pub(super) async fn capture(
        partition: &RecordPartition,
        inner: &Inner,
        handle: &Handle,
        query: &RecordQuery,
        time_filters: &[FacetFilter],
        observed_at: tokio::time::Instant,
    ) -> Result<Option<Self>, RecordError> {
        let cut = inner.state.seq;
        let records = &inner.state.records;
        // Select local indexes with a bounded committed suffix.
        if inner.remote.is_some() || inner.archive.is_some() {
            return Ok(None);
        }
        let base = records.sealed_base();
        let segment_count = handle.index.read().await.segments.len();
        let frozen = inner.index.frozen_through();
        // A cold rebuild can place more than one tail's worth of indexed
        // ordinals in the initial segment. The aligned mutable read path is
        // bounded until the first rotation publishes a frozen prefix.
        if frozen.is_none() && inner.ordinals.len() > MAX_OVERLAY_ROWS {
            return Ok(None);
        }
        let index_seq = match (base, &inner.anchor, frozen) {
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
        let caught_up = partition.indexes.caught_up(cut);
        if index_seq > cut || (!caught_up && index_seq == cut) {
            return Ok(None);
        }
        let expiry = (records.live_ttl_count() != 0).then(|| Expiry {
            clock: inner.clock.clone(),
            observed: inner.observed_time.clone(),
            certified_floor: inner.state.time_watermark_ms,
            observed_at,
        });
        let tail = if caught_up {
            None
        } else {
            let Some(tail) = WalTail::capture_ordinary(
                inner,
                index_seq,
                segment_count,
                query.filters.clone(),
                time_filters.to_vec(),
            )? else { return Ok(None) };
            Some(tail)
        };
        let records = records.snapshot()?;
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
            caught_up && !matches!(query.mode, SearchMode::Lexical),
        )
        .await?;
        if corpus.live_count() != Some(inner.locations.len()) {
            return Err(RecordError::Busy);
        }
        Ok(Some(Self {
            corpus,
            statistics: inner.statistics()?,
            records,
            output: partition
                .output_permit()?
                .with_publication_wait(Arc::downgrade(&partition.inner)),
            expiry,
        }))
    }

    pub(super) fn source(&self, id: &str) -> Result<state_values::RecordSource, RecordError> {
        self.records.source(id)
    }

    pub(super) async fn deliver(
        self,
        partition: &RecordPartition,
        mut result: RecordSearch,
    ) -> Result<(RecordSearch, Option<output::ReadTimeFence>), RecordError> {
        self.output
            .deliver_after_publication(|| {
                if partition.indexes.error().is_some() {
                    return Err(RecordError::RecoveryRequired);
                }
                let fence = self.expiry.map(|expiry| expiry.revalidate(&mut result))
                    .transpose()?.flatten();
                Ok((result, fence))
            })
            .await?
    }
}

impl Expiry {
    fn revalidate(self, result: &mut RecordSearch) -> Result<Option<output::ReadTimeFence>, RecordError> {
        if !result.hits.iter().any(|hit| hit.record.temporal.expire_at_ms.is_some()) {
            return Ok(None);
        }
        let evaluation = self.observed.advance(temporal::checked_time(self.clock.as_ref(), self.certified_floor)?);
        let now = tokio::time::Instant::now();
        let at_cut = result.statistics.evaluation_time_ms;
        let monotonic = |expiry: u64| self.observed_at.checked_add(
            std::time::Duration::from_millis(expiry.saturating_sub(at_cut)),
        );
        let mut earliest = None;
        result.hits.retain(|hit| {
            let Some(expiry) = hit.record.temporal.expire_at_ms else { return true };
            if evaluation >= expiry || monotonic(expiry).is_some_and(|deadline| now >= deadline) {
                return false;
            }
            earliest = Some(earliest.map_or(expiry, |old: u64| old.min(expiry)));
            true
        });
        result.evaluation_time_ms = evaluation;
        Ok(earliest.map(|expiry| output::ReadTimeFence {
            monotonic_expiry: monotonic(expiry),
            clock: self.clock,
            observed: self.observed,
            certified_floor: self.certified_floor,
            deadline: None,
            expires: Some(expiry),
        }))
    }
}
