//! Data hiding barrier independent of a fixed read view and catalog authority.
use super::RecordError;
use std::sync::{Arc, RwLock, Weak};

pub(super) enum PendingPoint {
    Independent,
    // The owned group writer drops the only sender after publishing or fencing.
    Group(tokio::sync::watch::Receiver<()>),
}

#[derive(Default)]
pub(super) struct OutputState {
    pub revision: u64,
    pub fenced: bool,
    // Record decisions and derived topology installs both invalidate pinned query statistics.
    pub(super) query_generation: u64,
    pub(super) point: Option<super::point::PointView>,
    pub(super) point_pending: Option<PendingPoint>,
}
impl OutputState {
    pub(super) fn invalidate_readback(&mut self) {
        self.query_generation = self.query_generation.saturating_add(1);
    }
    pub(super) fn begin_rotation(&mut self) -> bool {
        self.invalidate_readback();
        std::mem::replace(&mut self.fenced, true)
    }

    pub(super) fn healthy_revision(&self) -> Result<u64, RecordError> {
        if self.fenced { Err(RecordError::RecoveryRequired) } else { Ok(self.revision) }
    }
}
#[derive(Clone)]
struct OutputFence {
    state: Arc<RwLock<OutputState>>,
    revision: u64,
    point: bool,
    indexes: Option<Arc<super::index_consumers::Cursors>>,
}

/// A bounded response may use an old complete read view, but may not cross a
/// failed authority publication boundary. Combine with authorization at handoff.
#[derive(Clone)]
pub struct DataOutputPermit {
    states: Vec<OutputFence>,
    // Only transport permits opt into waiting. Internal callers already holding
    // Inner must continue using synchronous deliver. Weak owners preserve the
    // rule that a saved response cannot keep a retired partition alive.
    publications: Vec<Weak<tokio::sync::Mutex<super::Inner>>>,
    single_publication: Option<Weak<tokio::sync::Mutex<super::Inner>>>,
    residency: Vec<crate::resources::residency::Pin>,
    time_fences: Vec<ReadTimeFence>,
}

#[derive(Clone)]
pub(crate) struct ReadTimeFence {
    pub(super) clock: Arc<dyn super::temporal::Clock>,
    pub(super) observed: super::temporal::ObservedTime,
    pub(super) certified_floor: u64,
    pub(super) deadline: Option<tokio::time::Instant>,
    pub(super) expires: Option<u64>,
    pub(super) monotonic_expiry: Option<tokio::time::Instant>,
}

impl ReadTimeFence {
    pub(super) fn check(&self) -> Result<(), RecordError> {
        let now = tokio::time::Instant::now();
        if self.deadline.is_some_and(|deadline| now >= deadline)
            || self.monotonic_expiry.is_some_and(|expiry| now >= expiry)
        {
            return Err(RecordError::Busy);
        }
        if let Some(expiry) = self.expires {
            if self.observed.get() >= expiry {
                return Err(RecordError::Busy);
            }
            let time = super::temporal::checked_time(self.clock.as_ref(), self.certified_floor)?;
            if self.observed.advance(time) >= expiry {
                return Err(RecordError::Busy);
            }
        }
        Ok(())
    }
}
impl DataOutputPermit {
    pub(super) fn new(state: Arc<RwLock<OutputState>>, revision: u64) -> Self {
        Self {
            states: vec![OutputFence { state, revision, point: false, indexes: None }],
            publications: Vec::new(),
            single_publication: None,
            residency: Vec::new(),
            time_fences: Vec::new(),
        }
    }
    /// Combine already captured views for bounded collection listings. This
    /// aggregates output barriers, not data snapshots or cross-collection writes.
    pub fn combine(permits: Vec<Self>) -> Self {
        let mut states = std::collections::BTreeMap::new();
        let mut publications = std::collections::BTreeMap::new();
        let mut residency = Vec::new();
        let mut time_fences = Vec::new();
        for permit in permits {
            residency.extend(permit.residency);
            time_fences.extend(permit.time_fences);
            for owner in permit.publications.into_iter().chain(permit.single_publication) {
                publications.insert(owner.as_ptr() as usize, owner);
            }
            for fence in permit.states {
                states.entry(Arc::as_ptr(&fence.state) as usize)
                    .and_modify(|entry: &mut OutputFence| {
                        entry.revision = entry.revision.min(fence.revision);
                        entry.point |= fence.point;
                        if entry.indexes.is_none() {
                            entry.indexes.clone_from(&fence.indexes);
                        }
                    })
                    .or_insert(fence);
            }
        }
        Self {
            states: states.into_values().collect(),
            publications: publications.into_values().collect(),
            single_publication: None,
            residency,
            time_fences,
        }
    }

    pub(super) fn with_publication_wait(mut self, owner: Weak<tokio::sync::Mutex<super::Inner>>) -> Self {
        self.single_publication = Some(owner);
        self.states[0].point = true;
        self
    }

    pub(super) fn with_query_index_health(mut self, partition: &super::RecordPartition) -> Self {
        self.states[0].indexes = Some(partition.indexes.clone());
        self
    }

    pub(crate) fn with_residency(mut self, pin: crate::resources::residency::Pin) -> Self {
        self.residency.push(pin);
        self
    }

    pub(crate) fn with_time_fence(mut self, time: ReadTimeFence) -> Self {
        self.time_fences.push(time);
        self
    }

    /// Receipt and progress responses keep residency without adding a new
    /// publication fence to their existing contracts.
    pub(crate) fn residency_only(pin: crate::resources::residency::Pin) -> Self {
        Self { states: Vec::new(), publications: Vec::new(), single_publication: None, residency: vec![pin], time_fences: Vec::new() }
    }
    /// Wait for an in-progress publication before checking the unchanged failure
    /// barrier and handing off. No lock is retained after the synchronous callback.
    /// Do not call from inside a partition operation or reenter it in the callback.
    pub async fn deliver_after_publication<T>(&self, handoff: impl FnOnce() -> T) -> Result<T, RecordError> {
        if let Some(owner) = &self.single_publication {
            // A fixed view may hand off before a writer starts publication.
            // Run the health and owner fence at every handoff.
            let mut handoff = Some(handoff);
            return match self.deliver(|| handoff.take().unwrap()()) {
                Err(RecordError::RecoveryRequired) => {
                    let owner = owner.upgrade().ok_or(RecordError::RecoveryRequired)?;
                    let _publication = owner.lock_owned().await;
                    self.deliver(handoff.take().unwrap())
                }
                result => result,
            };
        }
        let mut guards = Vec::with_capacity(self.publications.len());
        for owner in &self.publications {
            let owner = owner.upgrade().ok_or(RecordError::RecoveryRequired)?;
            guards.push(owner.lock_owned().await);
        }
        self.deliver(handoff)
    }
    /// Attempt transport handoff while the caller holds a Catalog pin.
    /// A busy publication returns without waiting or handing off.
    pub(crate) fn try_deliver_after_publication<T>(&self, handoff: impl FnOnce() -> T) -> Result<Option<T>, RecordError> {
        let mut guards = Vec::with_capacity(self.publications.len() + usize::from(self.single_publication.is_some()));
        for owner in self.publications.iter().chain(&self.single_publication) {
            let owner = owner.upgrade().ok_or(RecordError::RecoveryRequired)?;
            let Ok(guard) = owner.try_lock_owned() else { return Ok(None); };
            guards.push(guard);
        }
        self.deliver(handoff).map(Some)
    }

    /// Check and hand off without an intervening await. The callback must not
    /// reenter the engine or acquire an earlier catalog/partition lock.
    pub fn deliver<T>(&self, handoff: impl FnOnce() -> T) -> Result<T, RecordError> {
        let guards = self
            .states
            .iter()
            .map(|fence| fence.state.read().map_err(|_| RecordError::RecoveryRequired))
            .collect::<Result<Vec<_>, _>>()?;
        for (guard, fence) in guards.iter().zip(&self.states) {
            if guard.fenced || (fence.point && guard.point_pending.is_some()) || guard.revision != fence.revision {
                return Err(RecordError::RecoveryRequired);
            }
        }
        for fence in &self.time_fences { fence.check()?; }
        // Hold the consumer health read locks through the frame handoff.
        // A background failure publishes under the matching write lock.
        let _health = self.states.iter().filter_map(|fence| fence.indexes.as_ref())
            .map(|indexes| indexes.pin_health()).collect::<Result<Vec<_>, _>>()?;
        Ok(handoff())
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::record::{tests::{config, write}, ExpectedVersion, RecordPartition};
    use std::time::Duration;

    #[tokio::test]
    async fn transport_output_waits_for_publication_and_cancellation_does_not_cancel_writer() {
        let directory = tempfile::tempdir().unwrap();
        let root = directory.path().join("records");
        let p = RecordPartition::create(&root, config()).await.unwrap();
        let output = p.output_permit_after_publication().await.unwrap();
        let pause = root.join(".test-lexical-consumer-pause");
        std::fs::write(&pause, b"pause").unwrap();
        let owner = p.clone();
        let writer = tokio::spawn(async move {
            owner.write_batch(&[
                write("a", "a", "alpha", ExpectedVersion::Absent),
                write("b", "b", "alpha", ExpectedVersion::Absent),
            ]).await
        });
        tokio::time::timeout(Duration::from_secs(5), async {
            while !root.join(".test-lexical-consumer-started").exists() {
                tokio::task::yield_now().await;
            }
        }).await.unwrap();
        // Reproduce the original fast-failure path while a healthy writer owns
        // publication. Neither capture nor delivery may expose data in this gap.
        assert!(matches!(p.output_permit(), Err(RecordError::RecoveryRequired)));
        assert_eq!(output.deliver(|| ()), Err(RecordError::RecoveryRequired));
        assert!(tokio::time::timeout(Duration::from_millis(20), p.output_permit_after_publication()).await.is_err());
        assert!(tokio::time::timeout(Duration::from_millis(20), output.deliver_after_publication(|| panic!("partial publication escaped"))).await.is_err());
        assert!(!writer.is_finished());
        std::fs::remove_file(pause).unwrap();
        assert!(writer.await.unwrap().unwrap().stop.is_none());
        let current = p.output_permit_after_publication().await.unwrap();
        let combined = DataOutputPermit::combine(vec![output, current]);
        assert_eq!(combined.deliver_after_publication(|| 7).await, Ok(7));
        assert_eq!(p.committed_progress().await.committed_seq, Some(2));
        p.finish_service_shutdown().await.unwrap();
        drop(p);
        assert_eq!(combined.deliver_after_publication(|| ()).await, Err(RecordError::RecoveryRequired));
    }

    #[tokio::test]
    async fn transport_output_rejects_failed_publication_and_old_permit_after_recovery() {
        let directory = tempfile::tempdir().unwrap();
        let root = directory.path().join("records");
        let p = RecordPartition::create(&root, config()).await.unwrap();
        let output = p.output_permit_after_publication().await.unwrap();
        std::fs::write(root.join(".test-lexical-consumer-fail"), b"fail").unwrap();
        let writes = [write("a", "a", "alpha", ExpectedVersion::Absent),
            write("b", "b", "alpha", ExpectedVersion::Absent)];
        assert!(matches!(p.write_batch(&writes).await.unwrap().stop, Some(RecordError::DurablePending(2))));
        assert!(matches!(p.output_permit_after_publication().await, Err(RecordError::RecoveryRequired)));
        assert_eq!(output.deliver_after_publication(|| ()).await, Err(RecordError::RecoveryRequired));
        p.finish_service_shutdown().await.unwrap();
        drop(p);
        std::fs::remove_file(root.join(".test-lexical-consumer-fail")).unwrap();
        let recovered = RecordPartition::open(&root, config().max_journal_bytes).await.unwrap();
        assert!(recovered.write_batch(&writes).await.unwrap().stop.is_none());
        assert_eq!(recovered.committed_progress().await.committed_seq, Some(2));
        assert_eq!(recovered.search("alpha".into(), None, crate::search::SearchMode::Lexical, vec![], 10).await.unwrap().hits.len(), 2);
        assert_eq!(output.deliver_after_publication(|| ()).await, Err(RecordError::RecoveryRequired));
        recovered.output_permit_after_publication().await.unwrap().deliver_after_publication(|| ()).await.unwrap();
        recovered.finish_service_shutdown().await.unwrap();
    }
}

impl super::RecordPartition {
    pub(crate) async fn query_output_permit_after_publication(&self) -> Result<DataOutputPermit, RecordError> {
        Ok(self.output_permit_after_publication().await?.with_query_index_health(self))
    }

    /// Capture a transport barrier after the current publication completes.
    /// A failed publication still rejects capture and all subsequent handoffs.
    pub async fn output_permit_after_publication(&self) -> Result<DataOutputPermit, RecordError> {
        let _inner = self.inner.lock().await;
        let mut permit = self.output_permit()?;
        permit.publications.push(Arc::downgrade(&self.inner));
        Ok(permit)
    }
}
