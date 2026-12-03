//! Read bounded group heads and their canonical rows at one authority cut.
use super::*;
use state_values::{CurrentRow, RecordSource};
use std::{collections::BTreeSet, time::Duration};

pub(crate) const MAX_GROUPS: usize = 16;
const MAX_MEMBERS: usize = 128;
const MAX_BYTES: usize = 8 * 1024 * 1024;

/// Read publication groups within one already authorized collection.
#[derive(Debug, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct GroupRead {
    /// One to sixteen distinct group IDs, returned in the requested order.
    pub group_ids: Vec<String>,
    /// Stored document fields to return. An empty list selects all stored fields.
    #[serde(default)]
    pub fields: Vec<String>,
}

/// Group heads and members from a single collection cut.
#[derive(Debug, Serialize)]
pub struct GroupReadResult {
    /// Durable Record sequence of the read cut.
    pub visible_seq: u64,
    /// UTC milliseconds used to decide member visibility for all groups.
    pub evaluation_time_ms: u64,
    /// Groups in request order, including missing and empty groups.
    pub groups: Vec<GroupSnapshot>,
}

/// One requested group at the common read cut.
#[derive(Debug, Serialize)]
pub struct GroupSnapshot {
    /// The requested group ID.
    pub group_id: String,
    /// `None` for a missing group. A retained empty head has a version.
    pub group_version: Option<u64>,
    /// Visible canonical members in ascending record ID order.
    pub records: Vec<QueryRecord>,
}

struct CapturedGroup {
    snapshot: GroupSnapshot,
    members: Vec<(String, RecordSource)>,
}

fn check_deadline(deadline: tokio::time::Instant) -> Result<(), RecordError> {
    if tokio::time::Instant::now() >= deadline {
        return Err(RecordError::Busy);
    }
    Ok(())
}

impl RecordPartition {
    /// Read complete, bounded group snapshots from one durable authority cut.
    /// Any budget or storage error rejects the entire read.
    pub async fn read_groups(
        &self,
        request: GroupRead,
        deadline: tokio::time::Instant,
    ) -> Result<GroupReadResult, RecordError> {
        tokio::time::timeout_at(deadline, async {
            let (result, permit) = self.read_groups_with_output(request, deadline).await?;
            permit.deliver_after_publication(|| result).await
        })
        .await
        .map_err(|_| RecordError::Busy)?
    }

    pub(crate) async fn read_groups_with_output(
        &self,
        request: GroupRead,
        deadline: tokio::time::Instant,
    ) -> Result<(GroupReadResult, DataOutputPermit), RecordError> {
        check_deadline(deadline)?;
        let valid_ids = (1..=MAX_GROUPS).contains(&request.group_ids.len())
            && request
                .group_ids
                .iter()
                .all(|id| !id.is_empty() && id.len() <= 256)
            && request.group_ids.iter().collect::<BTreeSet<_>>().len() == request.group_ids.len();
        if !valid_ids || request.fields.len() > 128 || request.fields.iter().any(|f| f.len() > 256)
        {
            return Err(RecordError::Rejected("invalid group read selection".into()));
        }
        let admission = self
            .admission
            .clone()
            .try_acquire_owned()
            .map_err(|_| RecordError::Busy)?;
        let mut inner = tokio::time::timeout_at(deadline, self.inner.lock())
            .await
            .map_err(|_| RecordError::Busy)?;
        #[cfg(test)]
        let root = inner.journal.root().to_owned();
        let evaluation = inner.observe_time()?;
        let observed_at = tokio::time::Instant::now();
        let seq = inner.state.seq;
        let owner = inner.journal.owner_guard();
        let fields: Vec<_> = inner
            .config
            .schema
            .iter()
            .filter(|field| {
                field.store && (request.fields.is_empty() || request.fields.contains(&field.field))
            })
            .map(|field| field.field.clone())
            .collect();
        let mut time = output::ReadTimeFence {
            clock: inner.clock.clone(),
            observed: inner.observed_time.clone(),
            certified_floor: inner.state.time_watermark_ms,
            deadline: Some(deadline),
            expires: None,
            monotonic_expiry: None,
        };
        let output = self
            .output_permit()?
            .with_publication_wait(Arc::downgrade(&self.inner));
        let mut identities =
            crate::storage::build_budget::reserve_memory(0).map_err(memory_error)?;
        let mut captured = Vec::with_capacity(request.group_ids.len());
        let mut count = 0;
        for group_id in request.group_ids {
            let head = inner
                .state
                .groups
                .as_ref()
                .and_then(|groups| groups.heads.get(&group_id));
            let mut members = Vec::new();
            if let Some(head) = head {
                count += head.members.len();
                if count > MAX_MEMBERS {
                    return Err(RecordError::Rejected(
                        "group read member budget exceeded".into(),
                    ));
                }
                members.reserve(head.members.len());
                for id in &head.members {
                    let bytes = id.len() as u64;
                    if bytes > MAX_BYTES as u64 - identities.bytes() {
                        return Err(RecordError::Rejected(
                            "group read identity budget exceeded".into(),
                        ));
                    }
                    identities.grow(bytes).map_err(memory_error)?;
                    let source = inner
                        .state
                        .records
                        .source(id)?
                        .ok_or_else(|| storage("missing authoritative group member source"))?;
                    members.push((id.clone(), source));
                }
            }
            let snapshot = GroupSnapshot {
                group_id,
                group_version: head.map(|head| head.version),
                records: Vec::new(),
            };
            captured.push(CapturedGroup { snapshot, members });
        }
        drop(inner);
        #[cfg(test)]
        query::pause(&root, ".test-group-read-captured").await?;

        crate::resources::spawn_blocking(move || {
            let (_owner, _admission, _identities) = (owner, admission, identities);
            let mut bytes = 0;
            let mut groups = Vec::with_capacity(captured.len());
            for CapturedGroup {
                mut snapshot,
                members,
            } in captured
            {
                for (id, source) in members {
                    check_deadline(deadline)?;
                    let row = source
                        .find(&id)?
                        .ok_or_else(|| storage("missing authoritative group member"))?;
                    if !row.visible(evaluation) {
                        if !row.live() && row.expired_at_ms().is_none() {
                            return Err(storage("group head selected a non-expiry tombstone"));
                        }
                        continue;
                    }
                    let row_bytes = row.account(&id)?.bytes;
                    if row_bytes > MAX_BYTES - bytes {
                        return Err(RecordError::Rejected(
                            "group read byte budget exceeded".into(),
                        ));
                    }
                    bytes += row_bytes;
                    if let Some(expires) = row.temporal().expire_at_ms {
                        time.expires = Some(
                            time.expires
                                .map_or(expires, |earliest| earliest.min(expires)),
                        );
                    }
                    let record = match row {
                        CurrentRow::Recent(record) => QueryRecord::copy(&record, Some(&fields))?,
                        CurrentRow::Sealed(row) => state_rows::decode(&id, row, |record| {
                            QueryRecord::copy(&record, Some(&fields))
                        })?,
                    };
                    snapshot.records.push(record);
                }
                groups.push(snapshot);
            }
            let result = GroupReadResult {
                visible_seq: seq,
                evaluation_time_ms: evaluation,
                groups,
            };
            if checkpoint_codec::json_length(&result)? > MAX_BYTES {
                return Err(RecordError::Rejected(
                    "group read response budget exceeded".into(),
                ));
            }
            time.monotonic_expiry = time.expires.and_then(|expiry| {
                observed_at.checked_add(Duration::from_millis(expiry.saturating_sub(evaluation)))
            });
            time.check()?;
            Ok((result, output.with_time_fence(time)))
        })
        .await
        .map_err(storage)?
    }
}
