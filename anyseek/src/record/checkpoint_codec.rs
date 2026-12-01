//! Stream the existing checkpoint representation without cloning State or
//! allocating a complete JSON buffer merely to count or authenticate it.
use super::*;
use sha2::{Digest, Sha256};
use std::io::{self, Write};

#[derive(Serialize)]
enum BorrowedEntry<'a, S: ?Sized> {
    #[serde(rename = "RecordCheckpointV19")]
    Checkpoint {
        config: &'a RecordConfig,
        state: &'a S,
    },
}

pub(super) fn length(config: &RecordConfig, state: &State) -> Result<usize, RecordError> {
    // Shared immutable payloads were measured when admitted. Only serialize the
    // small envelope and metadata; counting a checkpoint must not traverse all
    // documents and retained request bodies under the foreground Record guard.
    let state_length = super::state_proof::length(state)?;
    json_length(&BorrowedEntry::Checkpoint { config, state: &() })?
        .checked_sub(4)
        .and_then(|n| n.checked_add(state_length))
        .ok_or_else(|| storage("checkpoint length overflow"))
}

/// Independent test oracle: walk every value, without cached wire lengths or
/// a cloned/deserialized State merely to count bytes. Production uses length().
#[cfg(test)]
pub(super) fn full_length(config:&RecordConfig,state:&State)->Result<usize,RecordError> {
    json_length(&BorrowedEntry::Checkpoint {config,state})
}

#[cfg(test)]
pub(super) async fn assert_full_length(config: &RecordConfig, state: &State, expected: usize) -> Result<(), RecordError> {
    // Sealed state gives the test oracle file reads that ordinary publication
    // does not perform. Give them one independent file transaction.
    let actual = if state.records.has_sealed_base() {
        crate::resources::file_transaction(|| full_length(config, state))
            .await
            .map_err(|_| RecordError::Busy)??
    } else {
        full_length(config, state)?
    };
    assert_eq!(expected, actual);
    Ok(())
}

/// Attempt-local encoding evidence. The borrow prevents changing this State
/// while the evidence is reused; no seq-keyed or cross-publication cache exists.
pub(super) struct StateEncoding<'a> {
    state: &'a State,
    length: usize,
    digest: [u8; 32],
}
impl<'a> StateEncoding<'a> {
    pub(super) fn new(state: &'a State) -> Result<Self, RecordError> {
        let (length, digest) = json_measure(state)?;
        Ok(Self { state, length, digest })
    }
    pub(super) async fn capture(state: &'a State) -> Result<Self, RecordError> {
        if !state.records.has_sealed_base() {
            return Self::new(state);
        }
        crate::resources::file_transaction(|| Self::new(state)).await.map_err(|_| RecordError::Busy)?
    }
    pub(super) async fn capture_background(state: &'a State) -> Result<Self, RecordError> {
        if let Some(scope) = crate::resources::Scope::current()
            && !scope.has_file_io_loan()
            && state.records.has_sealed_base()
        {
            let io = scope.journal_io().await.map_err(|_| RecordError::Busy)?;
            // Keep the same file permit and borrowed State while freeing
            // the index runtime to poll foreground work.
            return io.run_blocking(|| Self::new(state));
        }
        Self::new(state)
    }
    pub(super) fn state(&self) -> &'a State { self.state }
    pub(super) fn length(&self) -> usize { self.length }
    pub(super) fn digest(&self) -> [u8; 32] { self.digest }
    pub(super) fn checkpoint_length(&self, config: &RecordConfig) -> Result<usize, RecordError> {
        // Serialize the identical envelope with JSON null in the State position.
        // Replacing its four bytes preserves exact config escaping and framing.
        json_length(&BorrowedEntry::Checkpoint { config, state: &() })?
            .checked_sub(4).and_then(|n| n.checked_add(self.length))
            .ok_or_else(|| storage("checkpoint length overflow"))
    }
}
struct DigestCounter { length: usize, digest: Sha256 }
impl Write for DigestCounter {
    fn write(&mut self, bytes: &[u8]) -> io::Result<usize> {
        self.length = self.length.checked_add(bytes.len())
            .ok_or_else(|| io::Error::other("checkpoint length overflow"))?;
        self.digest.update(bytes);
        Ok(bytes.len())
    }
    fn flush(&mut self) -> io::Result<()> { Ok(()) }
}
/// One canonical serialization, no complete encoded buffer or cloned State.
fn json_measure(value: &impl Serialize) -> Result<(usize, [u8; 32]), RecordError> {
    let mut output = DigestCounter { length: 0, digest: Sha256::new() };
    serde_json::to_writer(&mut output, value).map_err(storage)?;
    Ok((output.length, output.digest.finalize().into()))
}

pub(super) fn json_length(value: &impl Serialize) -> Result<usize, RecordError> {
    struct Counter(usize);
    impl Write for Counter {
        fn write(&mut self, bytes: &[u8]) -> io::Result<usize> {
            self.0 = self
                .0
                .checked_add(bytes.len())
                .ok_or_else(|| io::Error::other("checkpoint length overflow"))?;
            Ok(bytes.len())
        }
        fn flush(&mut self) -> io::Result<()> {
            Ok(())
        }
    }
    let mut count = Counter(0);
    serde_json::to_writer(&mut count, value).map_err(storage)?;
    Ok(count.0)
}

/// Count only up to the persisted bound. This allocates no encoded buffer and
/// distinguishes exceeding the bound from an unrelated serialization failure.
pub(super) fn json_fits(value: &impl Serialize, limit: u64) -> Result<bool, RecordError> {
    struct Bounded { remaining:u64, exceeded:bool }
    impl Write for Bounded {
        fn write(&mut self, bytes:&[u8])->io::Result<usize> {
            let length=u64::try_from(bytes.len()).map_err(io::Error::other)?;
            if length>self.remaining {
                self.exceeded=true;
                return Err(io::Error::other("metadata byte limit reached"));
            }
            self.remaining-=length;
            Ok(bytes.len())
        }
        fn flush(&mut self)->io::Result<()> {Ok(())}
    }
    let mut counter=Bounded {remaining:limit,exceeded:false};
    match serde_json::to_writer(&mut counter,value) {
        Ok(())=>Ok(true),
        Err(_) if counter.exceeded=>Ok(false),
        Err(error)=>Err(storage(error)),
    }
}

pub(super) fn digest(config: &RecordConfig, state: &State) -> Result<[u8; 32], RecordError> {
    json_digest(&BorrowedEntry::Checkpoint { config, state })
}

pub(super) fn json_digest(value: &impl Serialize) -> Result<[u8; 32], RecordError> {
    struct Hasher(Sha256);
    impl Write for Hasher {
        fn write(&mut self, bytes: &[u8]) -> io::Result<usize> {
            self.0.update(bytes);
            Ok(bytes.len())
        }
        fn flush(&mut self) -> io::Result<()> {
            Ok(())
        }
    }
    let mut digest = Hasher(Sha256::new());
    serde_json::to_writer(&mut digest, value).map_err(storage)?;
    Ok(digest.0.finalize().into())
}

#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn measurement_uses_one_serialization_and_preserves_errors_and_overflow() {
        struct Counted<'a>(&'a std::cell::Cell<usize>);
        impl Serialize for Counted<'_> {
            fn serialize<S: serde::Serializer>(&self, serializer: S) -> Result<S::Ok, S::Error> {
                self.0.set(self.0.get() + 1);
                serializer.serialize_str("繁體 \\\"\n\0")
            }
        }
        let calls = std::cell::Cell::new(0);
        let value = Counted(&calls);
        let (length, digest) = json_measure(&value).unwrap();
        assert_eq!(calls.get(), 1, "length and SHA must share one serialization");
        let bytes = serde_json::to_vec(&value).unwrap();
        assert_eq!(length, bytes.len());
        assert_eq!(digest, <[u8; 32]>::from(Sha256::digest(&bytes)));
        struct Invalid;
        impl Serialize for Invalid {
            fn serialize<S: serde::Serializer>(&self, _: S) -> Result<S::Ok, S::Error> {
                Err(serde::ser::Error::custom("deliberate measurement error"))
            }
        }
        assert!(json_measure(&Invalid).is_err());
        let mut counter = DigestCounter { length: usize::MAX, digest: Sha256::new() };
        assert!(counter.write(b"x").is_err());
        assert_eq!(counter.length, usize::MAX);
    }
    #[test]
    fn encoding_is_bound_to_full_state_not_business_sequence() {
        let mut first = State::default();
        first.time_watermark_ms = 1;
        let mut second = State::default();
        second.time_watermark_ms = 2;
        let a = StateEncoding::new(&first).unwrap();
        let b = StateEncoding::new(&second).unwrap();
        assert_eq!(first.seq, second.seq);
        assert_eq!(a.length(), b.length());
        assert_ne!(a.digest(), b.digest(), "same-seq maintenance is a different cut");
        assert!(std::ptr::eq(a.state(), &first));
        assert!(std::ptr::eq(b.state(), &second));
        let config = super::super::tests::config();
        for encoded in [&a, &b] {
            assert_eq!(encoded.checkpoint_length(&config).unwrap(), length(&config, encoded.state()).unwrap());
        }
    }
    #[test]
    fn bounded_json_counts_exact_limit_escaped_references_and_errors() {
        for value in [
            serde_json::json!({"reference":"anchor-01234567890123456789012345678901/state-0000"}),
            serde_json::json!({"reference":"\u{1}\\\"繁體".repeat(4096)}),
        ] {
            let bytes=serde_json::to_vec(&value).unwrap().len() as u64;
            assert!(json_fits(&value,bytes).unwrap());
            assert!(!json_fits(&value,bytes-1).unwrap());
            assert!(json_fits(&value,bytes+1).unwrap());
            assert!(json_fits(&value,u64::MAX).unwrap());
            assert!(!json_fits(&value,0).unwrap());
        }
        struct Invalid;
        impl Serialize for Invalid {
            fn serialize<S:serde::Serializer>(&self,_:S)->Result<S::Ok,S::Error>{
                Err(serde::ser::Error::custom("deliberate serialization failure"))
            }
        }
        assert!(json_fits(&Invalid,u64::MAX).is_err());
    }
    #[test]
    fn borrowed_checkpoint_matches_existing_wire_bytes_and_digest() {
        let config = super::super::tests::config();
        let mut state = State::default();
        for i in 0..3 {
            let request = super::super::tests::write(
                &format!("op-{i}"),
                &format!("id-{i}"),
                "繁體 alpha \\\"\n\0 beta",
                ExpectedVersion::Absent,
            );
            let epoch = request.operation_id.epoch;
            let mutation::PreparedWrite::Append { applied, .. } = mutation::prepare_at(
                &state, &config, length(&config, &state).unwrap(), request, epoch, epoch,
            ).unwrap() else { panic!("new operation") };
            apply(&mut state, &applied).unwrap();
        }
        assert_eq!(state.operation_lookup.len(), 3);
        let owned = encode_entry(&Entry::Checkpoint {
            config: config.clone(),
            state: state.clone(),
        })
        .unwrap();
        let borrowed = serde_json::to_vec(&BorrowedEntry::Checkpoint {
            config: &config,
            state: &state,
        })
        .unwrap();
        assert_eq!(
            borrowed, owned,
            "wire format and insertion order must not change"
        );
        assert_eq!(length(&config, &state).unwrap(), owned.len());
        assert_eq!(full_length(&config, &state).unwrap(), owned.len());
        assert_eq!(
            digest(&config, &state).unwrap(),
            <[u8; 32]>::from(Sha256::digest(&owned))
        );
        let encoding = StateEncoding::new(&state).unwrap();
        assert_eq!(encoding.checkpoint_length(&config).unwrap(), owned.len());
        let state_bytes = serde_json::to_vec(&state).unwrap();
        assert_eq!(encoding.length(), state_bytes.len());
        assert_eq!(encoding.digest(), <[u8; 32]>::from(Sha256::digest(&state_bytes)));
        assert_eq!(
            json_digest(&state).unwrap(),
            <[u8; 32]>::from(Sha256::digest(&state_bytes))
        );
    }
}

/// The logical state is chunked, but any reserved future business event must
/// still fit one journal frame. Keep that conservative pre-WAL guarantee.
pub(super) fn validate_size(bytes: usize, reserve: usize, budget: u64) -> std::io::Result<()> {
    let total = bytes
        .checked_add(reserve)
        .ok_or_else(|| std::io::Error::other("state reserve overflow"))?;
    PartitionJournal::validate_checkpoint_budget(total, budget)?;
    PartitionJournal::validate_initial(reserve, budget)
}

/// Bound the metadata/keys, payload entry and framing of a new body even if it
/// shares no bytes with the selected pool. Only the proven immutable base is
/// counted at its physical size. The final candidate checks its actual extent.
pub(super) fn record_storage_bound(bytes: usize, row: &Record) -> Result<usize, RecordError> {
    bytes.checked_add(row.record_id.len().saturating_mul(2)).and_then(|n| n.checked_add(768))
        .ok_or_else(|| storage("checkpoint row storage overflow"))
}

pub(super) fn operation_storage_bound(bytes: usize, request: &RecordWrite) -> Result<usize, RecordError> {
    // Each referenced body adds bounded JSON reference and pool directory
    // metadata, and each operation has one length-framed metadata entry.
    let bodies = usize::from(request.document.is_some()) + usize::from(request.vector_patch.is_some());
    bytes.checked_add(64 + bodies * 384).ok_or_else(|| storage("checkpoint operation storage overflow"))
}

pub(super) fn storage_bound(state: &State, expanded_checkpoint: usize) -> Result<Option<usize>, RecordError> {
    let Some(base) = state.checkpoint_base_bytes else { return Ok(None); };
    // Preserve allowance for current non-body metadata, including group
    // ownership, expirations and snapshot headers. This may include metadata
    // already selected by the base, so it is an upper bound.
    let metadata = expanded_checkpoint.checked_sub(state.value_bytes()?)
        .ok_or_else(|| storage("checkpoint metadata size underflow"))?;
    base.checked_add(state.records.recent_checkpoint_bytes)
        .and_then(|n| n.checked_add(state.operations.recent_checkpoint_bytes))
        .and_then(|n| n.checked_add(metadata))
        .and_then(|n| n.checked_add(128 * 1024))
        .map(Some).ok_or_else(|| storage("checkpoint storage bound overflow"))
}

pub(super) fn validate_referenced_size(expanded: usize, stored: Option<usize>, reserve: usize, budget: u64) -> std::io::Result<()> {
    let legacy = validate_size(expanded, reserve, budget);
    if legacy.is_ok() { return legacy; }
    let Some(stored) = stored else { return legacy; };
    if expanded as u64 > expanded_limit(budget) { return legacy; }
    validate_size(stored, reserve, budget)
}

/// Separate bound on streamed verification work. Individual frames, payloads
/// and every resident allocation retain their own pre-existing limits.
pub(super) fn expanded_limit(budget: u64) -> u64 {
    budget.saturating_mul(2).saturating_add(65536)
}
