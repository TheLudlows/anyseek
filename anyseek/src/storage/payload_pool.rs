//! Immutable payload objects shared by successive authenticated state anchors.
//! Authenticated partition publication selects a complete reference closure.
use super::segment::{Descriptor, PayloadRef, Reader, Writer};
use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};
use std::{
    collections::{BTreeMap, BTreeSet},
    io,
    path::{Path, PathBuf},
};

fn invalid(message: &str) -> io::Error {
    io::Error::new(io::ErrorKind::InvalidData, message)
}
fn valid_id(id: &str) -> bool {
    id.len() == 32
        && id
            .bytes()
            .all(|b| b.is_ascii_digit() || (b'a'..=b'f').contains(&b))
}
pub(super) fn path(root: &Path, id: &str) -> io::Result<PathBuf> {
    if !valid_id(id) {
        return Err(invalid("invalid payload object identity"));
    }
    Ok(root.join(format!("payload-{id}")))
}
/// Physical identity survives another state anchor or retrieval compaction.
/// Neither the object identity nor its hash grants authorization.
#[derive(Clone, Debug, Serialize, Deserialize, PartialEq, Eq)]
#[serde(deny_unknown_fields)]
pub(crate) struct Reference {
    pub object: String,
    pub position: usize,
}
#[derive(Clone, Debug, Default, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub(crate) struct Closure {
    pub objects: BTreeMap<String, Descriptor>,
}
#[derive(Clone, Copy)]
pub(crate) struct Budget {
    pub bytes: u64,
    pub objects: usize,
    pub payloads: usize,
    pub body_bytes: usize,
}

pub(crate) struct PoolReader {
    root: PathBuf,
    closure: Closure,
    readers: BTreeMap<String, Reader>,
    budget: Budget,
}
impl PoolReader {
    pub fn open(root: &Path, closure: Closure, budget: Budget) -> io::Result<Self> {
        let kind = std::fs::symlink_metadata(root)?.file_type();
        if !kind.is_dir() || kind.is_symlink() {
            return Err(invalid("invalid payload object root"));
        }
        if closure.objects.len() > budget.objects {
            return Err(invalid("payload object count exceeded"));
        }
        let mut bytes = 0u64;
        let mut payloads = 0usize;
        // Check the complete metadata budget before opening any object.
        for (id, descriptor) in &closure.objects {
            path(root, id)?;
            bytes = bytes
                .checked_add(descriptor.bytes)
                .filter(|n| *n <= budget.bytes)
                .ok_or_else(|| invalid("payload closure byte budget exceeded"))?;
            payloads = payloads
                .checked_add(descriptor.payloads.len())
                .filter(|n| *n <= budget.payloads)
                .ok_or_else(|| invalid("payload closure count exceeded"))?;
        }
        let mut readers = BTreeMap::new();
        for (id, descriptor) in &closure.objects {
            readers.insert(
                id.clone(),
                Reader::open(
                    &path(root, id)?,
                    descriptor.clone(),
                    budget.bytes,
                    budget.payloads,
                )?,
            );
        }
        Ok(Self {
            root: root.into(),
            closure,
            readers,
            budget,
        })
    }
    pub(crate) fn root(&self) -> &Path {
        &self.root
    }
    pub(crate) fn extent(&self, id: &str) -> io::Result<u64> {
        self.closure.objects.get(id).map(|d| d.bytes)
            .ok_or_else(|| invalid("payload object outside authenticated closure"))
    }
    pub(crate) fn object_paths(&self) -> impl Iterator<Item = io::Result<PathBuf>> + '_ {
        self.closure.objects.keys().map(|id| path(&self.root, id))
    }
    pub(crate) fn metadata_bytes(&self) -> io::Result<u64> {
        self.closure.objects.values().try_fold(0u64, |total, object| {
            (object.payloads.len() as u64)
                .checked_mul(256)
                .and_then(|bytes| bytes.checked_add(1024))
                .and_then(|bytes| total.checked_add(bytes))
                .ok_or_else(|| invalid("payload reader metadata overflow"))
        })
    }
    pub(crate) fn reference_len(&self, reference: &Reference) -> io::Result<usize> {
        let payload = self.payload_ref(reference)?;
        usize::try_from(payload.length).ok().filter(|len| *len <= self.budget.body_bytes)
            .ok_or_else(|| invalid("payload reference length exceeds budget"))
    }
    fn payload_ref(&self, reference: &Reference) -> io::Result<&PayloadRef> {
        self.closure.objects.get(&reference.object)
            .and_then(|object| object.payloads.get(reference.position))
            .ok_or_else(|| invalid("payload reference outside authenticated closure"))
    }
    pub fn read(&self, reference: &Reference) -> io::Result<Vec<u8>> {
        self.read_limited(reference, self.budget.body_bytes)
    }
    pub fn read_limited(
        &self,
        reference: &Reference,
        max_body_bytes: usize,
    ) -> io::Result<Vec<u8>> {
        self.readers
            .get(&reference.object)
            .ok_or_else(|| invalid("payload reference outside authenticated closure"))?
            .read(
                reference.position,
                self.budget.body_bytes.min(max_body_bytes),
            )
    }
}

/// A bounded builder reuses exact existing bytes. It never rewrites, retires or
/// deletes prior objects, and never infers authority from directory contents.
pub(crate) struct PoolBuilder {
    root: PathBuf,
    prior: PoolReader,
    used: BTreeSet<String>,
    retain_prior: bool,
    id: String,
    writer: Option<Writer>,
    remaining_bytes: u64,
    remaining_payloads: usize,
    poisoned: bool,
    prior_by_digest: BTreeMap<([u8; 32], u64), Vec<Reference>>,
    _index_memory: super::build_budget::MemoryLease,
}
impl PoolBuilder {
    pub fn begin(root: &Path, prior: Closure, budget: Budget, id: String) -> io::Result<Self> {
        path(root, &id)?;
        if prior.objects.contains_key(&id) {
            return Err(invalid("payload object identity already selected"));
        }
        let prior = PoolReader::open(root, prior, budget)?;
        let bytes = prior.closure.objects.values().map(|d| d.bytes).sum::<u64>();
        let payloads = prior
            .closure
            .objects
            .values()
            .map(|d| d.payloads.len())
            .sum::<usize>();
        let index_memory = super::build_budget::reserve_memory((payloads as u64).checked_mul(256)
            .ok_or_else(|| invalid("payload index memory overflow"))?)?;
        let mut prior_by_digest = BTreeMap::<_, Vec<_>>::new();
        for (id, object) in &prior.closure.objects {
            for (position, payload) in object.payloads.iter().enumerate() {
                prior_by_digest.entry((payload.sha256, payload.length)).or_default()
                    .push(Reference { object: id.clone(), position });
            }
        }
        Ok(Self {
            root: root.into(),
            prior,
            used: BTreeSet::new(),
            retain_prior: false,
            id,
            writer: None,
            remaining_bytes: budget.bytes - bytes,
            remaining_payloads: budget.payloads - payloads,
            poisoned: false,
            prior_by_digest,
            _index_memory: index_memory,
        })
    }
    /// An incremental metadata closure still references bodies in its immutable
    /// base and older deltas, even when this delta does not intern them again.
    /// begin already charged/validated the complete prior object set. Only a
    /// complete metadata rewrite may use the default pruning behavior.
    pub(crate) fn retain_prior_closure(&mut self) { self.retain_prior = true; }
    /// Retain an authenticated prior range without decoding the same JSON again.
    /// The reader validated the entire prior object before this builder opened.
    pub(crate) fn reuse_address(&mut self, object: &str, expected: &PayloadRef) -> io::Result<bool> {
        if self.poisoned {
            return Err(invalid("payload pool requires discard"));
        }
        let Some(prior) = self.prior.closure.objects.get(object) else { return Ok(false); };
        let selected = prior.payloads.binary_search_by_key(&expected.offset, |payload| payload.offset);
        if selected.ok().and_then(|position| prior.payloads.get(position)) != Some(expected)
            || expected.bounded_length(prior.bytes, self.prior.budget.body_bytes).is_err()
        {
            self.poisoned = true;
            return Err(invalid("retained payload range differs from its authenticated object"));
        }
        if !self.used.contains(object) {
            self.used.insert(object.to_owned());
        }
        Ok(true)
    }
    pub(crate) fn reuse_reference(&mut self, reference: &Reference, source: &PoolReader) -> io::Result<bool> {
        let expected = source.payload_ref(reference)?;
        if let Some(prior) = self.prior.closure.objects.get(&reference.object)
            && prior.payloads.get(reference.position) != Some(expected)
        {
            self.poisoned = true;
            return Err(invalid("retained payload position differs from its authenticated object"));
        }
        self.reuse_address(&reference.object, expected)
    }
    pub fn intern(&mut self, bytes: &[u8]) -> io::Result<Reference> {
        if self.poisoned {
            return Err(invalid("payload pool requires discard"));
        }
        if bytes.len() > self.prior.budget.body_bytes {
            return Err(invalid("payload body budget exceeded"));
        }
        let digest: [u8; 32] = Sha256::digest(bytes).into();
        if let Some(candidates) = self.prior_by_digest.get(&(digest, bytes.len() as u64)) {
            for reference in candidates {
                let old = match self.prior.read(reference) {
                    Ok(old) => old,
                    Err(error) => {
                        self.poisoned = true;
                        return Err(error);
                    }
                };
                if old == bytes {
                    self.used.insert(reference.object.clone());
                    return Ok(reference.clone());
                }
            }
        }
        if self.writer.is_none() {
            if self.prior.closure.objects.len() >= self.prior.budget.objects {
                return Err(invalid("payload build object budget exceeded"));
            }
            // Includes prior objects even if some may later become unreferenced:
            // they cannot be reclaimed to make room before manifest publication.
            match path(&self.root,&self.id)?.try_exists(){
                Ok(false)=>{},
                Ok(true)=>{self.poisoned=true;return Err(invalid("payload object name already exists"));},
                Err(error)=>{self.poisoned=true;return Err(error);}
            }
            self.writer = Some(
                match Writer::create(
                    &self.root.join(format!(".payload-prepare-{}",self.id)),
                    self.remaining_bytes,
                    self.remaining_payloads,
                ) {
                    Ok(writer) => writer,
                    Err(error) => {
                        self.poisoned = true;
                        return Err(error);
                    }
                },
            );
        }
        match self.writer.as_mut().unwrap().intern_prehashed(bytes, digest) {
            Ok(position) => Ok(Reference {
                object: self.id.clone(),
                position,
            }),
            Err(error) => {
                self.poisoned = true;
                Err(error)
            }
        }
    }
    pub(crate) fn payload_ref(&self, reference: &Reference) -> io::Result<PayloadRef> {
        if reference.object == self.id {
            self.writer.as_ref().ok_or_else(|| invalid("missing prepared payload object"))?
                .payload_ref(reference.position)
        } else {
            self.prior.closure.objects.get(&reference.object)
                .and_then(|object| object.payloads.get(reference.position)).cloned()
                .ok_or_else(|| invalid("payload reference outside authenticated closure"))
        }
    }

    pub fn finish(self) -> io::Result<Closure> {
        if self.poisoned {
            return Err(invalid("payload pool requires discard"));
        }
        let mut objects = self
            .prior
            .closure
            .objects
            .into_iter()
            .filter(|(id, _)| self.retain_prior || self.used.contains(id))
            .collect::<BTreeMap<_, _>>();
        if let Some(writer) = self.writer {
            let descriptor=writer.finish()?;
            super::platform::publish_file(&self.root.join(format!(".payload-prepare-{}",self.id)),&path(&self.root,&self.id)?)
                .map_err(|error|match error {super::platform::PublishError::BeforeRename(e)|super::platform::PublishError::RenameAttempted(e)=>e})?;
            objects.insert(self.id,descriptor);
        }
        Ok(Closure { objects })
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn incremental_closure_retains_untouched_prior_payloads() {
        let root=root();
        let mut first=PoolBuilder::begin(&root,Closure::default(),budget(),format!("{:032x}",1)).unwrap();
        let original=first.intern(b"base-only").unwrap();
        let closure=first.finish().unwrap();
        let mut next=PoolBuilder::begin(&root,closure,budget(),format!("{:032x}",2)).unwrap();
        next.retain_prior_closure();
        let added=next.intern(b"delta-only").unwrap();
        let closure=next.finish().unwrap();
        assert_eq!(closure.objects.len(),2);
        let reader=PoolReader::open(&root,closure.clone(),budget()).unwrap();
        assert_eq!(reader.read(&original).unwrap(),b"base-only");
        assert_eq!(reader.read(&added).unwrap(),b"delta-only");
        drop(reader);
        let mut compact=PoolBuilder::begin(&root,closure,budget(),format!("{:032x}",3)).unwrap();
        compact.intern(b"delta-only").unwrap();
        assert_eq!(compact.finish().unwrap().objects.len(),1,"full rewrite can prune unused prior objects");
        std::fs::remove_dir_all(root).unwrap();
    }
    fn root() -> PathBuf {
        let p = std::env::temp_dir().join(format!("anyseek-pool-{:032x}", rand::random::<u128>()));
        std::fs::create_dir(&p).unwrap();
        p
    }
    fn budget() -> Budget {
        Budget {
            bytes: 512,
            objects: 4,
            payloads: 8,
            body_bytes: 64,
        }
    }
    #[test]
    fn failed_new_object_create_cannot_certify_prior_references() {
        let root = root();
        let mut first =
            PoolBuilder::begin(&root, Closure::default(), budget(), format!("{:032x}", 1)).unwrap();
        first.intern(b"original").unwrap();
        let closure = first.finish().unwrap();
        let id = format!("{:032x}", 2);
        let mut next = PoolBuilder::begin(&root, closure, budget(), id.clone()).unwrap();
        next.intern(b"original").unwrap();
        // An unselected file is never overwritten or adopted as a new object.
        std::fs::write(path(&root, &id).unwrap(), b"unselected").unwrap();
        assert!(next.intern(b"new").is_err());
        assert!(next.intern(b"original").is_err());
        assert!(next.finish().is_err());
        assert_eq!(
            std::fs::read(path(&root, &id).unwrap()).unwrap(),
            b"unselected"
        );
        std::fs::remove_dir_all(root).unwrap();
    }

    #[test]
    fn failed_prior_object_comparison_poisons_candidate() {
        use std::io::Write;
        let root = root();
        let mut first =
            PoolBuilder::begin(&root, Closure::default(), budget(), format!("{:032x}", 1)).unwrap();
        let reference = first.intern(b"original").unwrap();
        let closure = first.finish().unwrap();
        let mut next = PoolBuilder::begin(&root, closure, budget(), format!("{:032x}", 2)).unwrap();
        // Corrupt only this test's immutable object after its initial validation.
        let mut file = std::fs::OpenOptions::new()
            .write(true)
            .open(path(&root, &reference.object).unwrap())
            .unwrap();
        file.set_len(0).unwrap();
        file.write_all(b"damaged").unwrap();
        drop(file);
        assert!(next.intern(b"original").is_err());
        assert!(next.intern(b"new").is_err());
        assert!(next.finish().is_err());
        std::fs::remove_dir_all(root).unwrap();
    }

    #[test]
    fn successive_anchors_reuse_exact_objects_and_reject_unselected_references() {
        let root = root();
        let mut first =
            PoolBuilder::begin(&root, Closure::default(), budget(), format!("{:032x}", 1)).unwrap();
        let original = first.intern(b"original").unwrap();
        let closure = first.finish().unwrap();
        let before = std::fs::read(path(&root, &original.object).unwrap()).unwrap();
        let mut second =
            PoolBuilder::begin(&root, closure, budget(), format!("{:032x}", 2)).unwrap();
        assert_eq!(second.intern(b"original").unwrap(), original);
        let revised = second.intern(b"revised").unwrap();
        let closure = second.finish().unwrap();
        assert_eq!(closure.objects.len(), 2);
        assert_eq!(closure.objects[&revised.object].payloads.len(), 1);
        assert_eq!(
            std::fs::read(path(&root, &original.object).unwrap()).unwrap(),
            before
        );
        let reader = PoolReader::open(&root, closure.clone(), budget()).unwrap();
        assert_eq!(reader.read(&original).unwrap(), b"original");
        assert_eq!(reader.read(&revised).unwrap(), b"revised");
        let mut bad = PoolBuilder::begin(&root, closure.clone(), budget(), format!("{:032x}", 4)).unwrap();
        let mut wrong_range = reader.payload_ref(&original).unwrap().clone();
        wrong_range.sha256[0] ^= 1;
        assert!(bad.reuse_address(&original.object, &wrong_range).is_err());
        assert!(bad.finish().is_err());
        let mut third =
            PoolBuilder::begin(&root, closure, budget(), format!("{:032x}", 3)).unwrap();
        assert!(third.reuse_reference(&revised, &reader).unwrap());
        drop(reader);
        let closure = third.finish().unwrap();
        assert_eq!(closure.objects.len(), 1);
        assert!(!path(&root, &format!("{:032x}", 3)).unwrap().exists());
        let reader = PoolReader::open(&root, closure, budget()).unwrap();
        assert!(reader.read(&original).is_err());
        // Removing a reference is not permission to delete a pinned old object.
        assert!(path(&root, &original.object).unwrap().exists());
        drop(reader);
        std::fs::remove_dir_all(root).unwrap();
    }
    #[test]
    fn bounds_and_object_identity_are_checked_before_reuse() {
        let root = root();
        assert!(
            PoolBuilder::begin(&root, Closure::default(), budget(), "../elsewhere".into()).is_err()
        );
        let mut first =
            PoolBuilder::begin(&root, Closure::default(), budget(), format!("{:032x}", 1)).unwrap();
        let r = first.intern(b"original").unwrap();
        let closure = first.finish().unwrap();
        assert!(
            PoolReader::open(
                &root,
                closure.clone(),
                Budget {
                    bytes: 23,
                    ..budget()
                }
            )
            .is_err()
        );
        let mut second = PoolBuilder::begin(
            &root,
            closure,
            Budget {
                objects: 1,
                ..budget()
            },
            format!("{:032x}", 2),
        )
        .unwrap();
        assert_eq!(second.intern(b"original").unwrap(), r);
        assert!(second.intern(b"new").is_err());
        assert_eq!(second.finish().unwrap().objects.len(), 1);
        std::fs::remove_dir_all(root).unwrap();
    }
}
