//! Scoped Record build accounting, not a process allocator or RSS limit.
use std::{
    collections::BTreeMap,
    fs,
    io::{self, Read, Seek, SeekFrom, Write},
    ops::Deref,
    path::{Path, PathBuf},
    sync::{
        Arc, LazyLock, Mutex, Weak,
        atomic::{AtomicBool, AtomicU64, Ordering},
    },
};
const SHARED_MEMORY: u64 = 4 * 1024 * 1024 * 1024;
pub(crate) const BUILD_MEMORY: u64 = 1024 * 1024 * 1024;
pub(crate) const EXPLICIT_BUFFERS: u64 = 64 * 1024 * 1024;
static MEMORY: LazyLock<Arc<AtomicU64>> = LazyLock::new(|| Arc::new(AtomicU64::new(0)));
#[derive(Debug, Clone, Copy)]
struct MemoryLimits { single: u64, shared: u64 }
impl MemoryLimits {
    fn parse(single: Option<String>, shared: Option<String>) -> Result<Self, String> {
        let read = |value: Option<String>, fallback, key| value.map_or(Ok(fallback), |s| s.parse::<u64>().map_err(|_| format!("invalid {key}")));
        let single = read(single, BUILD_MEMORY, "ANYSEEK_BUILD_MEMORY_BYTES")?;
        let shared = read(shared, SHARED_MEMORY, "ANYSEEK_BUILD_SHARED_MEMORY_BYTES")?;
        if single < 64 * 1024 * 1024 || single > shared || shared > 8 * 1024 * 1024 * 1024 {
            return Err("invalid build memory hierarchy: require 64MiB <= single <= shared <= 8GiB".into());
        }
        Ok(Self { single, shared })
    }
}
static MEMORY_LIMITS: LazyLock<Result<MemoryLimits, String>> = LazyLock::new(|| {
    let read = |key| match std::env::var(key) {
        Ok(value) => Ok(Some(value)),
        Err(std::env::VarError::NotPresent) => Ok(None),
        Err(_) => Err(format!("invalid {key}")),
    };
    MemoryLimits::parse(read("ANYSEEK_BUILD_MEMORY_BYTES")?, read("ANYSEEK_BUILD_SHARED_MEMORY_BYTES")?)
});
pub(crate) fn validate_configuration() -> Result<(), String> { MEMORY_LIMITS.as_ref().map(|_| ()).map_err(Clone::clone) }
fn memory_limits() -> io::Result<MemoryLimits> { MEMORY_LIMITS.as_ref().copied().map_err(|e| io::Error::other(e.clone())) }

pub(crate) fn single_memory_limit() -> io::Result<u64> {
    Ok(memory_limits()?.single)
}

pub(crate) fn shared_memory_usage() -> io::Result<(u64, u64)> {
    Ok((MEMORY.load(Ordering::Acquire), memory_limits()?.shared))
}

fn exceeded() -> io::Error {
    io::Error::other("record build resource budget exceeded")
}
fn io_admission() -> io::Result<Option<crate::resources::Lease>> {
    crate::resources::Scope::current().map(|scope| scope.file_io()).transpose().map(Option::flatten).map_err(io::Error::other)
}
#[derive(Debug)]
struct SharedMemoryPressure {used:u64,requested:u64,limit:u64}
impl std::fmt::Display for SharedMemoryPressure {
    fn fmt(&self,f:&mut std::fmt::Formatter<'_>)->std::fmt::Result {
        write!(f,"record build resource budget exceeded: class=shared used={} requested={} limit={}",self.used,self.requested,self.limit)
    }
}
impl std::error::Error for SharedMemoryPressure {}
pub(crate) fn is_shared_memory_pressure(error:&io::Error)->bool {
    error.get_ref().is_some_and(|cause|cause.is::<SharedMemoryPressure>())
}
pub(crate) struct MemoryLease(u64, Arc<AtomicU64>);
pub(crate) fn reserve_memory(bytes: u64) -> io::Result<MemoryLease> {
    reserve_from(&MEMORY, bytes)
}
// Validate recoverability without charging for a second allocation that is not made.
pub(crate) fn validate_single(bytes:u64)->io::Result<()> {
    let limits=memory_limits()?;
    if bytes > limits.single { return Err(io::Error::other(format!("record build resource budget exceeded: class=single requested={bytes} limit={}",limits.single))); }
    Ok(())
}
fn reserve_from(counter: &Arc<AtomicU64>, bytes: u64) -> io::Result<MemoryLease> {
    let limits = memory_limits()?;
    if bytes > limits.single {
        log::warn!("record build single reservation rejected: requested={bytes} limit={}", limits.single);
        return Err(io::Error::other(format!("record build resource budget exceeded: class=single requested={bytes} limit={}", limits.single)));
    }
    #[cfg(test)]
    if bytes>0 && proof_refusal_for_test() {
        return Err(io::Error::other(SharedMemoryPressure{used:limits.shared,requested:bytes,limit:limits.shared}));
    }
    counter
        .fetch_update(Ordering::AcqRel, Ordering::Acquire, |used| {
            used.checked_add(bytes).filter(|n| *n <= limits.shared)
        })
        .map_err(|used| {
            log::warn!("record build shared reservation rejected: used={used} requested={bytes} limit={}", limits.shared);
            io::Error::other(SharedMemoryPressure{used,requested:bytes,limit:limits.shared})
        })?;
    Ok(MemoryLease(bytes, counter.clone()))
}
impl MemoryLease {
    /// Transfer already admitted ownership. No counter change or second admission.
    pub(crate) fn split_off(&mut self, bytes: u64) -> io::Result<Self> {
        if bytes > self.0 {
            return Err(io::Error::other("memory lease transfer exceeds admitted bytes"));
        }
        self.0 -= bytes;
        Ok(Self(bytes, self.1.clone()))
    }
    pub(crate) fn bytes(&self) -> u64 { self.0 }
    /// Coalesce already admitted metadata ownership, without reserving again.
    pub(crate) fn merge(&mut self, mut other: Self) -> io::Result<()> {
        if !Arc::ptr_eq(&self.1, &other.1) {return Err(io::Error::other("memory lease counter mismatch"));}
        let total=self.0.checked_add(other.0).ok_or_else(||io::Error::other("memory lease merge overflow"))?;
        validate_single(total)?;
        self.0=total;other.0=0;Ok(())
    }

    #[track_caller]
    pub(crate) fn grow(&mut self, bytes: u64) -> io::Result<()> {
        let limits = memory_limits()?;
        let next = self
            .0
            .checked_add(bytes)
            .filter(|n| *n <= limits.single)
            .ok_or_else(|| io::Error::other(format!("record build resource budget exceeded: class=single_growth used={} requested={bytes} limit={} caller={}", self.0, limits.single, std::panic::Location::caller())))?;
        let mut added = reserve_from(&self.1, bytes)?;
        self.0 = next;
        added.0 = 0;
        Ok(())
    }
}
impl Drop for MemoryLease {
    fn drop(&mut self) {
        self.1.fetch_sub(self.0, Ordering::AcqRel);
    }
}
struct Ledger {
    used: u64,
    files: BTreeMap<PathBuf, u64>,
}
struct Disk {
    limit: u64,
    ledger: Mutex<Ledger>,
    building: AtomicBool,
}
static SCOPES: LazyLock<Mutex<BTreeMap<PathBuf, Weak<Disk>>>> =
    LazyLock::new(|| Mutex::new(BTreeMap::new()));
pub(crate) struct DiskScope {
    disk: Arc<Disk>,
}
// A thread-local retirement cut keeps filesystem race tests deterministic and isolated.
#[cfg(test)]
thread_local! { static SCAN_RETIRE: std::cell::RefCell<Option<PathBuf>> = const { std::cell::RefCell::new(None) }; }
impl DiskScope {
    pub(crate) fn begin(root: &Path, limit: u64) -> io::Result<Self> {
        Self::begin_mode(root,limit,false)
    }
    /// Independent consumers can still charge files during the filesystem scan.
    /// Preserve their old high-water ledger rather than refunding that traffic.
    pub(crate) fn begin_concurrent(root:&Path,limit:u64)->io::Result<Self> {
        Self::begin_mode(root,limit,true)
    }
    fn begin_mode(root: &Path, limit: u64, concurrent:bool) -> io::Result<Self> {
        let root = fs::canonicalize(root)?;
        let mut ledger = Ledger {
            used: 0,
            files: BTreeMap::new(),
        };
        fn scan(path: &Path, l: &mut Ledger, cap: u64) -> io::Result<()> {
            for e in fs::read_dir(path)? {
                let e = e?;
                let k = e.file_type()?;
                if k.is_symlink() {
                    return Err(io::Error::other("build budget rejects symlink"));
                }
                if k.is_dir() {
                    scan(&e.path(), l, cap)?;
                } else if k.is_file() {
                    #[cfg(test)]
                    SCAN_RETIRE.with(|slot| {
                        if slot.borrow().as_ref() == Some(&e.path()) {
                            let path = slot.borrow_mut().take().unwrap();
                            fs::remove_file(path).unwrap();
                        }
                    });
                    #[cfg(not(windows))]
                    let length = e.metadata().map(|metadata| metadata.len());
                    #[cfg(windows)]
                    let length = {
                        use std::os::windows::fs::OpenOptionsExt;
                        // NTFS directory enumeration can cache the size while a
                        // writer remains open. Query the actual handle instead.
                        // Metadata-only access also works for exclusively locked
                        // WAL data ranges and never changes the writer's cursor.
                        fs::OpenOptions::new().access_mode(0).open(e.path())
                            .and_then(|file| file.metadata()).map(|metadata| metadata.len())
                    };
                    // Native atomic replacements/GC may retire an enumerated
                    // file before this lookup. It is no longer in the scanned
                    // namespace; concurrent rescans still merge its charged
                    // high-water mark below. All other I/O errors remain fatal.
                    let n = match length {
                        Ok(bytes) => bytes,
                        Err(error) if error.kind() == io::ErrorKind::NotFound => continue,
                        Err(error) => return Err(error),
                    };
                    l.used = l
                        .used
                        .checked_add(n)
                        .filter(|n| *n <= cap)
                        .ok_or_else(exceeded)?;
                    l.files.insert(e.path(), n);
                } else {
                    return Err(io::Error::other("build budget rejects special file"));
                }
            }
            Ok(())
        }
        scan(&root, &mut ledger, limit)?;
        let mut scopes = SCOPES.lock().map_err(|_| exceeded())?;
        scopes.retain(|_, w| w.strong_count() > 0);
        let disk = if let Some(d) = scopes.get(&root).and_then(Weak::upgrade) {
            if d.limit != limit || d.building.load(Ordering::Acquire) {
                return Err(io::Error::other("overlapping record build"));
            }
            let mut current=d.ledger.lock().map_err(|_| exceeded())?;
            if concurrent {
                for (path,bytes) in &current.files {
                    let scanned=ledger.files.get(path).copied().unwrap_or(0);
                    ledger.used=ledger.used.checked_add(bytes.saturating_sub(scanned))
                        .filter(|used|*used<=limit).ok_or_else(exceeded)?;
                    ledger.files.insert(path.clone(),scanned.max(*bytes));
                }
            }
            *current = ledger;
            d.building.store(true,Ordering::Release);
            drop(current);
            d
        } else {
            if scopes
                .iter()
                .any(|(p, _)| root.starts_with(p) || p.starts_with(&root))
            {
                return Err(io::Error::other("overlapping record build roots"));
            }
            Arc::new(Disk {
                limit,
                ledger: Mutex::new(ledger),
                building: AtomicBool::new(true),
            })
        };
        scopes.insert(root.clone(), Arc::downgrade(&disk));
        Ok(Self { disk })
    }
}
impl Drop for DiskScope {
    fn drop(&mut self) {
        self.disk.building.store(false, Ordering::Release);
    }
}
fn lookup(path: &Path) -> io::Result<Option<Arc<Disk>>> {
    Ok(SCOPES
        .lock()
        .map_err(|_| exceeded())?
        .iter()
        .find_map(|(root, w)| path.starts_with(root).then(|| w.upgrade()).flatten()))
}
pub(crate) fn ensure_scope(root: &Path, limit: u64) -> io::Result<Option<DiskScope>> {
    let root = fs::canonicalize(root)?;
    // Open mmap/File owners retain the ledger after a build ends. They are not
    // an active construction scope: a new serialized round must rescan after
    // cache retirement instead of indefinitely charging deleted old caches.
    if lookup(&root)?.is_some_and(|scope|scope.building.load(Ordering::Acquire)) {
        Ok(None)
    } else {
        DiskScope::begin(&root, limit).map(Some)
    }
}
/// Only the Record build's registered subtree is charged. Other library files
/// keep normal behavior. No refunds on truncate, failed writes, rename or unlink:
/// a new, serialized build rescans actual retained files after GC.
pub(crate) struct File {
    inner: fs::File,
    path: PathBuf,
    charge: Option<Arc<Disk>>,
    append: bool,
    #[cfg(windows)]
    cursor: Mutex<()>,
}
impl File {
    pub(crate) fn options() -> OpenOptions {
        OpenOptions {
            inner: fs::OpenOptions::new(),
            append: false,
        }
    }
    pub(crate) fn open(path: impl AsRef<Path>) -> io::Result<Self> {
        Self::options().read(true).open(path)
    }
    pub(crate) fn create(path: impl AsRef<Path>) -> io::Result<Self> {
        Self::options()
            .write(true)
            .create(true)
            .truncate(true)
            .open(path)
    }
    fn charge(&self, end: u64) -> io::Result<()> {
        if let Some(disk) = lookup(&self.path)?.or_else(|| self.charge.clone()) {
            let path = &self.path;
            let mut l = disk.ledger.lock().map_err(|_| exceeded())?;
            let old = *l.files.get(path).unwrap_or(&0);
            let growth = end.saturating_sub(old);
            let used = l
                .used
                .checked_add(growth)
                .filter(|n| *n <= disk.limit)
                .ok_or_else(exceeded)?;
            l.used = used;
            l.files.insert(path.clone(), old.max(end));
        }
        Ok(())
    }
    pub(crate) fn set_len(&self, len: u64) -> io::Result<()> {
        let _io = io_admission()?;
        self.charge(len)?;
        self.inner.set_len(len)
    }

    /// Read exactly this range from the already open file, preserving its cursor.
    /// The caller admits and owns the buffer. An incomplete read returns an error.
    pub(crate) fn read_exact_at(&self, offset: u64, buf: &mut [u8]) -> io::Result<()> {
        u64::try_from(buf.len())
            .ok()
            .and_then(|length| offset.checked_add(length))
            .ok_or_else(|| io::Error::new(io::ErrorKind::InvalidInput, "file range overflow"))?;
        let _io = io_admission()?;
        #[cfg(windows)]
        let _cursor = self.lock_cursor()?;
        crate::search::QueryWork::charge_read(buf.len())?;
        #[cfg(not(feature = "maintenance-diagnostics"))]
        {
            super::platform::read_exact_at(&self.inner, offset, buf)
        }
        #[cfg(feature = "maintenance-diagnostics")]
        {
            super::maintenance_timing::file_read(|| {
                super::platform::read_exact_at(&self.inner, offset, buf)
            })
        }
    }

    #[cfg(windows)]
    fn lock_cursor(&self) -> io::Result<std::sync::MutexGuard<'_, ()>> {
        self.cursor.lock().map_err(|_| io::Error::other("file cursor lock poisoned"))
    }
}
impl Deref for File {
    type Target = fs::File;
    fn deref(&self) -> &fs::File {
        &self.inner
    }
}
impl Write for File {
    fn write(&mut self, b: &[u8]) -> io::Result<usize> {
        (&*self).write(b)
    }
    fn flush(&mut self) -> io::Result<()> {
        self.inner.flush()
    }
}
impl Write for &File {
    fn write(&mut self, b: &[u8]) -> io::Result<usize> {
        let _io = io_admission()?;
        #[cfg(windows)]
        let _cursor = self.lock_cursor()?;
        let mut f = &self.inner;
        let end = (if self.append {
            f.metadata()?.len()
        } else {
            f.stream_position()?
        })
        .checked_add(b.len() as u64)
        .ok_or_else(exceeded)?;
        self.charge(end)?;
        f.write(b)
    }
    fn flush(&mut self) -> io::Result<()> {
        (&self.inner).flush()
    }
}
impl Read for File {
    fn read(&mut self, b: &mut [u8]) -> io::Result<usize> {
        (&*self).read(b)
    }
}
impl Seek for File {
    fn seek(&mut self, p: SeekFrom) -> io::Result<u64> {
        (&*self).seek(p)
    }
}
impl Seek for &File {
    fn seek(&mut self, p: SeekFrom) -> io::Result<u64> {
        #[cfg(windows)]
        let _cursor = self.lock_cursor()?;
        #[cfg(not(feature = "maintenance-diagnostics"))]
        {
            (&self.inner).seek(p)
        }
        #[cfg(feature = "maintenance-diagnostics")]
        {
            super::maintenance_timing::file_read(|| (&self.inner).seek(p))
        }
    }
}
#[cfg(unix)]
impl std::os::fd::AsRawFd for File {
    fn as_raw_fd(&self) -> std::os::fd::RawFd {
        std::os::fd::AsRawFd::as_raw_fd(&self.inner)
    }
}
#[cfg(windows)]
impl std::os::windows::io::AsRawHandle for File {
    fn as_raw_handle(&self) -> std::os::windows::io::RawHandle {
        std::os::windows::io::AsRawHandle::as_raw_handle(&self.inner)
    }
}
pub(crate) struct OpenOptions {
    inner: fs::OpenOptions,
    append: bool,
}
impl OpenOptions {
    pub(crate) fn new() -> Self {
        Self {
            inner: fs::OpenOptions::new(),
            append: false,
        }
    }
    #[cfg(test)]
    pub(crate) fn append(&mut self, v: bool) -> &mut Self {
        self.append = v;
        self.inner.append(v);
        self
    }
    pub(crate) fn read(&mut self, v: bool) -> &mut Self {
        self.inner.read(v);
        self
    }
    pub(crate) fn write(&mut self, v: bool) -> &mut Self {
        self.inner.write(v);
        self
    }
    pub(crate) fn create(&mut self, v: bool) -> &mut Self {
        self.inner.create(v);
        self
    }
    pub(crate) fn create_new(&mut self, v: bool) -> &mut Self {
        self.inner.create_new(v);
        self
    }
    pub(crate) fn truncate(&mut self, v: bool) -> &mut Self {
        self.inner.truncate(v);
        self
    }
    pub(crate) fn open(&self, path: impl AsRef<Path>) -> io::Result<File> {
        let _io = io_admission()?;
        let path = path.as_ref();
        let absolute = if path.is_absolute() {
            path.to_path_buf()
        } else {
            std::env::current_dir()?.join(path)
        };
        // Resolve the parent so relative aliases cannot escape registered scope.
        let absolute = fs::canonicalize(absolute.parent().ok_or_else(exceeded)?)?
            .join(absolute.file_name().ok_or_else(exceeded)?);
        let charge = lookup(&absolute)?;
        let inner = self.inner.open(path)?;
        let file = File {
            inner,
            path: absolute,
            charge,
            append: self.append,
            #[cfg(windows)]
            cursor: Mutex::new(()),
        };
        file.charge(file.inner.metadata()?.len())?;
        Ok(file)
    }
}

impl Read for &File {
    fn read(&mut self, b: &mut [u8]) -> io::Result<usize> {
        let _io = io_admission()?;
        #[cfg(windows)]
        let _cursor = self.lock_cursor()?;
        #[cfg(not(feature = "maintenance-diagnostics"))]
        {
            (&self.inner).read(b)
        }
        #[cfg(feature = "maintenance-diagnostics")]
        {
            super::maintenance_timing::file_read(|| (&self.inner).read(b))
        }
    }
}

#[cfg(test)]
pub(crate) fn used_memory_for_test() -> u64 { MEMORY.load(Ordering::Acquire) }
#[cfg(test)]
pub(crate) fn fill_memory_for_test() -> Vec<MemoryLease> {fill_memory_except_for_test(0)}
#[cfg(test)]
pub(crate) fn fill_memory_except_for_test(leave:u64) -> Vec<MemoryLease> {
    let limits=memory_limits().unwrap();let mut held=Vec::new();
    loop {
        let free=limits.shared.saturating_sub(MEMORY.load(Ordering::Acquire));
        if free<=leave {return held;}
        held.push(reserve_memory((free-leave).min(limits.single)).unwrap());
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn positioned_reads_share_one_handle_without_moving_its_cursor() {
        let root = tempfile::tempdir().unwrap();
        let path = root.path().join("blocks");
        fs::write(&path, b"abcdefghijkl").unwrap();
        let file = File::options().read(true).write(true).open(path).unwrap();
        (&file).seek(SeekFrom::Start(1)).unwrap();
        std::thread::scope(|threads| {
            for (offset, expected) in [(3, b"def"), (6, b"ghi"), (9, b"jkl")] {
                let file = &file;
                threads.spawn(move || {
                    for _ in 0..32 {
                        let mut bytes = [0; 3];
                        file.read_exact_at(offset, &mut bytes).unwrap();
                        assert_eq!(&bytes, expected);
                    }
                });
            }
            let mut sequential = [0; 2];
            (&file).read_exact(&mut sequential).unwrap();
            assert_eq!(&sequential, b"bc");
            assert_eq!((&file).stream_position().unwrap(), 3);
            (&file).seek(SeekFrom::End(0)).unwrap();
            (&file).write_all(b"mn").unwrap();
        });
        let mut bytes = [0; 2];
        file.read_exact_at(12, &mut bytes).unwrap();
        assert_eq!(&bytes, b"mn");
        assert_eq!(file.read_exact_at(13, &mut bytes).unwrap_err().kind(), io::ErrorKind::UnexpectedEof);
        assert_eq!(file.read_exact_at(u64::MAX, &mut bytes).unwrap_err().kind(), io::ErrorKind::InvalidInput);
        assert_eq!((&file).stream_position().unwrap(), 14);
    }

    #[test]
    fn shared_memory_marker_does_not_classify_limits_or_error_text() {
        let limits=memory_limits().unwrap();let counter=Arc::new(AtomicU64::new(limits.shared));
        let shared=reserve_from(&counter,1).err().unwrap();
        assert!(is_shared_memory_pressure(&shared));assert_eq!(counter.load(Ordering::Acquire),limits.shared);
        let single=reserve_from(&counter,limits.single+1).err().unwrap();
        assert!(!is_shared_memory_pressure(&single));
        assert!(!is_shared_memory_pressure(&io::Error::other(shared.to_string())));
        let counter=Arc::new(AtomicU64::new(0));let mut lease=reserve_from(&counter,1).unwrap();
        assert!(!is_shared_memory_pressure(&lease.grow(u64::MAX).unwrap_err()));
        assert_eq!(lease.bytes(),1);assert_eq!(counter.load(Ordering::Acquire),1);
    }
    #[test]
    fn admitted_transfer_is_conserved_across_shared_owner_and_rejection() {
        let counter = Arc::new(AtomicU64::new(0));
        let mut prepared = reserve_from(&counter, 1024).unwrap();
        let value = Arc::new(prepared.split_off(768).unwrap());
        let snapshot = value.clone();
        assert_eq!(counter.load(Ordering::Acquire), 1024);
        assert!(prepared.split_off(257).is_err());
        assert_eq!(prepared.bytes(), 256);
        drop(prepared);
        assert_eq!(counter.load(Ordering::Acquire), 768);
        drop(value);
        assert_eq!(counter.load(Ordering::Acquire), 768, "old snapshot owns its value");
        drop(snapshot);
        assert_eq!(counter.load(Ordering::Acquire), 0);
    }
    #[test]
    fn frame_transfer_failure_releases_partial_recovery_owners() {
        let counter = Arc::new(AtomicU64::new(0));
        let mut admitted = reserve_from(&counter, 4096).unwrap();
        let partial = vec![admitted.split_off(1024).unwrap(), admitted.split_off(2048).unwrap()];
        assert!(admitted.split_off(1025).is_err());
        drop(partial);
        assert_eq!(counter.load(Ordering::Acquire), 1024);
        drop(admitted);
        assert_eq!(counter.load(Ordering::Acquire), 0);
    }
    fn root() -> PathBuf {
        let p =
            std::env::temp_dir().join(format!("anyseek-budget-{:032x}", rand::random::<u128>()));
        fs::create_dir(&p).unwrap();
        p
    }
    #[test]
    fn disk_scan_accepts_retired_entry_without_weakening_capacity() {
        let root = root();
        fs::write(root.join("retained"), [1; 8]).unwrap();
        // Native atomic writes and GC can retire an enumerated file before
        // its metadata handle is opened. Other retained files still count.
        let transient = root.join(".tmp-retired");
        fs::write(&transient, [2; 3]).unwrap();
        SCAN_RETIRE.with(|slot| *slot.borrow_mut() = Some(fs::canonicalize(transient).unwrap()));
        let scope = DiskScope::begin(&root, 8).unwrap();
        assert!(SCAN_RETIRE.with(|slot| slot.borrow().is_none()));
        assert_eq!(scope.disk.ledger.lock().unwrap().used, 8);
        let mut candidate = File::create(root.join("candidate")).unwrap();
        assert!(candidate.write_all(&[3]).is_err());
        drop(candidate);
        drop(scope);
        assert!(DiskScope::begin(&root, 7).is_err());
        fs::remove_dir_all(&root).unwrap();
        assert_eq!(DiskScope::begin(&root, 8).err().unwrap().kind(), io::ErrorKind::NotFound);
    }

    #[test]
    fn concurrent_disk_scan_keeps_charge_for_entry_retired_during_scan() {
        let root = root();
        let first = DiskScope::begin(&root, 11).unwrap();
        let mut retained = File::create(root.join("retained")).unwrap();
        retained.write_all(&[1; 8]).unwrap();
        let transient = root.join(".tmp-retired");
        let mut retired = File::create(&transient).unwrap();
        retired.write_all(&[2; 3]).unwrap();
        drop(retired);
        drop(first);
        SCAN_RETIRE.with(|slot| *slot.borrow_mut() = Some(fs::canonicalize(transient).unwrap()));
        let concurrent = DiskScope::begin_concurrent(&root, 11).unwrap();
        assert!(SCAN_RETIRE.with(|slot| slot.borrow().is_none()));
        assert_eq!(concurrent.disk.ledger.lock().unwrap().used, 11);
        assert!(retained.write_all(&[3]).is_err());
        drop(concurrent);
        let serial = DiskScope::begin(&root, 11).unwrap();
        assert_eq!(serial.disk.ledger.lock().unwrap().used, 8);
        retained.write_all(&[3; 3]).unwrap();
        assert!(retained.write_all(&[4]).is_err());
        drop(retained);
        drop(serial);
        fs::remove_dir_all(root).unwrap();
    }

    #[test]
    fn disk_checks_before_growth_and_rescans_same_live_ledger() {
        let root = root();
        fs::write(root.join("selected"), [0; 8]).unwrap();
        let scope = DiskScope::begin(&root, 20).unwrap();
        let mut file = File::create(root.join("candidate")).unwrap();
        file.write_all(&[1; 8]).unwrap();
        assert!(file.write_all(&[2; 5]).is_err());
        assert_eq!(file.metadata().unwrap().len(), 8);
        assert!(file.set_len(13).is_err());
        assert_eq!(file.metadata().unwrap().len(), 8);
        drop(scope);
        // A surviving handle must charge the refreshed, same ledger.
        fs::remove_file(root.join("selected")).unwrap();
        let next = DiskScope::begin(&root, 20).unwrap();
        file.write_all(&[3; 12]).unwrap();
        assert!(file.write_all(&[4]).is_err());
        assert_eq!(file.metadata().unwrap().len(), 20);
        drop(next);
        drop(file);
        fs::remove_dir_all(root).unwrap();
    }
    #[test]
    fn sibling_files_share_disk_limit_and_failure_keeps_reservation() {
        let root = root();
        let scope = DiskScope::begin(&root, 12).unwrap();
        let barrier = Arc::new(std::sync::Barrier::new(2));
        let mut tasks = Vec::new();
        for n in 0..2 {
            let mut file = File::create(root.join(n.to_string())).unwrap();
            let b = barrier.clone();
            tasks.push(std::thread::spawn(move || {
                b.wait();
                file.write_all(&[1; 8]).is_ok()
            }));
        }
        assert_eq!(
            tasks
                .into_iter()
                .map(|t| usize::from(t.join().unwrap()))
                .sum::<usize>(),
            1
        );
        assert_eq!(scope.disk.ledger.lock().unwrap().used, 8);
        // Removing a file does not itself refund a reservation.
        for e in fs::read_dir(&root).unwrap() {
            fs::remove_file(e.unwrap().path()).unwrap();
        }
        let mut candidate = File::create(root.join("new")).unwrap();
        assert!(candidate.write_all(&[1; 8]).is_err());
        drop(candidate);
        drop(scope);
        fs::remove_dir_all(root).unwrap();
    }
    #[test]
    fn renamed_open_handle_is_conservatively_charged_after_rescan() {
        assert_renamed_open_handle_charge(false);
    }
    #[cfg(not(windows))]
    #[test]
    fn renamed_parent_with_open_handle_is_conservatively_charged_after_rescan() {
        assert_renamed_open_handle_charge(true);
    }
    fn assert_renamed_open_handle_charge(rename_parent: bool) {
        let root = root();
        fs::create_dir(root.join("prepared")).unwrap();
        let scope = DiskScope::begin(&root, 16).unwrap();
        let mut file = File::create(root.join("prepared/data")).unwrap();
        file.write_all(&[1; 4]).unwrap();
        if rename_parent {
            fs::rename(root.join("prepared"), root.join("selected")).unwrap();
        } else {
            // Windows rejects renaming a directory with an open child. Moving
            // the shared-delete file preserves the same stale-path accounting
            // case without requiring that unsupported directory operation.
            fs::create_dir(root.join("selected")).unwrap();
            fs::rename(root.join("prepared/data"), root.join("selected/data")).unwrap();
        }
        drop(scope);
        let scope = DiskScope::begin(&root, 16).unwrap();
        file.write_all(&[2; 4]).unwrap();
        // Alias accounting can reject early but must never undercharge.
        assert_eq!(scope.disk.ledger.lock().unwrap().used, 12);
        assert!(file.write_all(&[3; 5]).is_err());
        assert_eq!(fs::metadata(root.join("selected/data")).unwrap().len(), 8);
        drop(file);
        drop(scope);
        fs::remove_dir_all(root).unwrap();
    }
    #[test]
    fn memory_configuration_rejects_unbounded_or_inconsistent_limits() {
        assert!(MemoryLimits::parse(None, None).is_ok());
        assert!(MemoryLimits::parse(Some("536870912".into()), Some("1073741824".into())).is_ok());
        for (single, shared) in [("0", "1073741824"), ("1073741824", "536870912"), ("bad", "1073741824"), ("1073741824", "18446744073709551615")] {
            assert!(MemoryLimits::parse(Some(single.into()), Some(shared.into())).is_err());
        }
    }
    #[test]
    fn memory_admission_rejects_overflow_and_releases() {
        let counter = Arc::new(AtomicU64::new(0));
        let before = 0;
        assert!(reserve_from(&counter, BUILD_MEMORY + 1).is_err());
        let lease = reserve_from(&counter, 123).unwrap();
        assert_eq!(counter.load(Ordering::Acquire), before + 123);
        drop(lease);
        assert_eq!(counter.load(Ordering::Acquire), before);
        let mut leases = Vec::new();
        while let Ok(lease) = reserve_from(&counter, BUILD_MEMORY) {
            leases.push(lease);
        }
        assert!(!leases.is_empty());
        assert!(reserve_from(&counter, BUILD_MEMORY).is_err());
        drop(leases);
        assert_eq!(counter.load(Ordering::Acquire), before);
    }
    #[test]
    fn concurrent_rescan_preserves_inflight_charge_and_serial_rescan_refunds_retired_files() {
        let root=root();
        let first=DiskScope::begin(&root,8).unwrap();
        let mut retained=File::create(root.join("retained")).unwrap();
        retained.write_all(&[1]).unwrap();
        let retired=File::create(root.join("retired")).unwrap();
        // A writer charges before its OS write. Its reserved end can be newer
        // than the scan's physical metadata, including a not-yet-written file.
        retired.charge(7).unwrap();
        drop(first);
        let concurrent=DiskScope::begin_concurrent(&root,8).unwrap();
        assert_eq!(concurrent.disk.ledger.lock().unwrap().used,8);
        let mut rejected=File::create(root.join("candidate")).unwrap();
        assert!(rejected.write_all(&[2]).is_err());
        drop(rejected);drop(retired);
        fs::remove_file(root.join("retired")).unwrap();
        drop(concurrent);
        let serial=ensure_scope(&root,8).unwrap().expect("old open handles are not an active build");
        let mut candidate=File::create(root.join("candidate")).unwrap();
        candidate.write_all(&[3;7]).unwrap();
        assert_eq!(serial.disk.ledger.lock().unwrap().used,8);
        drop(candidate);drop(retained);drop(serial);fs::remove_dir_all(root).unwrap();
    }
}

// Synchronous, thread-local fault injection: no global budget mutation and no
// interference with unrelated workers. A failed reservation never charges bytes.
#[cfg(test)]
thread_local! {static PROOF_REFUSAL:std::cell::Cell<Option<(usize,bool)>>=const {std::cell::Cell::new(None)};}
#[cfg(test)]
fn proof_refusal_for_test()->bool {
    PROOF_REFUSAL.with(|state|match state.get(){
        Some((0,false))=>{state.set(Some((0,true)));true},
        Some((left,false))=>{state.set(Some((left-1,false)));false},
        _=>false,
    })
}
#[cfg(test)]
pub(crate) fn refuse_shared_at_for_test<T>(ordinal:usize,run:impl FnOnce()->T)->(T,bool){
    struct Reset(Option<(usize,bool)>);
    impl Drop for Reset {fn drop(&mut self){PROOF_REFUSAL.with(|s|s.set(self.0));}}
    let reset=Reset(PROOF_REFUSAL.with(|s|s.replace(Some((ordinal,false)))));
    let value=run();let hit=PROOF_REFUSAL.with(|s|s.get().unwrap().1);
    drop(reset);(value,hit)
}
