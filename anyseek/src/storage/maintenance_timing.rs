//! Opt-in checkpoint attribution for local benchmarks. Numeric diagnostics only.
use std::{
    cell::Cell,
    time::{Instant, SystemTime, UNIX_EPOCH},
};

pub(crate) const TARGET: &str = "anyseek_maintenance_attribution";

pub(crate) fn enabled() -> bool {
    log::log_enabled!(target: TARGET, log::Level::Debug)
}

pub(crate) fn query_dispatch(request_id: Option<&str>, queued: Option<Instant>) {
    if let (Some(request_id), Some(queued)) = (request_id, queued) {
        log::debug!(
            target: TARGET,
            "record_query_dispatch_attribution request_id={request_id} worker_queue_us={}",
            queued.elapsed().as_micros()
        );
    }
}

#[derive(Clone, Copy, Default)]
struct Counters {
    read_ops: u64,
    read_wall_ns: u128,
    payload_lock_wall_ns: u128,
}

thread_local! {
    static COUNTERS: Cell<Option<Counters>> = const { Cell::new(None) };
}

fn time<T>(work: impl FnOnce() -> T, add: impl FnOnce(&mut Counters, u128)) -> T {
    if COUNTERS.get().is_none() {
        return work();
    }
    let start = Instant::now();
    let result = work();
    let mut counts = COUNTERS.get().expect("synchronous timing scope");
    add(&mut counts, start.elapsed().as_nanos());
    COUNTERS.set(Some(counts));
    result
}

pub(super) fn file_read<T>(work: impl FnOnce() -> T) -> T {
    time(work, |counts, ns| {
        counts.read_ops += 1;
        counts.read_wall_ns += ns;
    })
}

pub(super) fn payload_lock<T>(work: impl FnOnce() -> T) -> T {
    time(work, |counts, ns| counts.payload_lock_wall_ns += ns)
}

// Sample actual CPU execution time on the same OS thread, not a scheduler
// snapshot whose accounting may lag until the thread is descheduled.
fn thread_cpu_ns() -> Option<u64> {
    #[cfg(target_os = "linux")]
    {
        use rustix::time::{ClockId, clock_gettime};
        let cpu = clock_gettime(ClockId::ThreadCPUTime);
        u64::try_from(cpu.tv_sec)
            .ok()?
            .checked_mul(1_000_000_000)?
            .checked_add(u64::try_from(cpu.tv_nsec).ok()?)
    }
    #[cfg(not(target_os = "linux"))]
    {
        None
    }
}

pub(crate) fn wall_us() -> u128 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map_or(0, |time| time.as_micros())
}

pub(crate) struct Checkpoint {
    seq: u64,
    wait: Option<Instant>,
}

impl Checkpoint {
    pub(crate) fn new(seq: u64) -> Self {
        Self {
            seq,
            wait: enabled().then(Instant::now),
        }
    }

    // Construct and drop only inside the same synchronous encoding closure;
    // never place this guard across an await or send it to a different thread.
    pub(crate) fn start(&self) -> Option<Measure> {
        let before_work = self.wait?;
        let queued_us = before_work.elapsed().as_micros();
        let previous = COUNTERS.replace(Some(Counters::default()));
        let started = Instant::now();
        let begin_unix_us = wall_us();
        Some(Measure {
            seq: self.seq,
            queued_us,
            started,
            begin_unix_us,
            cpu: thread_cpu_ns(),
            previous,
            _same_thread: std::marker::PhantomData,
        })
    }
}

pub(crate) struct Measure {
    seq: u64,
    queued_us: u128,
    started: Instant,
    begin_unix_us: u128,
    cpu: Option<u64>,
    previous: Option<Counters>,
    _same_thread: std::marker::PhantomData<std::rc::Rc<()>>,
}

impl Drop for Measure {
    fn drop(&mut self) {
        let ending_cpu = thread_cpu_ns();
        let elapsed = self.started.elapsed().as_micros();
        let end = wall_us();
        let cpu = self
            .cpu
            .zip(ending_cpu)
            .and_then(|(before, after)| after.checked_sub(before))
            .map_or_else(|| "unavailable".into(), |ns| (ns / 1_000).to_string());
        let counts = COUNTERS.replace(self.previous).unwrap_or_default();
        log::debug!(
            target: TARGET,
            "record_checkpoint_attribution seq={} begin_unix_us={} end_unix_us={end} queue_wall_us={} work_wall_us={elapsed} thread_cpu_us={cpu} seek_read_calls={} seek_read_wall_us={} payload_lock_wall_us={}",
            self.seq,
            self.begin_unix_us,
            self.queued_us,
            counts.read_ops,
            counts.read_wall_ns / 1_000,
            counts.payload_lock_wall_ns / 1_000,
        );
    }
}

pub(crate) struct Query<'a> {
    request_id: Option<&'a str>,
    phase: Option<Instant>,
    begin_unix_us: Option<u128>,
    phases: [(&'static str, u128); 4],
    used: usize,
}

impl<'a> Query<'a> {
    pub(crate) fn new(request_id: Option<&'a str>) -> Self {
        let request_id = request_id.filter(|_| enabled());
        Self {
            request_id,
            phase: request_id.map(|_| Instant::now()),
            begin_unix_us: request_id.map(|_| wall_us()),
            phases: [("", 0); 4],
            used: 0,
        }
    }

    pub(crate) fn stop(&mut self, label: &'static str) {
        if let Some(start) = self.phase {
            let now = Instant::now();
            self.phases[self.used] = (label, now.duration_since(start).as_micros());
            self.used += 1;
            self.phase = Some(now);
        }
    }
}

impl Drop for Query<'_> {
    fn drop(&mut self) {
        if let (Some(request_id), Some(begin)) = (self.request_id, self.begin_unix_us) {
            let mut line = format!("record_query_attribution request_id={request_id} begin_unix_us={begin}");
            for (label, elapsed) in &self.phases[..self.used] {
                use std::fmt::Write;
                let _ = write!(line, " {label}={elapsed}");
            }
            log::debug!(target: TARGET, "{line}");
        }
    }
}
