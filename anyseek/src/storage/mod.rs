//! Local journal and SQLite/object persistence primitives. Authenticated heads
//! select committed bytes; mmap indexes never act as independent commit witnesses.

pub(crate) mod journal;
pub(crate) mod authority;
pub(crate) mod sqlite_authority;
pub(crate) mod s3_compatible;
pub(crate) mod verified_cache;
pub(crate) mod object_log;
mod platform;

pub(crate) mod partition;

pub(crate) mod segment;

pub(crate) mod payload_pool;

pub(crate) mod build_budget;

#[cfg(feature = "maintenance-diagnostics")]
pub(crate) mod maintenance_timing;

pub(crate) mod object_keys;

// Component of the local record checkpoint. Production integration is tracked in #224.
#[allow(dead_code, reason = "the checkpoint component is exercised independently before #224 integration")]
pub(crate) mod disk_records;
