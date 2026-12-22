//! Where the jobs are kept and how they are worked on (`BullRootModuleOptions`).

use std::{fmt, time::Duration};

use crate::address;

/// The shortest lock. A lock is renewed at a third of it, and [`answer_wait`] ends the wait for that answer after a
/// fifth, so that a lost answer leaves time for another try.
pub(crate) const MIN_LOCK: Duration = Duration::from_secs(5);

/// Returns how long a call that keeps or ends an attempt waits for its answer, for locks of `lock`: a fifth of it.
pub(crate) fn answer_wait(lock: Duration) -> Duration {
    lock / 5
}

/// The longest time that is counted with: longer ones count as this (QU-12).
pub(crate) const YEAR: Duration = Duration::from_secs(365 * 24 * 60 * 60);

/// Where the jobs are kept.
#[derive(Clone)]
pub(crate) enum Store {
    /// Redis 6.2 or later, or Valkey, at this URL. The URL may hold a password: it is never shown.
    Redis(String),
    /// The memory of this process.
    Memory,
}

/// Where the jobs are kept, and how they are worked on (`BullRootModuleOptions`).
#[derive(Clone)]
pub struct QueueOptions {
    pub(crate) store: Store,
    pub(crate) prefix: Option<String>,
    pub(crate) lock: Duration,
    pub(crate) max_stalled: u32,
    pub(crate) max_job_size: usize,
}

impl QueueOptions {
    /// Starts with the defaults for `store`.
    fn with(store: Store) -> Self {
        Self {
            store,
            prefix: None,
            lock: Duration::from_secs(30),
            max_stalled: 1,
            max_job_size: 1024 * 1024,
        }
    }

    /// Keeps the jobs in Redis 6.2 or later, or Valkey (`connection`). A URL that is not valid, or a server that
    /// cannot be reached, ends the start of the application. `rediss://` needs the feature `tls`.
    pub fn redis(url: impl Into<String>) -> Self {
        Self::with(Store::Redis(url.into()))
    }

    /// Keeps the jobs in this process: for development and tests. They are lost when it ends.
    pub fn memory() -> Self {
        Self::with(Store::Memory)
    }

    /// Separates applications that share a Redis (`prefix`). Default: none.
    pub fn prefix(mut self, prefix: impl Into<String>) -> Self {
        self.prefix = Some(prefix.into());
        self
    }

    /// Sets how long a job stays with a worker that gives no sign of life (`lockDuration`). Default 30 seconds, at
    /// least 5: a shorter period counts as 5 seconds.
    pub fn lock_duration(mut self, period: Duration) -> Self {
        self.lock = period.clamp(MIN_LOCK, YEAR);
        self
    }

    /// Sets how often a job may lose its worker before it counts as failed (`maxStalledCount`). Default 1.
    pub fn max_stalled(mut self, count: u32) -> Self {
        self.max_stalled = count;
        self
    }

    /// Sets the largest payload in bytes of JSON. Default 1 MiB.
    pub fn max_job_size(mut self, bytes: usize) -> Self {
        self.max_job_size = bytes;
        self
    }
}

impl fmt::Debug for QueueOptions {
    /// Shows the store as scheme, host and port, never a user or a password (SEC-2).
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        let store = match &self.store {
            Store::Redis(url) => address::describe(url),
            Store::Memory => "memory".to_owned(),
        };
        f.debug_struct("QueueOptions")
            .field("store", &store)
            .field("prefix", &self.prefix)
            .field("lock", &self.lock)
            .field("max_stalled", &self.max_stalled)
            .field("max_job_size", &self.max_job_size)
            .finish()
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    /// The lock is never shorter than five seconds, and `Debug` hides the credentials of the URL (SEC-2).
    #[test]
    fn lock_has_a_floor_and_debug_hides_credentials() {
        let options = QueueOptions::redis("redis://user:s3cret@cache:6379/1")
            .lock_duration(Duration::from_secs(1))
            .prefix("shop");
        assert_eq!(options.lock, MIN_LOCK);
        let shown = format!("{options:?}");
        assert!(shown.contains("redis://cache:6379"), "{shown}");
        assert!(
            !shown.contains("s3cret") && !shown.contains("user"),
            "{shown}"
        );
    }
}
