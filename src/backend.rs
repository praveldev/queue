//! Where jobs are kept, as the queue and the worker see it.
//!
//! Every step is atomic, so a process that dies, or a connection that drops, does so before a step or after it:
//!
//! | Step | Before | After, with the answer lost |
//! |---|---|---|
//! | `add` | Nothing is stored. The caller gets an error, after one more try | Stored. The second try finds the id and adds nothing |
//! | `take`, also of due delayed jobs | The job waits. If the marker is gone, an idle worker asks within 5 seconds | The job is active and nobody runs it. The worker asks again with the same tokens and gets it. If it died: its lock lapses and `recover` gives it back |
//! | `renew` | The lock lapses at its old time: the job runs again | The lock lapses later, at most one lock duration |
//! | `finish`, completed | The attempt ran and nobody knows: the lock lapses and the job **runs again** | Done. A second call changes nothing |
//! | `finish`, retry or failed | As above | Stored, with the error. A second call changes nothing |
//! | `take` that ends attempts too | The rows of `take` and `finish` for each job | As in both rows. The worker sends each end again by `finish`, and asks again with the same tokens: neither changes what the other did |
//! | `finish`, release (shutdown) | The lock lapses, which counts as a stall | Waits again, nothing used up |
//! | `recover` | The next worker that looks finds the job | Moved. Only the log line is lost |
//! | `retry`, `remove` | Nothing happened | Done. Repeating it gives `NotFound` |
//!
//! So a job leaves the store in three ways only: an attempt succeeded, `remove`, or the end of a store in memory.

use std::time::{Duration, SystemTime};

use pravel::BoxFuture;

use crate::queue::{Backoff, FailedJob, JobCounts, QueueError};

/// How long a process counts as a worker after its last sign of life (QU-10).
pub(crate) const SIGN_OF_LIFE: Duration = Duration::from_secs(30);

/// Returns a time in milliseconds, the unit of every store.
pub(crate) fn millis(time: Duration) -> u64 {
    u64::try_from(time.as_millis()).unwrap_or(u64::MAX)
}

/// Returns the error of a job that lost its worker for the last time (QU-15). `recover.lua` writes the same.
pub(crate) fn lapsed_text(times: u32) -> String {
    let unit = if times == 1 { "time" } else { "times" };
    format!("the worker stopped responding {times} {unit}")
}

/// Prevents implementing [`QueueBackend`] outside this crate.
pub(crate) mod sealed {
    /// Marker implemented by the backends of this crate.
    pub trait Sealed {}
}

/// A job to store. No `Debug`: a payload is never logged (SEC-3).
#[derive(Clone)]
pub struct NewJob {
    /// The id, chosen by the caller or generated before the first try, so that a repeated call adds nothing.
    pub id: String,
    /// The payload as JSON.
    pub data: String,
    /// How often the job is tried in all, at least 1.
    pub attempts: u32,
    /// The pause between attempts.
    pub backoff: Backoff,
    /// A lower number goes first.
    pub priority: u8,
    /// How long to wait before the first attempt.
    pub delay: Duration,
    /// How long the id stays taken after completion.
    pub keep: Duration,
}

/// What storing a job did.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct AddOutcome {
    /// `false` when a job with this id was there already.
    pub is_new: bool,
    /// How many processes gave a sign of life lately for this queue.
    pub workers: u64,
}

/// A job that a worker took. No `Debug`, as for [`NewJob`].
#[derive(Clone)]
pub struct Claim {
    /// The id of the job.
    pub id: String,
    /// The payload as JSON.
    pub data: String,
    /// The number of this attempt, from 1.
    pub attempt: u32,
    /// How often the job may be tried in all.
    pub attempts: u32,
    /// The pause between attempts.
    pub backoff: Backoff,
    /// The lock token of this attempt: every later write names it.
    pub token: String,
    /// When the job was added.
    pub created: SystemTime,
}

/// An attempt that ended, to be stored by [`QueueBackend::take`].
#[derive(Clone)]
pub struct Ending {
    /// The id of the job.
    pub id: String,
    /// The lock token of the attempt.
    pub token: String,
    /// How it ended.
    pub end: End,
}

/// What a worker got in one call.
#[derive(Clone, Default)]
pub struct Taken {
    /// Whether each of the attempts was ended, as [`QueueBackend::finish`] returns it.
    pub ended: Vec<bool>,
    /// The jobs, which are active now.
    pub jobs: Vec<Claim>,
    /// How long until asking again makes sense: zero when jobs still wait, else until the next delayed job is due, when
    /// there is one.
    pub next_due: Option<Duration>,
}

/// How an attempt ended.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum End {
    /// The job is done.
    Completed,
    /// The attempt failed and the job waits for the next one.
    Retry {
        /// How long to wait.
        after: Duration,
        /// Why the attempt failed.
        error: String,
    },
    /// The job failed for good.
    Failed {
        /// Why.
        error: String,
    },
    /// The worker gives the job back without an attempt used.
    Release,
}

/// A job whose lock had lapsed.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Lapsed {
    /// The id of the job.
    pub id: String,
    /// `true` when it was given up, `false` when it waits again.
    pub failed: bool,
}

/// Where jobs are kept. Sealed: a public name only so that a test can replace it. Object-safe, with `BoxFuture`.
///
/// Every method that changes a job is one atomic step: a Lua script in Redis, one lock of the store in memory.
pub trait QueueBackend: sealed::Sealed + Send + Sync + 'static {
    /// Stores a job unless its id is taken, and wakes a worker.
    #[doc(hidden)]
    fn add<'a>(
        &'a self,
        queue: &'a str,
        job: NewJob,
    ) -> BoxFuture<'a, Result<AddOutcome, QueueError>>;

    /// Ends each attempt of `ends` as `finish` does. Then moves due delayed jobs to the waiting ones, takes up to `tokens.len()` jobs for `worker`, and gives each
    /// the token at its position. Notes that `worker` is alive. An answer may hold fewer jobs than there are, so that
    /// it is not too large to arrive. `call` is the number of the call, from 1, higher for each new set of tokens. After an
    /// error, a call with the same number and tokens gives the jobs that already have them, and no others; the ends are
    /// then for `finish`.
    #[doc(hidden)]
    fn take<'a>(
        &'a self,
        queue: &'a str,
        worker: &'a str,
        ends: Vec<Ending>,
        call: u64,
        tokens: Vec<String>,
        lock: Duration,
    ) -> BoxFuture<'a, Result<Taken, QueueError>>;

    /// Extends the lock of each `(id, token)` whose token still matches. Returns whether each one did.
    #[doc(hidden)]
    fn renew<'a>(
        &'a self,
        queue: &'a str,
        worker: &'a str,
        jobs: Vec<(String, String)>,
        lock: Duration,
    ) -> BoxFuture<'a, Result<Vec<bool>, QueueError>>;

    /// Ends an attempt. Returns `false`, and changes nothing, when the token is not the current one of the job.
    /// `lock` limits the wait for the answer.
    #[doc(hidden)]
    fn finish<'a>(
        &'a self,
        queue: &'a str,
        id: &'a str,
        token: &'a str,
        end: End,
        lock: Duration,
    ) -> BoxFuture<'a, Result<bool, QueueError>>;

    /// Gives back up to 100 jobs whose lock has lapsed, or fails those that lapsed more than `max_stalled` times.
    #[doc(hidden)]
    fn recover<'a>(
        &'a self,
        queue: &'a str,
        max_stalled: u32,
    ) -> BoxFuture<'a, Result<Vec<Lapsed>, QueueError>>;

    /// Runs a failed job again with all its attempts. Returns `false` when there is no such failed job.
    #[doc(hidden)]
    fn retry<'a>(&'a self, queue: &'a str, id: &'a str) -> BoxFuture<'a, Result<bool, QueueError>>;

    /// Removes a job that is not running. Returns `false` when there is none or it is running.
    #[doc(hidden)]
    fn remove<'a>(&'a self, queue: &'a str, id: &'a str)
    -> BoxFuture<'a, Result<bool, QueueError>>;

    /// Counts the jobs of a queue.
    #[doc(hidden)]
    fn counts<'a>(&'a self, queue: &'a str) -> BoxFuture<'a, Result<JobCounts, QueueError>>;

    /// Lists failed jobs, the latest first.
    #[doc(hidden)]
    fn failed<'a>(
        &'a self,
        queue: &'a str,
        limit: usize,
    ) -> BoxFuture<'a, Result<Vec<FailedJob>, QueueError>>;

    /// Waits until a job may be ready in one of `queues`, or `limit` has passed. It is a hint, not a promise:
    /// the caller asks with `take`. Not a state change.
    #[doc(hidden)]
    fn wait<'a>(
        &'a self,
        queues: &'a [String],
        limit: Duration,
    ) -> BoxFuture<'a, Result<(), QueueError>>;

    /// Releases the connection. Warns about jobs that a store in memory loses.
    #[doc(hidden)]
    fn close(&self) -> BoxFuture<'_, ()>;
}
