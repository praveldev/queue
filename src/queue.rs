//! Adding jobs to a queue and looking after them (`Queue`), with the options and errors of it.

use std::{
    collections::HashMap,
    error::Error,
    fmt,
    marker::PhantomData,
    sync::{Arc, Mutex, PoisonError},
    time::{Duration, SystemTime},
};

use pravel::Value;
use tokio::time::Instant;

use crate::{
    JobData,
    backend::{NewJob, QueueBackend},
    options::YEAR,
};

/// How often a queue without a worker is warned about (QU-10).
const WARN_EVERY: Duration = Duration::from_secs(60);

/// How long the id of a completed job stays taken, unless the job says otherwise.
const KEEP_COMPLETED: Duration = Duration::from_secs(60 * 60);

/// The pause between the attempts at a job (`BackoffOptions`). No pause is longer than a year.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub enum Backoff {
    /// The next attempt follows at once.
    #[default]
    None,
    /// The same pause every time.
    Fixed(Duration),
    /// This pause after the first attempt, and twice the last one after each further attempt.
    Exponential(Duration),
}

impl Backoff {
    /// Returns the pause after attempt `attempt`, which counts from 1 (QU-12).
    pub(crate) fn after(self, attempt: u32) -> Duration {
        let pause = match self {
            Self::None => Duration::ZERO,
            Self::Fixed(pause) => pause,
            Self::Exponential(first) => 2_u32
                .checked_pow(attempt.saturating_sub(1))
                .map_or(YEAR, |factor| first.saturating_mul(factor)),
        };
        pause.min(YEAR)
    }
}

/// Options of one job (`JobsOptions`).
#[derive(Debug, Clone)]
pub struct JobOptions {
    delay: Duration,
    attempts: u32,
    backoff: Backoff,
    priority: u8,
    id: Option<String>,
    keep: Duration,
}

impl JobOptions {
    /// Starts with the defaults.
    pub fn new() -> Self {
        Self {
            delay: Duration::ZERO,
            attempts: 1,
            backoff: Backoff::None,
            priority: 0,
            id: None,
            keep: KEEP_COMPLETED,
        }
    }

    /// Waits before the first attempt (`delay`), at most one year.
    pub fn delay(mut self, delay: Duration) -> Self {
        self.delay = delay.min(YEAR);
        self
    }

    /// Sets how often the job is tried in all (`attempts`). Default 1; 0 counts as 1.
    pub fn attempts(mut self, attempts: u32) -> Self {
        self.attempts = attempts.max(1);
        self
    }

    /// Sets the pause between attempts (`backoff`). Default [`Backoff::None`].
    pub fn backoff(mut self, backoff: Backoff) -> Self {
        self.backoff = backoff;
        self
    }

    /// Lets jobs with a lower number go first (`priority`). Default 0, the first.
    pub fn priority(mut self, priority: u8) -> Self {
        self.priority = priority;
        self
    }

    /// Names the job (`jobId`): a second one of the same name is not added while the first is kept. A name has 1 to
    /// 256 bytes without white space and control characters.
    pub fn job_id(mut self, id: impl Into<String>) -> Self {
        self.id = Some(id.into());
        self
    }

    /// Sets how long the name of a completed job stays taken (`removeOnComplete: { age }`), at most one year.
    /// Default one hour.
    pub fn keep_completed(mut self, period: Duration) -> Self {
        self.keep = period.min(YEAR);
        self
    }
}

impl Default for JobOptions {
    /// Equals [`JobOptions::new`]: the defaults are not all zero.
    fn default() -> Self {
        Self::new()
    }
}

/// What `add` did.
#[non_exhaustive]
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Added {
    /// The id of the job.
    pub id: String,
    /// `false` when a job with this id was there already.
    pub is_new: bool,
}

/// How many jobs a queue has (`getJobCounts`), and how many processes work on it.
#[non_exhaustive]
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub struct JobCounts {
    /// Jobs that can run now.
    pub waiting: u64,
    /// Jobs that wait for their delay or for the pause after a failed attempt.
    pub delayed: u64,
    /// Jobs that a worker has.
    pub active: u64,
    /// Jobs that failed for good. They stay until somebody retries or removes them: watch this number.
    pub failed: u64,
    /// Processes that gave a sign of life in the last 30 seconds.
    pub workers: u64,
}

/// A job that failed for good.
#[non_exhaustive]
#[derive(Debug, Clone)]
pub struct FailedJob {
    /// The id of the job.
    pub id: String,
    /// The payload.
    pub data: Value,
    /// Why the last attempt failed.
    pub error: String,
    /// How many attempts ended with an error.
    pub attempts: u32,
    /// When it failed.
    pub failed_at: SystemTime,
}

impl FailedJob {
    /// Creates the view of a stored job, whose payload is shown as text when it is not JSON.
    pub(crate) fn new(
        id: String,
        data: String,
        error: String,
        attempts: u32,
        failed_at: SystemTime,
    ) -> Self {
        Self {
            id,
            data: serde_json::from_str(&data).unwrap_or(Value::String(data)),
            error,
            attempts,
            failed_at,
        }
    }
}

/// Why a call of [`Queue`] failed.
#[non_exhaustive]
#[derive(Debug)]
pub enum QueueError {
    /// The store cannot be reached or did not answer. The job may have been stored: add it again with the same id.
    Unavailable(Box<dyn Error + Send + Sync>),
    /// The payload is not serializable.
    Encode(serde_json::Error),
    /// The payload is larger than `QueueOptions::max_job_size`.
    TooLarge {
        /// The size of the payload in bytes of JSON.
        size: usize,
        /// The limit.
        limit: usize,
    },
    /// An id is 1 to 256 bytes without white space and control characters.
    InvalidId,
    /// There is no such job, or it is not in the state that the call needs.
    NotFound,
}

impl fmt::Display for QueueError {
    /// Writes the text of the error, with that of its source.
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Unavailable(source) => write!(f, "the queue is not available: {source}"),
            Self::Encode(source) => write!(f, "the payload cannot be written as JSON: {source}"),
            Self::TooLarge { size, limit } => write!(
                f,
                "the payload has {size} bytes, and the limit (`max_job_size`) is {limit}"
            ),
            Self::InvalidId => f.write_str(
                "a job id has 1 to 256 bytes without white space and control characters",
            ),
            Self::NotFound => f.write_str("there is no such job, or it is running"),
        }
    }
}

impl Error for QueueError {
    /// Returns the error of the store or of the serializer.
    fn source(&self) -> Option<&(dyn Error + 'static)> {
        match self {
            Self::Unavailable(source) => Some(&**source),
            Self::Encode(source) => Some(source),
            _ => None,
        }
    }
}

/// The rule for queue names, as an error text (QU-X3).
pub(crate) const NAME_RULE: &str = "a queue name has 1 to 64 letters, digits, `-`, `_` or `.`";

/// Tells whether `name` can name a queue.
pub(crate) fn is_queue_name(name: &str) -> bool {
    (1..=64).contains(&name.len())
        && name
            .bytes()
            .all(|b| b.is_ascii_alphanumeric() || matches!(b, b'-' | b'_' | b'.'))
}

/// Tells whether `id` can name a job.
fn is_job_id(id: &str) -> bool {
    (1..=256).contains(&id.len()) && !id.chars().any(|c| c.is_whitespace() || c.is_control())
}

/// Returns 16 random bytes in hex: a job id, a lock token, or the name of a worker. Fails when the system has no
/// random numbers.
pub(crate) fn random_id() -> Result<String, QueueError> {
    let mut bytes = [0_u8; 16];
    getrandom::fill(&mut bytes)
        .map_err(|error| QueueError::Unavailable(error.to_string().into()))?;
    Ok(bytes.iter().map(|byte| format!("{byte:02x}")).collect())
}

/// What the queues of one application share.
pub(crate) struct Shared {
    backend: Arc<dyn QueueBackend>,
    max_job_size: usize,
    /// When each queue without a worker was last warned about.
    warned: Mutex<HashMap<&'static str, Instant>>,
}

impl Shared {
    /// Creates what the queues on `backend` share.
    pub(crate) fn new(backend: Arc<dyn QueueBackend>, max_job_size: usize) -> Arc<Self> {
        Arc::new(Self {
            backend,
            max_job_size,
            warned: Mutex::new(HashMap::new()),
        })
    }

    /// Returns the store.
    #[cfg(test)]
    pub(crate) fn backend(&self) -> &dyn QueueBackend {
        &*self.backend
    }

    /// Warns that nobody works on a queue, at most once a minute (QU-10).
    fn warn_without_worker(&self, queue: &'static str) {
        let now = Instant::now();
        let mut warned = self.warned.lock().unwrap_or_else(PoisonError::into_inner);
        if warned
            .get(queue)
            .is_some_and(|at| now.duration_since(*at) < WARN_EVERY)
        {
            return;
        }
        warned.insert(queue, now);
        tracing::warn!("the queue `{queue}` has no worker: its jobs wait");
    }
}

/// Adds jobs to the queue `T::QUEUE` and looks after them (`@InjectQueue`, `Queue`). Cloning is cheap.
///
/// **A job runs at least once, and it can run twice.** A job that `add` acknowledged runs until one attempt succeeds,
/// its attempts are used up, or it is removed. It runs again when a worker dies or loses Redis after the work and
/// before it could say so. Guard an effect that must happen once with [`Job::id`](crate::Job::id), which is the same
/// in every attempt. Redis keeps the jobs as well as it is configured to: turn on AOF, and set
/// `maxmemory-policy noeviction`.
pub struct Queue<T> {
    shared: Arc<Shared>,
    marker: PhantomData<fn() -> T>,
}

impl<T> Clone for Queue<T> {
    /// Gives another handle on the same queue.
    fn clone(&self) -> Self {
        Self::new(self.shared.clone())
    }
}

impl<T> fmt::Debug for Queue<T> {
    /// Shows the name of the type only.
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("Queue").finish_non_exhaustive()
    }
}

impl<T> Queue<T> {
    /// Creates the handle.
    pub(crate) fn new(shared: Arc<Shared>) -> Self {
        Self {
            shared,
            marker: PhantomData,
        }
    }
}

#[cfg(test)]
impl<T> Queue<T> {
    /// Returns what this queue shares with the others of its application.
    pub(crate) fn shared(&self) -> Arc<Shared> {
        self.shared.clone()
    }
}

impl<T: JobData> Queue<T> {
    /// Returns the store. Fails when the name of the queue is not valid (QU-X3).
    fn backend(&self) -> Result<&dyn QueueBackend, QueueError> {
        if !is_queue_name(T::QUEUE) {
            return Err(QueueError::Unavailable(NAME_RULE.into()));
        }
        Ok(&*self.shared.backend)
    }

    /// Adds a job to run as soon as possible (`add`). When this returns `Ok`, the job is stored. Fails when it cannot
    /// be stored.
    pub async fn add(&self, data: T) -> Result<Added, QueueError> {
        self.add_with(data, JobOptions::new()).await
    }

    /// Adds a job with options (`add` with `JobsOptions`). Fails when it cannot be stored or an option is invalid.
    ///
    /// Without [`JobOptions::job_id`], a caller that repeats a failed call may add the job twice.
    pub async fn add_with(&self, data: T, options: JobOptions) -> Result<Added, QueueError> {
        let backend = self.backend()?;
        let id = match options.id {
            Some(id) if is_job_id(&id) => id,
            Some(_) => return Err(QueueError::InvalidId),
            None => random_id()?,
        };
        let data = serde_json::to_string(&data).map_err(QueueError::Encode)?;
        let (size, limit) = (data.len(), self.shared.max_job_size);
        if size > limit {
            return Err(QueueError::TooLarge { size, limit });
        }
        let job = NewJob {
            id: id.clone(),
            data,
            attempts: options.attempts,
            backoff: options.backoff,
            priority: options.priority,
            delay: options.delay,
            keep: options.keep,
        };
        let outcome = backend.add(T::QUEUE, job).await?;
        if outcome.workers == 0 {
            self.shared.warn_without_worker(T::QUEUE);
        }
        Ok(Added {
            id,
            is_new: outcome.is_new,
        })
    }

    /// Counts the jobs, and the processes that work on them (`getJobCounts`). Fails when the store is not available.
    pub async fn counts(&self) -> Result<JobCounts, QueueError> {
        self.backend()?.counts(T::QUEUE).await
    }

    /// Lists failed jobs, the latest first, at most `limit` (`getFailed`). Fails when the store is not available.
    pub async fn get_failed(&self, limit: usize) -> Result<Vec<FailedJob>, QueueError> {
        self.backend()?.failed(T::QUEUE, limit).await
    }

    /// Runs a failed job again, with all its attempts (`job.retry`). Fails with `NotFound` when it is not failed.
    pub async fn retry(&self, id: &str) -> Result<(), QueueError> {
        let found = self.backend()?.retry(T::QUEUE, id).await?;
        found.then_some(()).ok_or(QueueError::NotFound)
    }

    /// Removes a job that is not running (`remove`). Fails with `NotFound` when there is none, or it is running.
    pub async fn remove(&self, id: &str) -> Result<(), QueueError> {
        let found = self.backend()?.remove(T::QUEUE, id).await?;
        found.then_some(()).ok_or(QueueError::NotFound)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    /// QU-12: the pauses of each kind, and the limit of a year where the doubling would overflow.
    #[test]
    fn backoff_doubles_up_to_a_year() {
        let second = Duration::from_secs(1);
        assert_eq!(Backoff::None.after(3), Duration::ZERO);
        assert_eq!(Backoff::Fixed(second).after(3), second);
        let pauses = [1, 2, 3, 4].map(|n| Backoff::Exponential(second).after(n).as_secs());
        assert_eq!(pauses, [1, 2, 4, 8]);
        assert_eq!(Backoff::Exponential(second).after(31), YEAR);
        assert_eq!(Backoff::Exponential(second).after(u32::MAX), YEAR);
        assert_eq!(Backoff::Fixed(Duration::MAX).after(1), YEAR);
    }

    /// The names of queues (QU-X3) and of jobs.
    #[test]
    fn names_are_checked() {
        for name in ["mail", "a.b-c_D9", &"x".repeat(64)] {
            assert!(is_queue_name(name), "{name}");
        }
        for name in ["", "a b", "a:b", "{a}", "é", &"x".repeat(65)] {
            assert!(!is_queue_name(name), "{name}");
        }
        assert!(is_job_id("welcome:7/é"));
        for id in ["", "a b", "a\u{7}", &"x".repeat(257)] {
            assert!(!is_job_id(id), "{id}");
        }
    }

    /// The defaults of `new` and `Default` are the same, and 0 attempts count as 1.
    #[test]
    fn options_have_their_defaults() {
        assert_eq!(
            format!("{:?}", JobOptions::default()),
            format!("{:?}", JobOptions::new())
        );
        assert_eq!(JobOptions::new().attempts(0).attempts, 1);
    }

    /// QU-2: an id is 16 random bytes in hex.
    #[test]
    fn random_ids_differ() {
        let (a, b) = (random_id().unwrap(), random_id().unwrap());
        assert_eq!((a.len(), a == b), (32, false));
        assert!(a.bytes().all(|b| b.is_ascii_hexdigit()));
    }
}
