//! Jobs in the memory of this process, for development and tests.
//!
//! Each method does what the script of the same name does in Redis, under one lock.

use std::{
    collections::{BTreeMap, BTreeSet, HashMap},
    fmt,
    sync::{Mutex, MutexGuard, PoisonError},
    time::{Duration, SystemTime},
};

use pravel::BoxFuture;
use tokio::{sync::Notify, time::Instant};

use crate::{
    backend::{
        AddOutcome, Claim, End, Ending, Lapsed, NewJob, QueueBackend, SIGN_OF_LIFE, Taken,
        lapsed_text, millis, sealed,
    },
    queue::{Backoff, FailedJob, JobCounts, QueueError},
};

/// Where a job is, with its score there: its place in the queue, or a time in milliseconds.
#[derive(Clone, Copy, PartialEq, Eq)]
enum State {
    Waiting,
    Delayed(u64),
    Active(u64),
    Failed(u64),
    Completed(u64),
}

/// A stored job.
struct Stored {
    data: String,
    state: State,
    /// The place among the waiting jobs, which never changes (QU-4).
    score: u64,
    attempts: u32,
    made: u32,
    backoff: Backoff,
    keep: u64,
    stalled: u32,
    token: Option<String>,
    created: u64,
    error: String,
}

/// Jobs in the order of their score, then of their id, as in a sorted set of Redis.
type Ranked = BTreeSet<(u64, String)>;

/// One queue.
#[derive(Default)]
struct Jobs {
    all: HashMap<String, Stored>,
    waiting: Ranked,
    delayed: Ranked,
    active: Ranked,
    failed: Ranked,
    completed: Ranked,
    added: u64,
    /// Set while something may be ready.
    marked: bool,
    /// When the sign of life of each worker lapses.
    workers: HashMap<String, u64>,
}

impl Jobs {
    /// Returns the set of a state, and the score in it.
    fn set(&mut self, state: State, place: u64) -> (&mut Ranked, u64) {
        match state {
            State::Waiting => (&mut self.waiting, place),
            State::Delayed(due) => (&mut self.delayed, due),
            State::Active(lapses) => (&mut self.active, lapses),
            State::Failed(at) => (&mut self.failed, at),
            State::Completed(ends) => (&mut self.completed, ends),
        }
    }

    /// Moves a job to another state. Does nothing when there is no such job.
    fn put(&mut self, id: &str, state: State) {
        let Some(job) = self.all.get_mut(id) else {
            return;
        };
        let (old, place) = (std::mem::replace(&mut job.state, state), job.score);
        let (set, score) = self.set(old, place);
        set.remove(&(score, id.to_owned()));
        let (set, score) = self.set(state, place);
        set.insert((score, id.to_owned()));
        self.marked |= matches!(state, State::Waiting | State::Delayed(_));
    }

    /// Deletes a job.
    fn delete(&mut self, id: &str) {
        if let Some(job) = self.all.remove(id) {
            let (set, score) = self.set(job.state, job.score);
            set.remove(&(score, id.to_owned()));
        }
    }

    /// Forgets what has expired: ids of completed jobs, and workers.
    fn expire(&mut self, now: u64) {
        for id in ids_until(&self.completed, now, usize::MAX) {
            self.delete(&id);
        }
        self.workers.retain(|_, lapses| *lapses > now);
    }

    /// Notes that a worker is alive.
    fn alive(&mut self, worker: &str, now: u64) {
        self.workers
            .insert(worker.to_owned(), now + millis(SIGN_OF_LIFE));
    }

    /// Returns the job that the holder of `token` works on.
    fn held(&mut self, id: &str, token: &str) -> Option<&mut Stored> {
        self.all
            .get_mut(id)
            .filter(|job| job.token.as_deref() == Some(token))
    }

    /// Ends an attempt; see [`QueueBackend::finish`].
    fn finish(&mut self, id: &str, token: &str, end: End, now: u64) -> bool {
        let Some(job) = self.held(id, token) else {
            return false;
        };
        job.token = None;
        let state = match end {
            End::Completed => {
                job.data = String::new();
                State::Completed(now + job.keep)
            }
            End::Release => State::Waiting,
            End::Retry { after, error } => {
                job.made += 1;
                job.error = error;
                match millis(after) {
                    0 => State::Waiting,
                    after => State::Delayed(now + after),
                }
            }
            End::Failed { error } => {
                job.made += 1;
                job.error = error;
                State::Failed(now)
            }
        };
        self.put(id, state);
        true
    }
}

/// Returns the ids whose score is at most `limit`, the lowest first, at most `count`.
fn ids_until(set: &Ranked, limit: u64, count: usize) -> Vec<String> {
    set.iter()
        .take_while(|(score, _)| *score <= limit)
        .take(count)
        .map(|(_, id)| id.clone())
        .collect()
}

/// Jobs in the memory of this process, on the clock of Tokio (QU-22). They are lost when it ends. In a test, put one
/// in place of Redis with `.override_provider::<dyn QueueBackend>()`.
pub struct MemoryBackend {
    queues: Mutex<BTreeMap<String, Jobs>>,
    /// Tells those that wait to look at the markers.
    wake: Notify,
    /// The time when the store was created, on both clocks.
    started: (Instant, u64),
}

impl MemoryBackend {
    /// Creates an empty store.
    pub fn new() -> Self {
        let epoch = SystemTime::now()
            .duration_since(SystemTime::UNIX_EPOCH)
            .unwrap_or_default();
        Self {
            queues: Mutex::new(BTreeMap::new()),
            wake: Notify::new(),
            started: (Instant::now(), millis(epoch)),
        }
    }

    /// Returns the time in milliseconds since 1970.
    fn now(&self) -> u64 {
        self.started.1 + millis(self.started.0.elapsed())
    }

    /// Locks the queues. Poison is ignored: no step leaves them half changed.
    fn lock(&self) -> MutexGuard<'_, BTreeMap<String, Jobs>> {
        self.queues.lock().unwrap_or_else(PoisonError::into_inner)
    }

    /// Runs one step on a queue, at one time, and wakes those that wait when it left something.
    fn step<R>(&self, queue: &str, step: impl FnOnce(&mut Jobs, u64) -> R) -> R {
        let now = self.now();
        let mut queues = self.lock();
        let jobs = queues.entry(queue.to_owned()).or_default();
        jobs.expire(now);
        let result = step(jobs, now);
        if jobs.marked {
            self.wake.notify_waiters();
        }
        result
    }

    /// Takes the marker of one of `queues`, as `BZPOPMIN` does. Returns whether there was one.
    fn take_marker(&self, queues: &[String]) -> bool {
        let mut all = self.lock();
        queues.iter().any(|queue| {
            all.get_mut(queue)
                .is_some_and(|jobs| std::mem::take(&mut jobs.marked))
        })
    }
}

impl Default for MemoryBackend {
    /// Creates an empty store.
    fn default() -> Self {
        Self::new()
    }
}

impl fmt::Debug for MemoryBackend {
    /// Shows the name of the type only: payloads are not logged (SEC-3).
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("MemoryBackend").finish_non_exhaustive()
    }
}

impl sealed::Sealed for MemoryBackend {}

/// Wraps the result of a step, which is there at once.
fn ready<'a, R: Send + 'a>(result: R) -> BoxFuture<'a, Result<R, QueueError>> {
    Box::pin(std::future::ready(Ok(result)))
}

impl QueueBackend for MemoryBackend {
    /// Stores the job unless its id is taken.
    fn add<'a>(
        &'a self,
        queue: &'a str,
        job: NewJob,
    ) -> BoxFuture<'a, Result<AddOutcome, QueueError>> {
        ready(self.step(queue, |jobs, now| {
            let workers = jobs.workers.len() as u64;
            if jobs.all.contains_key(&job.id) {
                return AddOutcome {
                    is_new: false,
                    workers,
                };
            }
            jobs.added += 1;
            let state = match millis(job.delay) {
                0 => State::Waiting,
                delay => State::Delayed(now + delay),
            };
            let stored = Stored {
                data: job.data,
                state,
                score: (u64::from(job.priority) << 45) + jobs.added,
                attempts: job.attempts,
                made: 0,
                backoff: job.backoff,
                keep: millis(job.keep),
                stalled: 0,
                token: None,
                created: now,
                error: String::new(),
            };
            jobs.all.insert(job.id.clone(), stored);
            jobs.put(&job.id, state);
            AddOutcome {
                is_new: true,
                workers,
            }
        }))
    }

    /// Ends attempts, moves due jobs and hands out the first waiting ones.
    fn take<'a>(
        &'a self,
        queue: &'a str,
        worker: &'a str,
        ends: Vec<Ending>,
        _call: u64,
        tokens: Vec<String>,
        lock: Duration,
    ) -> BoxFuture<'a, Result<Taken, QueueError>> {
        ready(self.step(queue, |jobs, now| {
            let ended = ends
                .into_iter()
                .map(|Ending { id, token, end }| jobs.finish(&id, &token, end, now))
                .collect();
            jobs.expire(now);
            jobs.alive(worker, now);
            for id in ids_until(&jobs.delayed, now, usize::MAX) {
                jobs.put(&id, State::Waiting);
            }
            let wanted = tokens.len();
            let mut taken = Taken {
                ended,
                ..Taken::default()
            };
            for (token, id) in tokens
                .into_iter()
                .zip(ids_until(&jobs.waiting, u64::MAX, wanted))
            {
                jobs.put(&id, State::Active(now + millis(lock)));
                if let Some(job) = jobs.all.get_mut(&id) {
                    job.token = Some(token.clone());
                    taken.jobs.push(Claim {
                        id,
                        data: job.data.clone(),
                        attempt: job.made + 1,
                        attempts: job.attempts,
                        backoff: job.backoff,
                        token,
                        created: SystemTime::UNIX_EPOCH + Duration::from_millis(job.created),
                    });
                }
            }
            taken.next_due = jobs
                .delayed
                .first()
                .map(|(due, _)| Duration::from_millis(due.saturating_sub(now)));
            if !jobs.waiting.is_empty() {
                taken.next_due = Some(Duration::ZERO);
            }
            jobs.marked |= !jobs.waiting.is_empty()
                || (taken.next_due.is_some() && taken.jobs.len() == wanted);
            taken
        }))
    }

    /// Extends the locks whose token matches.
    fn renew<'a>(
        &'a self,
        queue: &'a str,
        worker: &'a str,
        held: Vec<(String, String)>,
        lock: Duration,
    ) -> BoxFuture<'a, Result<Vec<bool>, QueueError>> {
        ready(self.step(queue, |jobs, now| {
            jobs.alive(worker, now);
            held.iter()
                .map(|(id, token)| {
                    let kept = jobs.held(id, token).is_some();
                    if kept {
                        jobs.put(id, State::Active(now + millis(lock)));
                    }
                    kept
                })
                .collect()
        }))
    }

    /// Ends the attempt when the token matches.
    fn finish<'a>(
        &'a self,
        queue: &'a str,
        id: &'a str,
        token: &'a str,
        end: End,
        _lock: Duration,
    ) -> BoxFuture<'a, Result<bool, QueueError>> {
        ready(self.step(queue, |jobs, now| {
            let ended = jobs.finish(id, token, end, now);
            // An id that is kept for no time is free at once.
            jobs.expire(now);
            ended
        }))
    }

    /// Gives lapsed jobs back, or fails them.
    fn recover<'a>(
        &'a self,
        queue: &'a str,
        max_stalled: u32,
    ) -> BoxFuture<'a, Result<Vec<Lapsed>, QueueError>> {
        ready(self.step(queue, |jobs, now| {
            let mut lapsed = Vec::new();
            for id in ids_until(&jobs.active, now, 100) {
                let Some(job) = jobs.all.get_mut(&id) else {
                    continue;
                };
                job.token = None;
                job.stalled += 1;
                let failed = job.stalled > max_stalled;
                if failed {
                    job.error = lapsed_text(job.stalled);
                }
                jobs.put(
                    &id,
                    if failed {
                        State::Failed(now)
                    } else {
                        State::Waiting
                    },
                );
                lapsed.push(Lapsed { id, failed });
            }
            lapsed
        }))
    }

    /// Lets a failed job wait again, as if it were new.
    fn retry<'a>(&'a self, queue: &'a str, id: &'a str) -> BoxFuture<'a, Result<bool, QueueError>> {
        ready(self.step(queue, |jobs, _| {
            let Some(job) = jobs
                .all
                .get_mut(id)
                .filter(|job| matches!(job.state, State::Failed(_)))
            else {
                return false;
            };
            job.made = 0;
            job.stalled = 0;
            job.error = String::new();
            jobs.put(id, State::Waiting);
            true
        }))
    }

    /// Deletes a job that is not active.
    fn remove<'a>(
        &'a self,
        queue: &'a str,
        id: &'a str,
    ) -> BoxFuture<'a, Result<bool, QueueError>> {
        ready(self.step(queue, |jobs, _| {
            let found = jobs
                .all
                .get(id)
                .is_some_and(|job| !matches!(job.state, State::Active(_)));
            if found {
                jobs.delete(id);
            }
            found
        }))
    }

    /// Counts the jobs.
    fn counts<'a>(&'a self, queue: &'a str) -> BoxFuture<'a, Result<JobCounts, QueueError>> {
        ready(self.step(queue, |jobs, _| JobCounts {
            waiting: jobs.waiting.len() as u64,
            delayed: jobs.delayed.len() as u64,
            active: jobs.active.len() as u64,
            failed: jobs.failed.len() as u64,
            workers: jobs.workers.len() as u64,
        }))
    }

    /// Lists the failed jobs from the end.
    fn failed<'a>(
        &'a self,
        queue: &'a str,
        limit: usize,
    ) -> BoxFuture<'a, Result<Vec<FailedJob>, QueueError>> {
        ready(self.step(queue, |jobs, _| {
            jobs.failed
                .iter()
                .rev()
                .take(limit)
                .filter_map(|(at, id)| {
                    let job = jobs.all.get(id)?;
                    Some(FailedJob::new(
                        id.clone(),
                        job.data.clone(),
                        job.error.clone(),
                        job.made,
                        SystemTime::UNIX_EPOCH + Duration::from_millis(*at),
                    ))
                })
                .collect()
        }))
    }

    /// Waits for a marker.
    fn wait<'a>(
        &'a self,
        queues: &'a [String],
        limit: Duration,
    ) -> BoxFuture<'a, Result<(), QueueError>> {
        Box::pin(async move {
            let marked = async {
                loop {
                    let woken = self.wake.notified();
                    tokio::pin!(woken);
                    // A job that is added after the look at the markers is not missed.
                    woken.as_mut().enable();
                    if self.take_marker(queues) {
                        return;
                    }
                    woken.await;
                }
            };
            // The end of the limit is an answer like any other.
            let _ = tokio::time::timeout(limit, marked).await;
            Ok(())
        })
    }

    /// Warns about the jobs that end with the process (QU-22).
    fn close(&self) -> BoxFuture<'_, ()> {
        let lost: Vec<(usize, String)> = self
            .lock()
            .iter()
            .map(|(name, jobs)| (jobs.all.len() - jobs.completed.len(), format!("`{name}`")))
            .filter(|(count, _)| *count > 0)
            .collect();
        let total: usize = lost.iter().map(|(count, _)| count).sum();
        if total > 0 {
            let queues: Vec<String> = lost
                .iter()
                .map(|(count, name)| format!("{count} of {name}"))
                .collect();
            let jobs = if total == 1 { "job" } else { "jobs" };
            let are = if total == 1 { "is" } else { "are" };
            tracing::warn!("{total} {jobs} in memory {are} lost: {}", queues.join(", "));
        }
        Box::pin(std::future::ready(()))
    }
}
