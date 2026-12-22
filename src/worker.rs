//! Working on the jobs of an application: taking them, keeping their locks, and stopping without losing one.

use std::{
    collections::HashMap,
    pin::pin,
    sync::{Arc, Mutex, MutexGuard, PoisonError},
    time::Duration,
};

use pravel::{AppError, BoxFuture, ConnectedServer, HandlerRegistry, RunningServer};
use tokio::{
    sync::watch,
    task::JoinSet,
    time::{Instant, sleep, sleep_until},
};

use crate::{
    backend::{Claim, End, Ending, QueueBackend, SIGN_OF_LIFE},
    processor::{Failure, Processor, check},
    queue::{QueueError, random_id},
};

/// The longest an idle worker goes without asking: a marker can be lost with the worker that took it.
const IDLE: Duration = Duration::from_secs(5);

/// The first and the longest pause after the store could not be reached (QU-18).
const PAUSES: (Duration, Duration) = (Duration::from_millis(100), Duration::from_secs(5));

/// How often a store that is away is warned about (QU-18).
const WARN_EVERY: Duration = Duration::from_secs(10);

/// The most jobs asked for, and the most attempts ended, in one call.
const BATCH: usize = 100;

/// How long the end of an attempt waits for the next call that takes jobs, while another one is under way (QU-15b).
const SHARE: Duration = Duration::from_millis(100);

/// How far the shutdown is.
#[derive(Clone, Copy, PartialEq, Eq)]
enum Phase {
    /// Jobs are taken.
    Open,
    /// No more jobs are taken; running ones finish (QU-19).
    Stopping,
    /// Nobody waits any longer: locks are not renewed, and lapse (QU-21).
    Closed,
}

/// Pauses that double, while the store is away.
struct Pause(Duration);

impl Pause {
    /// Starts with the shortest pause.
    fn new() -> Self {
        Self(PAUSES.0)
    }

    /// Returns the pause to make now, and doubles the next one.
    fn next(&mut self) -> Duration {
        let now = self.0;
        self.0 = (now * 2).min(PAUSES.1);
        now
    }
}

/// A job that this process has.
struct Held {
    queue: String,
    id: String,
    handler: &'static str,
    /// When its lock lapses at the latest, unless it is renewed.
    until: Instant,
}

/// An attempt that is over, but not in the store.
struct Ended {
    claim: Claim,
    end: End,
    /// What the log says about a failure, else empty.
    logged: String,
}

/// The slots of a processor, as its loop sees them.
#[derive(Default)]
struct Slots {
    /// The attempts that run, which return how they ended, and the ends that are being sent alone. Both fill a slot.
    jobs: JoinSet<Option<Ended>>,
    /// Attempts whose end goes with the next call that takes jobs.
    ends: Vec<Ended>,
    /// The tokens of a call whose answer was lost: the next call names them again and gets the same jobs. After the
    /// stop request there is one more such call, whose jobs go back.
    tokens: Vec<String>,
    /// The number of the call that these tokens belong to: a higher one for each new set.
    call: u64,
}

/// What became of the end of an attempt.
enum Settled {
    /// The store has it.
    Stored,
    /// The job was given to another worker before (QU-16).
    Late,
    /// An earlier call got no answer, so this one cannot tell whether that one was stored.
    Unclear,
    /// The store was away until the lock had lapsed (QU-18).
    Lost,
}

/// Runs the processors of an application.
pub(crate) struct Workers {
    backend: Arc<dyn QueueBackend>,
    lock: Duration,
    max_stalled: u32,
    phase: watch::Sender<Phase>,
    processors: Mutex<Vec<Arc<Processor>>>,
    /// The jobs of this process by the token of their attempt.
    held: Mutex<HashMap<String, Held>>,
    /// When the store was last warned about.
    warned: Mutex<Option<Instant>>,
}

/// Locks a mutex. Poison is ignored: nothing is left half changed.
fn lock<T>(mutex: &Mutex<T>) -> MutexGuard<'_, T> {
    mutex.lock().unwrap_or_else(PoisonError::into_inner)
}

/// Waits until no more jobs are to be taken.
async fn stopped(phase: &mut watch::Receiver<Phase>) {
    // The sender lives as long as the workers.
    let _ = phase.wait_for(|phase| *phase != Phase::Open).await;
}

impl Workers {
    /// Creates the workers of an application. They have no processors yet.
    pub(crate) fn new(
        backend: Arc<dyn QueueBackend>,
        lock: Duration,
        max_stalled: u32,
    ) -> Arc<Self> {
        Arc::new(Self {
            backend,
            lock,
            max_stalled,
            phase: watch::channel(Phase::Open).0,
            processors: Mutex::new(Vec::new()),
            held: Mutex::new(HashMap::new()),
            warned: Mutex::new(None),
        })
    }

    /// Takes the processors of the application (QU-6). Fails when one is declared wrongly.
    pub(crate) fn register(&self, processors: Vec<Arc<Processor>>) -> Result<(), AppError> {
        check(&processors)?;
        *lock(&self.processors) = processors;
        Ok(())
    }

    /// Takes no more jobs (QU-19).
    pub(crate) fn stop(&self) {
        self.phase.send_if_modified(|phase| {
            let open = *phase == Phase::Open;
            if open {
                *phase = Phase::Stopping;
            }
            open
        });
    }

    /// Gives up the jobs that still run (QU-21), drops the processors, which hold their classes, and closes the store.
    pub(crate) async fn close(&self) {
        self.phase.send_replace(Phase::Closed);
        lock(&self.processors).clear();
        let mut left: Vec<String> = lock(&self.held)
            .values()
            .map(|held| format!("`{}` of `{}` ({})", held.id, held.queue, held.handler))
            .collect();
        left.sort();
        if !left.is_empty() {
            tracing::warn!(
                "these jobs outlived the shutdown and run again when their locks have lapsed: {}",
                left.join(", ")
            );
        }
        self.backend.close().await;
    }

    /// Returns the current phase.
    fn phase(&self) -> Phase {
        *self.phase.borrow()
    }

    /// Warns that the store is away, at most every ten seconds.
    fn away(&self, error: &QueueError) {
        let now = Instant::now();
        let mut warned = lock(&self.warned);
        if warned.is_none_or(|at| now.duration_since(at) >= WARN_EVERY) {
            *warned = Some(now);
            tracing::warn!("{error}; trying again");
        }
    }

    /// Runs one processor until the shutdown, and then until its last job is done.
    async fn serve(self: Arc<Self>, worker: String, processor: Arc<Processor>) {
        tokio::select! {
            () = self.work(&worker, &processor) => {}
            () = self.look_after(&worker, &processor.queue) => {}
        }
    }

    /// Takes jobs while there is a free slot (QU-8), and starts them. The call that fills a slot also stores how the
    /// attempt before ended (QU-15b).
    async fn work(self: &Arc<Self>, worker: &str, processor: &Arc<Processor>) {
        let mut phase = self.phase.subscribe();
        let queues = [processor.queue.clone()];
        let mut slots = Slots::default();
        let mut pause = Pause::new();
        while self.phase() == Phase::Open {
            while let Some(joined) = slots.jobs.try_join_next() {
                slots.ends.extend(joined.ok().flatten());
            }
            let used = slots.jobs.len() + slots.ends.len().saturating_sub(BATCH);
            let wanted = processor.concurrency.saturating_sub(used).min(BATCH);
            // The jobs of a lost answer have their slots already.
            if wanted == 0 && slots.tokens.is_empty() {
                // Ends without a slot to fill: others are still being sent alone.
                self.send_alone(processor, &mut slots);
                tokio::select! {
                    Some(joined) = slots.jobs.join_next() => slots.ends.extend(joined.ok().flatten()),
                    () = stopped(&mut phase) => {}
                }
                continue;
            }
            let failed = match self.take(worker, processor, wanted, &mut slots).await {
                Ok(limit) if limit.is_zero() => None,
                Ok(limit) => {
                    let idle = async {
                        tokio::select! {
                            waited = self.backend.wait(&queues, limit) => waited.err(),
                            () = stopped(&mut phase) => None,
                        }
                    };
                    self.meanwhile(processor, &mut slots, Duration::ZERO, idle)
                        .await
                }
                Err(error) => Some(error),
            };
            match failed {
                None => pause = Pause::new(),
                Some(error) => {
                    self.away(&error);
                    let paused = async {
                        tokio::select! {
                            () = sleep(pause.next()) => {}
                            () = stopped(&mut phase) => {}
                        }
                    };
                    self.meanwhile(processor, &mut slots, Duration::ZERO, paused)
                        .await;
                }
            }
        }
        if !slots.tokens.is_empty()
            && let Err(error) = self.take(worker, processor, 0, &mut slots).await
        {
            self.away(&error);
        }
        loop {
            self.send_alone(processor, &mut slots);
            match slots.jobs.join_next().await {
                Some(joined) => slots.ends.extend(joined.ok().flatten()),
                None => return,
            }
        }
    }

    /// Waits for `what`. Attempts that end meanwhile are kept for the next call that takes jobs, but no longer than
    /// `share`: then they are sent alone.
    async fn meanwhile<T>(
        self: &Arc<Self>,
        processor: &Arc<Processor>,
        slots: &mut Slots,
        share: Duration,
        what: impl Future<Output = T>,
    ) -> T {
        let mut what = pin!(what);
        let mut shared = pin!(sleep(share));
        loop {
            tokio::select! {
                biased;
                result = &mut what => return result,
                Some(joined) = slots.jobs.join_next() => slots.ends.extend(joined.ok().flatten()),
                () = &mut shared, if !slots.ends.is_empty() => self.send_alone(processor, slots),
            }
        }
    }

    /// Sends the ends that wait for a call, each alone.
    fn send_alone(self: &Arc<Self>, processor: &Arc<Processor>, slots: &mut Slots) {
        for ended in std::mem::take(&mut slots.ends) {
            self.send_one(processor, slots, ended, false);
        }
    }

    /// Sends one end alone, in a task that keeps its slot until the store has it. For `is_repeated` see
    /// [`Self::settle`].
    fn send_one(
        self: &Arc<Self>,
        processor: &Arc<Processor>,
        slots: &mut Slots,
        ended: Ended,
        is_repeated: bool,
    ) {
        let (this, processor) = (self.clone(), processor.clone());
        slots.jobs.spawn(async move {
            this.settle(&processor, ended, is_repeated).await;
            None
        });
    }

    /// Asks for `wanted` jobs, or again for those of `slots.tokens` when an earlier call left some, and starts what it
    /// gets. Ends attempts in the same call, unless it repeats an earlier one. Returns how long to wait before asking
    /// again, which is zero when there may be more. Jobs that come after the stop request go back (QU-20).
    async fn take(
        self: &Arc<Self>,
        worker: &str,
        processor: &Arc<Processor>,
        wanted: usize,
        slots: &mut Slots,
    ) -> Result<Duration, QueueError> {
        let mut sent = Vec::new();
        if slots.tokens.is_empty() {
            slots.tokens = (0..wanted)
                .map(|_| random_id())
                .collect::<Result<Vec<_>, _>>()?;
            slots.call += 1;
            sent.extend(slots.ends.drain(..slots.ends.len().min(BATCH)));
        }
        let ends = sent
            .iter()
            .map(|Ended { claim, end, .. }| Ending {
                id: claim.id.clone(),
                token: claim.token.clone(),
                end: end.clone(),
            })
            .collect();
        let (number, tokens) = (slots.call, slots.tokens.clone());
        // Counted from before the call, so that it never ends later than the lock in the store.
        let until = Instant::now() + self.lock;
        // Never cancelled (QU-20): the jobs of an answer that nobody reads would wait for their locks to lapse.
        let call = self
            .backend
            .take(&processor.queue, worker, ends, number, tokens, self.lock);
        let taken = match self.meanwhile(processor, slots, SHARE, call).await {
            Ok(taken) => taken,
            Err(error) => {
                // Perhaps they are stored. The tokens stay for the next call.
                for ended in sent {
                    self.send_one(processor, slots, ended, true);
                }
                return Err(error);
            }
        };
        for (ended, is_stored) in sent.iter().zip(taken.ended) {
            let settled = if is_stored {
                Settled::Stored
            } else {
                Settled::Late
            };
            self.close_attempt(processor, ended, &settled);
        }
        let is_full = taken.jobs.len() == slots.tokens.len();
        slots.tokens.clear();
        for claim in taken.jobs {
            let held = Held {
                queue: processor.queue.clone(),
                id: claim.id.clone(),
                handler: processor.handler,
                until,
            };
            lock(&self.held).insert(claim.token.clone(), held);
            if self.phase() == Phase::Open {
                let processor = processor.clone();
                slots
                    .jobs
                    .spawn(async move { attempt(&processor, claim).await });
            } else {
                let ended = Ended {
                    claim,
                    end: End::Release,
                    logged: String::new(),
                };
                self.send_one(processor, slots, ended, false);
            }
        }
        Ok(if is_full {
            Duration::ZERO
        } else {
            taken.next_due.map_or(IDLE, |due| due.min(IDLE))
        })
    }

    /// Forgets an attempt whose end was sent, and logs what became of it: a failure, and an end that was not stored for
    /// certain.
    fn close_attempt(&self, processor: &Processor, ended: &Ended, settled: &Settled) {
        let Ended { claim, end, logged } = ended;
        lock(&self.held).remove(&claim.token);
        let (queue, id) = (&processor.queue, &claim.id);
        let count = format!("attempt {} of {}", claim.attempt, claim.attempts);
        let why = match (settled, end) {
            (Settled::Stored, End::Failed { .. }) => {
                tracing::error!("job `{id}` of `{queue}` failed for good ({count}): {logged}");
                return;
            }
            (Settled::Stored, End::Retry { after, .. }) => {
                tracing::warn!(
                    "job `{id}` of `{queue}` failed ({count}), next in {after:?}: {logged}"
                );
                return;
            }
            (Settled::Stored, _) => return,
            (Settled::Late, _) => "its lock had lapsed and it was given back, so it runs again",
            (Settled::Unclear, _) => {
                "the first answer of the store was lost, so either this was stored or the job runs again"
            }
            (Settled::Lost, _) => "the store cannot be reached, so it runs again",
        };
        let result = match end {
            End::Completed => "it was done".to_owned(),
            End::Release => "it was given back".to_owned(),
            End::Retry { .. } | End::Failed { .. } => format!("it failed: {logged}"),
        };
        tracing::warn!("the result of job `{id}` of `{queue}` is dropped ({result}): {why}");
    }

    /// Stores how an attempt ended, again and again until its lock has lapsed (QU-18). `is_repeated` says that a call
    /// before, whose answer was lost, may have stored it. Every second try follows at once: a connection that was closed
    /// while nobody used it shows at the next call only, and another call may have opened it since the last try.
    async fn settle(&self, processor: &Processor, ended: Ended, mut is_repeated: bool) {
        let mut pause = Pause::new();
        let mut is_second = false;
        let settled = loop {
            let (queue, claim) = (&processor.queue, &ended.claim);
            let call =
                self.backend
                    .finish(queue, &claim.id, &claim.token, ended.end.clone(), self.lock);
            match call.await {
                Ok(true) => break Settled::Stored,
                Ok(false) if is_repeated => break Settled::Unclear,
                Ok(false) => break Settled::Late,
                Err(error) => {
                    self.away(&error);
                    is_repeated = true;
                    let until = lock(&self.held).get(&claim.token).map(|held| held.until);
                    let now = Instant::now();
                    match until {
                        Some(until) if until > now && self.phase() != Phase::Closed => {
                            if is_second {
                                sleep_until(until.min(now + pause.next())).await;
                            }
                            is_second = !is_second;
                        }
                        _ => break Settled::Lost,
                    }
                }
            }
        };
        self.close_attempt(processor, &ended, &settled);
    }

    /// Renews the locks of a queue and looks for lapsed ones (QU-15). Never returns: after the end of the shutdown it
    /// does nothing.
    async fn look_after(&self, worker: &str, queue: &str) {
        // A worker that is full takes nothing, so this is its sign of life too.
        let renew_every = (self.lock / 3).min(SIGN_OF_LIFE / 3);
        let recover_every = self.lock / 2;
        let mut phase = self.phase.subscribe();
        // Side by side, so that a call of one that gets no answer does not hold up the other.
        let renewing = async {
            sleep(renew_every).await;
            loop {
                let renewed = self.renew(worker, queue).await;
                sleep(self.pause_after(renewed, renew_every)).await;
            }
        };
        let recovering = async {
            loop {
                let recovered = self.recover(queue).await;
                sleep(self.pause_after(recovered, recover_every)).await;
            }
        };
        tokio::select! {
            () = renewing => {}
            () = recovering => {}
            _ = phase.wait_for(|phase| *phase == Phase::Closed) => {}
        }
        std::future::pending::<()>().await;
    }

    /// Returns how long to wait before a step is due again: `every`, or when the store was away a tenth of the lock, at
    /// most a second.
    fn pause_after(&self, result: Result<(), QueueError>, every: Duration) -> Duration {
        match result {
            Ok(()) => every,
            Err(error) => {
                self.away(&error);
                (self.lock / 10).min(Duration::from_secs(1))
            }
        }
    }

    /// Renews the locks of all jobs of a queue in one call.
    async fn renew(&self, worker: &str, queue: &str) -> Result<(), QueueError> {
        let jobs: Vec<(String, String)> = lock(&self.held)
            .iter()
            .filter(|(_, held)| held.queue == queue)
            .map(|(token, held)| (held.id.clone(), token.clone()))
            .collect();
        if jobs.is_empty() {
            return Ok(());
        }
        let until = Instant::now() + self.lock;
        let renewed = self
            .backend
            .renew(queue, worker, jobs.clone(), self.lock)
            .await?;
        let mut held = lock(&self.held);
        for ((_, token), _) in jobs.iter().zip(renewed).filter(|(_, renewed)| *renewed) {
            if let Some(held) = held.get_mut(token) {
                held.until = until;
            }
        }
        Ok(())
    }

    /// Gives back the jobs of workers that stopped, and says which.
    async fn recover(&self, queue: &str) -> Result<(), QueueError> {
        loop {
            let lapsed = self.backend.recover(queue, self.max_stalled).await?;
            for job in &lapsed {
                let id = &job.id;
                if job.failed {
                    tracing::error!(
                        "job `{id}` of `{queue}` failed for good: its worker stopped responding too often"
                    );
                } else {
                    tracing::warn!(
                        "the worker of job `{id}` of `{queue}` stopped responding: it waits again"
                    );
                }
            }
            if lapsed.len() < BATCH {
                return Ok(());
            }
        }
    }
}

/// Runs one attempt in a task of its own (QU-9). Returns how it ended, or `None` at the end of the runtime.
async fn attempt(processor: &Processor, mut claim: Claim) -> Option<Ended> {
    let data = std::mem::take(&mut claim.data);
    let run = (processor.run)(data, &claim);
    let failure = match tokio::spawn(run).await {
        Ok(Ok(())) => {
            return Some(Ended {
                claim,
                end: End::Completed,
                logged: String::new(),
            });
        }
        Ok(Err(failure)) => failure,
        Err(error) => match error.try_into_panic() {
            Ok(panic) => Failure::new(&panic_text(&*panic), false),
            // The runtime ends: the process is as good as dead, and the lock lapses.
            Err(_) => return None,
        },
    };
    let (error, logged) = (failure.stored, failure.logged);
    let end = if failure.is_final || claim.attempt >= claim.attempts {
        End::Failed { error }
    } else {
        let after = claim.backoff.after(claim.attempt);
        End::Retry { after, error }
    };
    Some(Ended { claim, end, logged })
}

/// Describes a panic of a handler.
fn panic_text(panic: &(dyn std::any::Any + Send)) -> String {
    let text = panic
        .downcast_ref::<&str>()
        .copied()
        .or_else(|| panic.downcast_ref::<String>().map(String::as_str));
    match text {
        Some(text) => format!("the processor panicked: {text}"),
        None => "the processor panicked".to_owned(),
    }
}

/// Runs the workers as a server of the application, so that they start after the last `on_application_bootstrap`
/// (QU-7) and stop with the HTTP port.
pub(crate) struct WorkerServer {
    pub(crate) workers: Arc<Workers>,
}

impl ConnectedServer for WorkerServer {
    /// Does nothing: this comes before the processors are collected, and `start` after.
    fn register(&mut self, _handlers: &HandlerRegistry<'_>) -> Result<(), AppError> {
        Ok(())
    }

    /// Starts a loop for each processor. Fails when the system has no random numbers.
    fn start(
        self: Box<Self>,
        shutdown: BoxFuture<'static, ()>,
    ) -> BoxFuture<'static, Result<RunningServer, AppError>> {
        Box::pin(async move {
            let workers = self.workers;
            let worker =
                random_id().map_err(|error| AppError::extension("queue", error.to_string()))?;
            let processors = lock(&workers.processors).clone();
            let running: RunningServer = Box::pin(async move {
                let mut loops = JoinSet::new();
                for processor in processors {
                    tracing::info!(
                        "`{}` works on the queue `{}`, {} at a time",
                        processor.handler,
                        processor.queue,
                        processor.concurrency
                    );
                    loops.spawn(workers.clone().serve(worker.clone(), processor));
                }
                tokio::select! {
                    () = shutdown => {}
                    // A loop that ends by a defect must not leave its queue without a word.
                    Some(Err(error)) = loops.join_next() => return Err(std::io::Error::other(error)),
                }
                workers.stop();
                // The drain of the application gives up after the shutdown timeout.
                while loops.join_next().await.is_some() {}
                Ok(())
            });
            Ok(running)
        })
    }
}
