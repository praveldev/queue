//! The store in Redis: the contract against the fake and a real server, and what happens when a process dies or a
//! connection drops right before and right after each step (the table in `backend.rs`).

use std::{
    collections::HashMap,
    sync::{Arc, Mutex},
    time::Duration,
};

use pravel::{BoxFuture, ConnectedServer};
use serde::{Deserialize, Serialize};
use tokio::{
    sync::{Notify, Semaphore, oneshot},
    time::{sleep, timeout},
};

use crate::{
    Job, JobData, JobOptions, MemoryBackend, Queue, QueueBackend, QueueError,
    backend::{End, Ending, NewJob},
    contract::{Case, LOCK, TestClock, call, contract, job},
    fake_redis::{FakeRedis, Fault},
    process,
    queue::{Shared, random_id},
    redis::RedisBackend,
    test_log::Log,
    worker::{WorkerServer, Workers},
};

/// How long a test waits for something that must happen.
const LONG: Duration = Duration::from_secs(60);

impl TestClock for FakeRedis {
    /// Moves the clock of the fake.
    fn advance(&self, time: Duration) -> BoxFuture<'_, ()> {
        FakeRedis::advance(self, time);
        Box::pin(std::future::ready(()))
    }
}

/// The paused clock of Tokio.
struct Paused;

impl TestClock for Paused {
    /// Moves the clock of Tokio.
    fn advance(&self, time: Duration) -> BoxFuture<'_, ()> {
        Box::pin(tokio::time::advance(time))
    }
}

/// The clock of a real server.
struct Real;

impl TestClock for Real {
    /// Sleeps, and a little longer, because a server counts in milliseconds.
    fn advance(&self, time: Duration) -> BoxFuture<'_, ()> {
        Box::pin(sleep(time + Duration::from_millis(20)))
    }
}

/// Connects to the fake.
async fn connect(fake: &FakeRedis) -> RedisBackend {
    RedisBackend::connect(&fake.url(""), None).await.unwrap()
}

/// The memory store passes the contract.
#[tokio::test(start_paused = true)]
async fn memory_keeps_the_contract() {
    let store = MemoryBackend::new();
    contract(&store, &Paused, "c").await;
    let queue = "workers".to_owned();
    let case = Case {
        store: &store,
        clock: &Paused,
        queue,
    };
    case.workers_are_counted().await;
}

/// The scripts pass the contract in a real Lua.
#[tokio::test]
async fn the_scripts_keep_the_contract() {
    let fake = FakeRedis::start().await;
    let store = connect(&fake).await;
    contract(&store, &fake, "c").await;
    let queue = "workers".to_owned();
    let case = Case {
        store: &store,
        clock: &fake,
        queue,
    };
    case.workers_are_counted().await;
}

/// A Redis server passes the contract.
#[tokio::test]
#[ignore = "needs REDIS_URL"]
async fn redis_keeps_the_contract() {
    let server = Server::new().await;
    contract(&server.connect().await, &Real, "c").await;
    server.clean().await;
}

/// The real Redis of the tests that need one.
struct Server {
    url: String,
    /// Keeps the keys of a test apart.
    prefix: String,
    /// The connection of the test itself.
    own: ::redis::aio::MultiplexedConnection,
    /// Held to the end of the test: some of them disturb every client of the server.
    _alone: tokio::sync::MutexGuard<'static, ()>,
}

impl Server {
    /// Connects to `REDIS_URL`, when no other test uses it.
    async fn new() -> Self {
        static ALONE: tokio::sync::Mutex<()> = tokio::sync::Mutex::const_new(());
        let url = std::env::var("REDIS_URL").expect("REDIS_URL names the Redis of the tests");
        let _alone = ALONE.lock().await;
        let client = ::redis::Client::open(url.as_str()).unwrap();
        Self {
            url,
            prefix: format!("test-{}", random_id().unwrap()),
            own: client.get_multiplexed_async_connection().await.unwrap(),
            _alone,
        }
    }

    /// Returns a store on this server.
    async fn connect(&self) -> RedisBackend {
        RedisBackend::connect(&self.url, Some(&self.prefix))
            .await
            .unwrap()
    }

    /// Removes the keys of this test only.
    async fn clean(mut self) {
        let keys: Vec<String> = ::redis::cmd("KEYS")
            .arg(format!("{}:queue:{}:*", pravel::NAMESPACE, self.prefix))
            .query_async(&mut self.own)
            .await
            .unwrap();
        let _: i64 = ::redis::cmd("DEL")
            .arg(keys)
            .query_async(&mut self.own)
            .await
            .unwrap();
    }
}

/// Runs `command` on a real server every few milliseconds while a worker with 8 slots does 1,000 jobs. Every job runs,
/// none stays active or fails, and none waits for its lock to lapse. Returns how often each ran.
async fn disturb(command: &[&str], every: Duration) -> HashMap<u32, u32> {
    let log = Log::capture();
    let server = Server::new().await;
    let queue = numbers(Arc::new(server.connect().await));
    let ran = Arc::new(Mutex::new(HashMap::<u32, u32>::new()));
    let seen = ran.clone();
    let works = handle(move |job| {
        let seen = seen.clone();
        Box::pin(async move {
            // Some jobs are done at once and some take a while.
            if job.data.0 % 3 > 0 {
                sleep(Duration::from_millis(u64::from(job.data.0 % 17))).await;
            }
            *seen.lock().unwrap().entry(job.data.0).or_default() += 1;
            Ok(())
        })
    });
    // Most jobs are there before the worker, so that it is full nearly all the time.
    for number in 0..900 {
        let options = JobOptions::new().job_id(number.to_string());
        queue.add_with(Number(number), options).await.unwrap();
    }
    let mut own = server.own.clone();
    let mut disturbance = ::redis::cmd(command[0]);
    disturbance.arg(&command[1..]);
    let disturbing = tokio::spawn(async move {
        loop {
            sleep(every).await;
            let _: ::redis::Value = disturbance.query_async(&mut own).await.unwrap();
        }
    });
    let process = Process::start(Arc::new(server.connect().await), LONG, 8, works).await;
    for number in 900..1000 {
        let options = JobOptions::new().job_id(number.to_string());
        while queue
            .add_with(Number(number), options.clone())
            .await
            .is_err()
        {}
    }
    let all = async {
        loop {
            if let Ok(counts) = queue.counts().await
                && counts.waiting + counts.delayed + counts.active == 0
            {
                return;
            }
            sleep(Duration::from_millis(20)).await;
        }
    };
    let is_done = timeout(LONG, all).await.is_ok();
    disturbing.abort();
    let _ = disturbing.await;
    let counts = queue.counts().await.unwrap();
    assert!(is_done, "{counts:?} {}", log.text());
    process.end().await;
    assert_eq!((counts.active, counts.failed), (0, 0));
    assert_eq!(log.count("stopped responding"), 0);
    assert_eq!(log.count("was given back, so it runs again"), 0);
    server.clean().await;
    let ran = ran.lock().unwrap().clone();
    assert_eq!(ran.len(), 1000);
    ran
}

/// QU-1 and QU-15b on a real Redis, which closes every connection again and again during the run.
#[tokio::test]
#[ignore = "needs REDIS_URL"]
async fn redis_loses_no_job_when_connections_are_killed() {
    let kill = ["CLIENT", "KILL", "TYPE", "normal"];
    disturb(&kill, Duration::from_millis(30)).await;
}

/// 1.7 on a real Redis: it forgets the scripts again and again. Nobody notices, and each job runs once.
#[tokio::test]
#[ignore = "needs REDIS_URL"]
async fn redis_may_forget_the_scripts() {
    let ran = disturb(&["SCRIPT", "FLUSH"], Duration::from_millis(5)).await;
    assert!(ran.values().all(|times| *times == 1));
}

/// 1.7: the names of the keys, with and without a prefix, and what a completed job leaves (QU-14).
#[tokio::test]
async fn keys_have_the_names_of_the_spec() {
    let fake = FakeRedis::start().await;
    let store = RedisBackend::connect(&fake.url(""), Some("shop"))
        .await
        .unwrap();
    let case = Case {
        store: &store,
        clock: &fake,
        queue: "mail".to_owned(),
    };
    case.add(NewJob {
        priority: 255,
        ..job("a")
    })
    .await;
    let base = format!("{}:queue:shop:{{mail}}:", pravel::NAMESPACE);
    let named = |names: &[&str]| -> Vec<String> {
        names.iter().map(|name| format!("{base}{name}")).collect()
    };
    let (calls, keys): (Vec<_>, Vec<_>) = fake
        .keys()
        .into_iter()
        .partition(|key| key.starts_with(&format!("{base}call:")));
    assert_eq!(calls.len(), 1);
    assert_eq!(keys, named(&["job:a", "marker", "seq", "wait"]));
    fake.advance(Duration::from_secs(60));
    assert_eq!(fake.keys(), keys, "the key of the call has expired");
    // Exact, though Lua itself writes 14 digits only.
    let score = 255 * (1_u64 << 45) + 1;
    let key = format!("{base}job:a");
    assert_eq!(fake.field(&key, "score"), Some(score.to_string()));
    case.take(1, "t").await;
    assert!(fake.keys().contains(&format!("{base}took:w")));
    assert!(case.finish("a", "t0", End::Completed).await);
    assert_eq!(fake.field(&key, "data"), None);
    assert_eq!(fake.field(&key, "state").as_deref(), Some("completed"));
    let plain = connect(&fake).await;
    plain.add("mail", job("b")).await.unwrap();
    let key = format!("{}:queue:{{mail}}:job:b", pravel::NAMESPACE);
    assert!(fake.keys().contains(&key));
}

/// A step that the matrix below breaks: the state before it, its call, and the counts and the check after it.
struct Fixture {
    fake: FakeRedis,
    store: RedisBackend,
}

impl Fixture {
    /// Connects to a new fake, with little patience, because some faults are silent.
    async fn new() -> Self {
        let fake = FakeRedis::start().await;
        let mut store = connect(&fake).await;
        store.patience = Duration::from_millis(300);
        Self { fake, store }
    }

    /// Returns the queue of the test.
    fn case(&self) -> Case<'_> {
        Case {
            store: &self.store,
            clock: &self.fake,
            queue: "mail".to_owned(),
        }
    }

    /// Asserts that the planned faults have happened.
    fn assert_broken(&self) {
        assert_eq!(self.fake.faults_left(), 0);
    }
}

/// The faults of a connection, each with whether the script ran.
fn faults() -> [(Fault, bool); 4] {
    [
        (Fault::CloseBefore, false),
        (Fault::SilentBefore, false),
        (Fault::CloseAfter, true),
        (Fault::SilentAfter, true),
    ]
}

/// Asserts that a call failed because the store did not answer.
fn assert_unavailable<T>(result: Result<T, QueueError>) {
    assert!(matches!(result, Err(QueueError::Unavailable(_))));
}

/// QU-3, `add`: one lost answer is repeated and adds one job, which is reported as new.
#[tokio::test]
async fn add_survives_one_lost_answer() {
    for (fault, _) in faults() {
        let fixture = Fixture::new().await;
        fixture.fake.fault("add", fault);
        assert!(fixture.case().add(job("a")).await);
        fixture.assert_broken();
        assert_eq!(fixture.case().counts().await, [1, 0, 0, 0]);
        assert!(!fixture.case().add(job("a")).await);
    }
}

/// QU-1 and QU-3, `add`: the job is done, or removed, between the first try, whose answer is lost, and the second one.
/// The second try adds nothing, although nothing is left of the job; and its id is free at once (QU-14).
#[tokio::test]
async fn a_job_that_ends_between_the_tries_is_not_added_again() {
    for removed in [false, true] {
        let fixture = Fixture::new().await;
        let (arrived, go) = (Arc::new(Notify::new()), Arc::new(Notify::new()));
        fixture.fake.fault("add", Fault::CloseAfter);
        let held = Fault::Hold(arrived.clone(), go.clone());
        fixture.fake.fault("add", held);
        // The other process, and patience for as long as this test needs in between.
        let mut adder = connect(&fixture.fake).await;
        adder.patience = LONG;
        let keep = Duration::ZERO;
        let new = || NewJob { keep, ..job("a") };
        let case = fixture.case();
        let between = async {
            arrived.notified().await;
            if removed {
                assert!(fixture.store.remove("mail", "a").await.unwrap());
            } else {
                assert_eq!(case.ids(1, "t").await, ["a"]);
                assert!(case.finish("a", "t0", End::Completed).await);
            }
            go.notify_one();
        };
        let (added, ()) = tokio::join!(adder.add("mail", new()), between);
        assert!(added.unwrap().is_new);
        fixture.assert_broken();
        assert_eq!(case.counts().await, [0; 4]);
        assert!(case.add(new()).await);
        assert_eq!(case.counts().await, [1, 0, 0, 0]);
    }
}

/// QU-3, `add`: two lost answers are an error. The caller that adds the same id again gets one job in all.
#[tokio::test]
async fn add_fails_after_two_lost_answers() {
    for (first, _) in faults() {
        for (second, ran) in faults() {
            let fixture = Fixture::new().await;
            let first_ran = matches!(first, Fault::CloseAfter | Fault::SilentAfter);
            let copy = match first {
                Fault::CloseBefore => Fault::CloseBefore,
                Fault::SilentBefore => Fault::SilentBefore,
                Fault::CloseAfter => Fault::CloseAfter,
                _ => Fault::SilentAfter,
            };
            fixture.fake.fault("add", copy);
            fixture.fake.fault("add", second);
            assert_unavailable(fixture.store.add("mail", job("a")).await);
            fixture.assert_broken();
            let is_new = fixture.case().add(job("a")).await;
            assert_eq!(is_new, !(first_ran || ran));
            assert_eq!(fixture.case().counts().await, [1, 0, 0, 0]);
        }
    }
}

/// Reading what is there survives a connection that was closed while nobody used it.
#[tokio::test]
async fn reading_survives_one_lost_answer() {
    for name in ["counts", "failed"] {
        for (fault, _) in faults() {
            let fixture = Fixture::new().await;
            fixture.case().add(job("a")).await;
            fixture.fake.fault(name, fault);
            assert_eq!(fixture.case().counts().await, [1, 0, 0, 0]);
            assert!(fixture.store.failed("mail", 1).await.unwrap().is_empty());
            fixture.assert_broken();
        }
    }
}

/// `take`: before, the job still waits; after, its lock lapses and it comes back with no attempt used. The same for a
/// delayed job, which the call moves first.
#[tokio::test]
async fn take_loses_no_job() {
    for delay in [Duration::ZERO, LOCK] {
        for (fault, ran) in faults() {
            let fixture = Fixture::new().await;
            let case = fixture.case();
            case.add(NewJob { delay, ..job("a") }).await;
            fixture.fake.advance(delay);
            fixture.fake.fault("take", fault);
            let tokens = vec!["lost".to_owned()];
            assert_unavailable(
                fixture
                    .store
                    .take("mail", "w", Vec::new(), call(), tokens, LOCK)
                    .await,
            );
            fixture.assert_broken();
            fixture.fake.advance(LOCK);
            let expected: &[(String, bool)] = &[("a".to_owned(), false)];
            assert_eq!(case.recover().await, if ran { expected } else { &[] });
            let claim = case.take(1, "t").await.remove(0);
            assert_eq!((claim.id.as_str(), claim.attempt), ("a", 1));
        }
    }
}

/// `take`: the same call again, after its answer was lost, gives the jobs that it had taken. No time passes, no attempt
/// is used, and no stall is counted.
#[tokio::test]
async fn a_repeated_take_gives_the_same_jobs() {
    for (fault, _) in faults() {
        let fixture = Fixture::new().await;
        let case = fixture.case();
        for id in ["a", "b", "c"] {
            case.add(job(id)).await;
        }
        fixture.fake.fault("take", fault);
        let tokens = || vec!["x".to_owned(), "y".to_owned()];
        let number = call();
        let store = &fixture.store;
        assert_unavailable(
            store
                .take("mail", "w", Vec::new(), number, tokens(), LOCK)
                .await,
        );
        fixture.assert_broken();
        fixture.fake.advance(LOCK / 2);
        let again = store
            .take("mail", "w", Vec::new(), number, tokens(), LOCK)
            .await
            .unwrap();
        let shown: Vec<_> = again
            .jobs
            .iter()
            .map(|job| (&*job.id, &*job.token, job.attempt))
            .collect();
        assert_eq!(shown, [("a", "x", 1), ("b", "y", 1)]);
        assert_eq!(case.counts().await, [1, 0, 2, 0]);
        // The lock counts from the second call.
        fixture.fake.advance(LOCK / 2);
        assert!(case.recover().await.is_empty());
        assert!(case.finish("b", "y", End::Completed).await);
        // The first stall of `a`, so it is not the last one.
        fixture.fake.advance(LOCK / 2);
        assert_eq!(case.recover().await, [("a".to_owned(), false)]);
        // The same call never takes others, and neither does one that was given up long ago. A new one does.
        for old in [number, number - 1] {
            let late = store.take("mail", "w", Vec::new(), old, tokens(), LOCK);
            let late = late.await.unwrap();
            assert!(late.jobs.is_empty());
            assert_eq!(late.next_due, Some(Duration::ZERO));
        }
        assert_eq!(case.ids(2, "z").await, ["a", "c"]);
    }
}

/// `take`: one answer carries about 1 MiB of payloads, and at least one job. The worker is told to ask again at once.
#[tokio::test]
async fn take_is_bounded_by_bytes() {
    let fixture = Fixture::new().await;
    let case = fixture.case();
    for (id, kib) in [("a", 400), ("b", 400), ("c", 400), ("d", 3000), ("e", 1)] {
        let data = format!("\"{}\"", "x".repeat(kib * 1024));
        case.add(NewJob { data, ..job(id) }).await;
    }
    for (round, expected) in [vec!["a", "b"], vec!["c"], vec!["d"], vec!["e"]]
        .into_iter()
        .enumerate()
    {
        let tokens = (0..9).map(|n| format!("{round}-{n}")).collect();
        let taken = fixture
            .store
            .take("mail", "w", Vec::new(), call(), tokens, LOCK)
            .await
            .unwrap();
        let ids: Vec<_> = taken.jobs.iter().map(|job| &*job.id).collect();
        assert_eq!(ids, expected);
        let more = (round < 3).then_some(Duration::ZERO);
        assert_eq!(taken.next_due, more);
    }
}

/// `renew`: before, the lock keeps its old end; after, it has the new one. Either way it ends.
#[tokio::test]
async fn renew_moves_the_end_of_the_lock_or_not() {
    for (fault, ran) in faults() {
        let fixture = Fixture::new().await;
        let case = fixture.case();
        case.add(job("a")).await;
        case.take(1, "t").await;
        fixture.fake.advance(LOCK / 2);
        fixture.fake.fault("renew", fault);
        let held = vec![("a".to_owned(), "t0".to_owned())];
        assert_unavailable(fixture.store.renew("mail", "w", held, LOCK).await);
        fixture.assert_broken();
        fixture.fake.advance(LOCK / 2);
        assert_eq!(case.recover().await.is_empty(), ran);
        fixture.fake.advance(LOCK / 2);
        assert_eq!(case.recover().await.len(), usize::from(ran));
        assert_eq!(case.counts().await, [1, 0, 0, 0]);
    }
}

/// `finish`: after, the end is stored once and a second call changes nothing. Before, a second call stores it; a process
/// that dies instead leaves the job to the next worker, with the same attempt.
#[tokio::test]
async fn finish_is_stored_once_or_the_job_runs_again() {
    let error = || "no".to_owned();
    let after = LOCK;
    let ends = [
        (End::Completed, [0, 0, 0, 0]),
        (
            End::Retry {
                after,
                error: error(),
            },
            [0, 1, 0, 0],
        ),
        (End::Failed { error: error() }, [0, 0, 0, 1]),
        (End::Release, [1, 0, 0, 0]),
    ];
    for (end, counts) in ends {
        for dies in [false, true] {
            for (fault, ran) in faults() {
                let fixture = Fixture::new().await;
                let case = fixture.case();
                case.add(NewJob {
                    attempts: 2,
                    ..job("a")
                })
                .await;
                case.take(1, "t").await;
                fixture.fake.fault("finish", fault);
                let call = fixture.store.finish("mail", "a", "t0", end.clone(), LOCK);
                assert_unavailable(call.await);
                fixture.assert_broken();
                if !dies {
                    assert_eq!(case.finish("a", "t0", end.clone()).await, !ran);
                    assert_eq!(case.counts().await, counts);
                    continue;
                }
                fixture.fake.advance(LOCK);
                assert_eq!(case.recover().await.is_empty(), ran);
                if ran {
                    assert_eq!(case.counts().await, counts);
                } else {
                    assert_eq!(case.take(1, "u").await[0].attempt, 1);
                }
            }
        }
    }
}

/// `recover`: before, the next worker finds the job; after, it waits already and is not counted twice.
#[tokio::test]
async fn recover_gives_a_job_back_once() {
    for (fault, ran) in faults() {
        let fixture = Fixture::new().await;
        let case = fixture.case();
        case.add(job("a")).await;
        case.take(1, "t").await;
        fixture.fake.advance(LOCK);
        fixture.fake.fault("recover", fault);
        assert_unavailable(fixture.store.recover("mail", 1).await);
        fixture.assert_broken();
        assert_eq!(case.recover().await.is_empty(), ran);
        assert_eq!(case.counts().await, [1, 0, 0, 0]);
        case.take(1, "u").await;
        fixture.fake.advance(LOCK);
        assert_eq!(case.recover().await, [("a".to_owned(), true)]);
    }
}

/// `retry` and `remove`: a lost answer is an error, and the call was done or not, but not in part.
#[tokio::test]
async fn retry_and_remove_are_done_or_not() {
    for remove in [false, true] {
        for (fault, ran) in faults() {
            let fixture = Fixture::new().await;
            let case = fixture.case();
            case.add(job("a")).await;
            case.take(1, "t").await;
            let error = "no".to_owned();
            case.finish("a", "t0", End::Failed { error }).await;
            let store = &fixture.store;
            if remove {
                fixture.fake.fault("remove", fault);
                assert_unavailable(store.remove("mail", "a").await);
                assert_eq!(store.remove("mail", "a").await.unwrap(), !ran);
                assert_eq!(case.counts().await, [0; 4]);
            } else {
                fixture.fake.fault("retry", fault);
                assert_unavailable(store.retry("mail", "a").await);
                assert_eq!(store.retry("mail", "a").await.unwrap(), !ran);
                assert_eq!(case.counts().await, [1, 0, 0, 0]);
            }
        }
    }
}

/// A payload that counts.
#[derive(Serialize, Deserialize)]
struct Number(u32);

impl JobData for Number {
    const QUEUE: &'static str = "numbers";
}

/// What an attempt does.
type Handle = Arc<dyn Fn(Job<Number>) -> BoxFuture<'static, pravel::Result<()>> + Send + Sync>;

/// Makes a [`Handle`] of a closure.
fn handle(
    run: impl Fn(Job<Number>) -> BoxFuture<'static, pravel::Result<()>> + Send + Sync + 'static,
) -> Handle {
    Arc::new(run)
}

/// A process that works on numbers, without an application around it.
struct Process {
    workers: Arc<Workers>,
    stop: oneshot::Sender<()>,
    task: tokio::task::JoinHandle<std::io::Result<()>>,
}

impl Process {
    /// Starts it on a store of its own.
    async fn start(
        store: Arc<dyn QueueBackend>,
        lock: Duration,
        concurrency: usize,
        handle: Handle,
    ) -> Self {
        let workers = Workers::new(store, lock, 1000);
        let processor = process("numbers")
            .concurrency(concurrency)
            .processor("Numbers::run", move |job| handle(job));
        workers.register(vec![Arc::new(processor)]).unwrap();
        let (stop, stopped) = oneshot::channel::<()>();
        let server = Box::new(WorkerServer {
            workers: workers.clone(),
        });
        let shutdown = Box::pin(async {
            let _ = stopped.await;
        });
        let task = tokio::spawn(server.start(shutdown).await.unwrap());
        Self {
            workers,
            stop,
            task,
        }
    }

    /// Shuts it down and waits for its jobs.
    async fn end(self) {
        self.stop.send(()).unwrap();
        timeout(LONG, self.task).await.unwrap().unwrap().unwrap();
        self.workers.close().await;
    }
}

/// Returns a queue of numbers on `store`.
fn numbers(store: Arc<dyn QueueBackend>) -> Queue<Number> {
    Queue::new(Shared::new(store, 1024))
}

/// Waits until `done` holds.
async fn until(what: &str, mut done: impl FnMut() -> bool) {
    let waiting = async {
        while !done() {
            sleep(Duration::from_millis(5)).await;
        }
    };
    assert!(timeout(LONG, waiting).await.is_ok(), "never: {what}");
}

/// QU-1, all together: while every script loses its connection again and again, before and after it ran, each job is
/// done at least once and none is left or failed.
#[tokio::test]
async fn no_job_is_lost_on_a_bad_connection() {
    let fake = Arc::new(FakeRedis::start().await);
    let store: Arc<dyn QueueBackend> = Arc::new(connect(&fake).await);
    for _ in 0..3 {
        for name in ["add", "take", "take and end", "finish", "recover", "renew"] {
            for fault in [
                Fault::CloseAfter,
                Fault::CloseBefore,
                Fault::Refuse("OOM command not allowed"),
            ] {
                fake.fault(name, fault);
                // One call in between, because a failure doubles the pause after it.
                fake.fault(name, Fault::Pass);
            }
        }
    }
    let planned = fake.faults_left();
    let ran = Arc::new(Mutex::new(HashMap::<u32, u32>::new()));
    let seen = ran.clone();
    let works = handle(move |job| {
        let seen = seen.clone();
        Box::pin(async move {
            // Longer than a third of the lock, so that locks are renewed.
            sleep(Duration::from_millis(80)).await;
            *seen.lock().unwrap().entry(job.data.0).or_default() += 1;
            Ok(())
        })
    });
    // The clock of the server runs, so that locks lapse.
    let clock = fake.clone();
    let ticking = tokio::spawn(async move {
        loop {
            sleep(Duration::from_millis(10)).await;
            clock.advance(Duration::from_millis(10));
        }
    });
    let process = Process::start(store.clone(), Duration::from_millis(200), 4, works).await;
    let queue = numbers(store);
    for number in 0..40 {
        // A caller that gets an error adds the same id again, as `QueueError::Unavailable` says.
        let options = JobOptions::new().job_id(number.to_string());
        while queue
            .add_with(Number(number), options.clone())
            .await
            .is_err()
        {}
    }
    let empty = async {
        loop {
            if let Ok(counts) = queue.counts().await
                && counts.waiting + counts.delayed + counts.active == 0
            {
                assert_eq!(counts.failed, 0);
                return;
            }
            sleep(Duration::from_millis(20)).await;
        }
    };
    timeout(LONG, empty).await.unwrap();
    assert_eq!(ran.lock().unwrap().len(), 40);
    assert!(fake.faults_left() < planned / 2, "few faults happened");
    process.end().await;
    ticking.abort();
}

/// QU-15: a process dies in the middle of a job, and the next one runs it when the lock has lapsed.
#[tokio::test]
async fn another_worker_takes_the_job_of_a_dead_one() {
    let log = Log::capture();
    let fake = FakeRedis::start().await;
    let (started, begun) = (Arc::new(Notify::new()), Arc::new(Notify::new()));
    let begin = started.clone();
    let stuck = handle(move |_| {
        begin.notify_one();
        Box::pin(std::future::pending())
    });
    let lock = Duration::from_millis(600);
    let first = Process::start(Arc::new(connect(&fake).await), lock, 1, stuck).await;
    let queue = numbers(Arc::new(connect(&fake).await));
    queue
        .add_with(Number(7), JobOptions::new().job_id("seven"))
        .await
        .unwrap();
    timeout(LONG, started.notified()).await.unwrap();
    first.task.abort();
    let _ = first.task.await;
    let done = begun.clone();
    let works = handle(move |job| {
        assert_eq!((job.id(), job.attempt(), job.data.0), ("seven", 1, 7));
        done.notify_one();
        Box::pin(async { Ok(()) })
    });
    let second = Process::start(Arc::new(connect(&fake).await), lock, 1, works).await;
    assert_eq!(queue.counts().await.unwrap().active, 1);
    fake.advance(lock);
    timeout(LONG, begun.notified()).await.unwrap();
    second.end().await;
    let counts = queue.counts().await.unwrap();
    assert_eq!((counts.waiting, counts.active, counts.failed), (0, 0, 0));
    assert_eq!(
        log.count("the worker of job `seven` of `numbers` stopped"),
        1
    );
}

/// `take` in a worker: the clock of the server stands still, so no lock lapses, and jobs whose answer was lost run all
/// the same, once each.
#[tokio::test]
async fn a_worker_repeats_a_lost_take() {
    let log = Log::capture();
    let fake = FakeRedis::start().await;
    let queue = numbers(Arc::new(connect(&fake).await));
    for number in 0..5 {
        queue.add(Number(number)).await.unwrap();
    }
    fake.fault("take", Fault::CloseAfter);
    fake.fault("take", Fault::CloseAfter);
    let runs = Arc::new(Mutex::new(Vec::new()));
    let seen = runs.clone();
    let works = handle(move |job| {
        seen.lock().unwrap().push(job.data.0);
        Box::pin(async { Ok(()) })
    });
    let process = Process::start(Arc::new(connect(&fake).await), LONG, 3, works).await;
    until("all jobs ran", || runs.lock().unwrap().len() >= 5).await;
    process.end().await;
    let mut runs = runs.lock().unwrap().clone();
    runs.sort_unstable();
    assert_eq!(runs, [0, 1, 2, 3, 4]);
    assert_eq!(queue.counts().await.unwrap().active, 0);
    assert_eq!(log.count("stopped responding"), 0);
}

/// QU-15b, `take` with ends: its answer is lost. `finish` and `take` with the same tokens, in either order, store each
/// end once and give one set of jobs, whether the lost call ran or not.
#[tokio::test]
async fn a_lost_joint_call_is_repeated_in_two_halves() {
    let error = || "no".to_owned();
    let after = Duration::ZERO;
    let ends = [
        (End::Completed, 0),
        (End::Failed { error: error() }, 1),
        // The job waits again, so that the same call can take it once more.
        (
            End::Retry {
                after,
                error: error(),
            },
            0,
        ),
        (End::Release, 0),
    ];
    for (end, failed) in ends {
        for take_first in [false, true] {
            for (fault, ran) in faults() {
                let fixture = Fixture::new().await;
                let case = fixture.case();
                for id in ["a", "b"] {
                    case.add(NewJob {
                        attempts: 3,
                        ..job(id)
                    })
                    .await;
                }
                assert_eq!(case.ids(1, "t").await, ["a"]);
                fixture.fake.fault("take and end", fault);
                let ending = Ending {
                    id: "a".to_owned(),
                    token: "t0".to_owned(),
                    end: end.clone(),
                };
                let tokens = || vec!["u0".to_owned()];
                let number = call();
                let lost = fixture
                    .store
                    .take("mail", "w", vec![ending], number, tokens(), LOCK)
                    .await;
                assert_unavailable(lost);
                fixture.assert_broken();
                let waits = matches!(end, End::Retry { .. } | End::Release);
                // `a` is before `b` when it waits again in time.
                let expected = if waits && (ran || !take_first) {
                    "a"
                } else {
                    "b"
                };
                let again = async || {
                    let taken = fixture
                        .store
                        .take("mail", "w", Vec::new(), number, tokens(), LOCK);
                    let jobs = taken.await.unwrap().jobs.into_iter();
                    jobs.map(|job| job.id).collect::<Vec<_>>()
                };
                if take_first {
                    assert_eq!(again().await, [expected]);
                }
                assert_eq!(case.finish("a", "t0", end.clone()).await, !ran);
                if !take_first {
                    assert_eq!(again().await, [expected]);
                }
                assert_eq!(case.counts().await, [u64::from(waits), 0, 1, failed]);
                assert!(case.finish(expected, "u0", End::Completed).await);
            }
        }
    }
}

/// Returns the numbers of the jobs that ran, in their order, and a handler that notes them.
fn noted() -> (Arc<Mutex<Vec<u32>>>, Handle) {
    let runs = Arc::new(Mutex::new(Vec::new()));
    let seen = runs.clone();
    let works = handle(move |job| {
        seen.lock().unwrap().push(job.data.0);
        Box::pin(async { Ok(()) })
    });
    (runs, works)
}

/// Returns a handler whose jobs wait until the test adds permits, one for each, and the numbers of those that began.
fn gated() -> (Arc<Mutex<Vec<u32>>>, Arc<Semaphore>, Handle) {
    let (runs, gate) = (
        Arc::new(Mutex::new(Vec::new())),
        Arc::new(Semaphore::new(0)),
    );
    let (seen, open) = (runs.clone(), gate.clone());
    let works = handle(move |job| {
        seen.lock().unwrap().push(job.data.0);
        let open = open.clone();
        Box::pin(async move {
            open.acquire_owned().await.unwrap().forget();
            Ok(())
        })
    });
    (runs, gate, works)
}

/// QU-15b: while there is work, a job costs one call, by the hash of its script.
#[tokio::test]
async fn one_call_for_each_job() {
    let fake = FakeRedis::start().await;
    let queue = numbers(Arc::new(connect(&fake).await));
    for number in 0..20 {
        queue.add(Number(number)).await.unwrap();
    }
    let (runs, works) = noted();
    let process = Process::start(Arc::new(connect(&fake).await), LONG, 1, works).await;
    until("all ends", || fake.calls("take and end") == 20).await;
    process.end().await;
    assert_eq!(*runs.lock().unwrap(), (0..20).collect::<Vec<_>>());
    // The first call, and one for the marker that is left at the end.
    assert!(fake.calls("take") <= 2);
    assert_eq!(fake.calls("finish"), 0);
    // `add`, `recover`, and `take` with its two names.
    assert_eq!(fake.unknown(), 3);
}

/// QU-15b in a worker: the answer of a call that ends an attempt and takes the next job is lost, before and after it
/// ran. The clock of the server stands still, so nothing lapses: each job runs once, and no end is called late.
#[tokio::test]
async fn a_worker_survives_a_lost_joint_call() {
    for (fault, ran) in faults() {
        let log = Log::capture();
        let fake = FakeRedis::start().await;
        let queue = numbers(Arc::new(connect(&fake).await));
        for number in 0..5 {
            queue.add(Number(number)).await.unwrap();
        }
        fake.fault("take and end", Fault::Pass);
        fake.fault("take and end", fault);
        let (runs, works) = noted();
        let mut store = connect(&fake).await;
        store.patience = Duration::from_millis(300);
        let process = Process::start(Arc::new(store), LONG, 1, works).await;
        until("all jobs ran", || runs.lock().unwrap().len() >= 5).await;
        process.end().await;
        assert_eq!(fake.faults_left(), 0);
        assert_eq!(*runs.lock().unwrap(), [0, 1, 2, 3, 4]);
        let counts = queue.counts().await.unwrap();
        assert_eq!((counts.waiting, counts.active, counts.failed), (0, 0, 0));
        assert_eq!(log.count("its lock had lapsed"), 0);
        let unclear = log.count("the first answer of the store was lost");
        assert_eq!(unclear, usize::from(ran));
    }
}

/// QU-19 and QU-20: the stop request comes while a call that ends an attempt and takes jobs is on its way, and its answer
/// arrives or is lost. The end is stored, and the jobs go back.
#[tokio::test]
async fn a_stop_during_a_joint_call_gives_the_jobs_back() {
    for is_lost in [false, true] {
        let fake = FakeRedis::start().await;
        let queue = numbers(Arc::new(connect(&fake).await));
        for number in 0..3 {
            queue.add(Number(number)).await.unwrap();
        }
        let (runs, gate, works) = gated();
        let (arrived, go) = (Arc::new(Notify::new()), Arc::new(Notify::new()));
        fake.fault("take and end", Fault::Hold(arrived.clone(), go.clone()));
        let mut store = connect(&fake).await;
        if is_lost {
            // The held call runs after the client gave up and asked again: it must take nothing.
            store.patience = Duration::from_millis(200);
        }
        let process = Process::start(Arc::new(store), LONG, 1, works).await;
        until("the first job", || runs.lock().unwrap().len() == 1).await;
        gate.add_permits(1);
        timeout(LONG, arrived.notified()).await.unwrap();
        process.workers.stop();
        if is_lost {
            sleep(Duration::from_millis(250)).await;
        }
        go.notify_one();
        process.end().await;
        // The held call of a client that left may still run.
        sleep(Duration::from_millis(50)).await;
        assert_eq!(*runs.lock().unwrap(), [0]);
        let counts = queue.counts().await.unwrap();
        assert_eq!((counts.waiting, counts.active), (2, 0), "lost: {is_lost}");
    }
}

/// QU-15b: a job ends while its worker waits idle. The end is stored at once, and the worker goes on waiting on the same
/// connection.
#[tokio::test]
async fn an_end_does_not_wait_for_an_idle_worker() {
    let fake = FakeRedis::start().await;
    let queue = numbers(Arc::new(connect(&fake).await));
    let (runs, gate, works) = gated();
    let process = Process::start(Arc::new(connect(&fake).await), LONG, 2, works).await;
    queue.add(Number(1)).await.unwrap();
    until("the job", || runs.lock().unwrap().len() == 1).await;
    // The marker is gone, so the next call of `take` is 5 seconds away.
    sleep(Duration::from_millis(200)).await;
    let (takes, connections) = (fake.calls("take"), fake.accepted());
    gate.add_permits(1);
    until("the end", || fake.calls("finish") == 1).await;
    assert_eq!(fake.calls("take"), takes, "the end waited for the worker");
    assert_eq!(queue.counts().await.unwrap().active, 0);
    assert_eq!(fake.accepted(), connections);
    process.end().await;
}

/// QU-15b: a job ends while a call that takes jobs gets no answer. The end does not wait for that.
#[tokio::test]
async fn an_end_does_not_wait_for_a_silent_call() {
    let fake = FakeRedis::start().await;
    let queue = numbers(Arc::new(connect(&fake).await));
    let (runs, gate, works) = gated();
    let mut store = connect(&fake).await;
    store.patience = LONG;
    let process = Process::start(Arc::new(store), LONG * 4, 2, works).await;
    queue.add(Number(1)).await.unwrap();
    until("the job", || runs.lock().unwrap().len() == 1).await;
    sleep(Duration::from_millis(200)).await;
    let (arrived, go) = (Arc::new(Notify::new()), Arc::new(Notify::new()));
    fake.fault("take", Fault::Hold(arrived.clone(), go.clone()));
    queue.add(Number(2)).await.unwrap();
    timeout(LONG, arrived.notified()).await.unwrap();
    gate.add_permits(2);
    // The server runs one command of a connection after the other, but the end is there.
    // Sooner than the renewal, which comes after 10 seconds.
    let sent = until("the end", || fake.has_more());
    timeout(Duration::from_secs(5), sent).await.unwrap();
    go.notify_one();
    until("both ends", || {
        fake.calls("finish") + fake.calls("take and end") >= 2
    })
    .await;
    process.end().await;
    assert_eq!(*runs.lock().unwrap(), [1, 2]);
    assert_eq!(queue.counts().await.unwrap().active, 0);
}

/// QU-15b and QU-8: several jobs that end together share calls, and their slots are filled again.
#[tokio::test]
async fn ends_that_are_ready_together_share_a_call() {
    let fake = FakeRedis::start().await;
    let queue = numbers(Arc::new(connect(&fake).await));
    for number in 0..20 {
        queue.add(Number(number)).await.unwrap();
    }
    let (runs, gate, works) = gated();
    let process = Process::start(Arc::new(connect(&fake).await), LONG, 10, works).await;
    until("ten jobs", || runs.lock().unwrap().len() == 10).await;
    gate.add_permits(10);
    until("the other ten", || runs.lock().unwrap().len() == 20).await;
    let calls = fake.calls("take and end");
    assert!(calls <= 3, "{calls} calls");
    assert_eq!((fake.calls("take"), fake.calls("finish")), (1, 0));
    let counts = queue.counts().await.unwrap();
    assert_eq!((counts.waiting, counts.active), (0, 10));
    gate.add_permits(10);
    process.end().await;
    assert_eq!(queue.counts().await.unwrap().active, 0);
}

/// QU-8: however the calls fail, no more jobs run at a time than there are slots. Nothing lapses, so each runs once.
#[tokio::test]
async fn lost_calls_do_not_exceed_the_concurrency() {
    let fake = FakeRedis::start().await;
    let queue = numbers(Arc::new(connect(&fake).await));
    for number in 0..60 {
        queue.add(Number(number)).await.unwrap();
    }
    for name in ["take and end", "take", "finish"] {
        for fault in [Fault::CloseAfter, Fault::CloseBefore, Fault::CloseAfter] {
            fake.fault(name, Fault::Pass);
            fake.fault(name, fault);
        }
    }
    let state = Arc::new(Mutex::new((0, 0, Vec::new())));
    let seen = state.clone();
    let works = handle(move |job| {
        let seen = seen.clone();
        Box::pin(async move {
            {
                let (running, most, runs) = &mut *seen.lock().unwrap();
                *running += 1;
                *most = (*most).max(*running);
                runs.push(job.data.0);
            }
            sleep(Duration::from_millis(u64::from(job.data.0 % 4) * 5)).await;
            seen.lock().unwrap().0 -= 1;
            Ok(())
        })
    });
    let process = Process::start(Arc::new(connect(&fake).await), LONG, 3, works).await;
    until("all jobs ran", || state.lock().unwrap().2.len() >= 60).await;
    process.end().await;
    let (running, most, mut runs) = std::mem::take(&mut *state.lock().unwrap());
    runs.sort_unstable();
    assert_eq!((running, most), (0, 3));
    assert_eq!(runs, (0..60).collect::<Vec<_>>());
    assert_eq!(queue.counts().await.unwrap().active, 0);
}

/// 1.7: a server that forgot the scripts gets their text, on the same connection, and the call counts as one.
#[tokio::test]
async fn forgotten_scripts_are_sent_again() {
    let fixture = Fixture::new().await;
    let case = fixture.case();
    for round in 0..3 {
        let (id, prefix) = (round.to_string(), format!("t{round}-"));
        fixture.fake.flush_scripts();
        let unknown = fixture.fake.unknown();
        assert!(case.add(job(&id)).await);
        assert_eq!(case.ids(1, &prefix).await, [id.as_str()]);
        let token = format!("{prefix}0");
        assert!(case.finish(&id, &token, End::Completed).await);
        assert_eq!(fixture.fake.unknown(), unknown + 3);
    }
    assert_eq!(case.counts().await, [0; 4]);
    assert_eq!(fixture.fake.accepted(), 1);
}

/// QU-20: the answer of the last call before the stop is lost. Its jobs go back all the same.
#[tokio::test]
async fn a_lost_take_goes_back_at_the_stop() {
    let fake = FakeRedis::start().await;
    let queue = numbers(Arc::new(connect(&fake).await));
    queue.add(Number(1)).await.unwrap();
    fake.fault("take", Fault::SilentAfter);
    let refuses = handle(|_| panic!("a job ran after the stop"));
    let mut store = connect(&fake).await;
    store.patience = Duration::from_secs(2);
    let process = Process::start(Arc::new(store), LONG, 1, refuses).await;
    until("the call", || fake.calls("take") == 1).await;
    process.end().await;
    let counts = queue.counts().await.unwrap();
    assert_eq!((counts.waiting, counts.active), (1, 0));
}

/// QU-15 with the shortest lock: one lost answer to `renew`, to `recover` and to `finish` each leaves time for another
/// try, so the lock does not lapse and the job runs once.
#[tokio::test]
async fn the_shortest_lock_survives_a_lost_answer() {
    let log = Log::capture();
    let fake = Arc::new(FakeRedis::start().await);
    // It never runs ahead of the clock of the worker, however busy the machine is.
    let clock = fake.clone();
    let ticking = tokio::spawn(async move {
        loop {
            sleep(Duration::from_millis(10)).await;
            clock.advance(Duration::from_millis(10));
        }
    });
    let runs = Arc::new(Mutex::new(0));
    let count = runs.clone();
    let works = handle(move |_| {
        *count.lock().unwrap() += 1;
        Box::pin(async {
            // Long enough for a call of `recover` after the one that waits behind the silent `renew`.
            sleep(Duration::from_secs(12)).await;
            Ok(())
        })
    });
    let lock = crate::options::MIN_LOCK;
    let queue = numbers(Arc::new(connect(&fake).await));
    // The first call of `recover` comes before there is a job.
    fake.fault("recover", Fault::Pass);
    for name in ["renew", "recover", "finish"] {
        fake.fault(name, Fault::SilentBefore);
    }
    // Two slots: a job that lapsed would run beside itself.
    let process = Process::start(Arc::new(connect(&fake).await), lock, 2, works).await;
    queue.add(Number(1)).await.unwrap();
    until("the end of the job", || fake.calls("finish") >= 2).await;
    process.end().await;
    ticking.abort();
    assert_eq!(fake.faults_left(), 0);
    assert_eq!(*runs.lock().unwrap(), 1);
    assert_eq!(log.count("stopped responding"), 0);
    let counts = queue.counts().await.unwrap();
    assert_eq!((counts.waiting, counts.active), (0, 0));
}

/// 1.7: a marker can be lost, so an idle worker asks again within 5 seconds. Here a delayed job gets due without one.
#[tokio::test]
async fn an_idle_worker_asks_without_a_marker() {
    let fake = FakeRedis::start().await;
    let ran = Arc::new(Notify::new());
    let done = ran.clone();
    let works = handle(move |_| {
        done.notify_one();
        Box::pin(async { Ok(()) })
    });
    let queue = numbers(Arc::new(connect(&fake).await));
    let delay = Duration::from_secs(3600);
    let options = JobOptions::new().delay(delay);
    queue.add_with(Number(1), options).await.unwrap();
    let process = Process::start(Arc::new(connect(&fake).await), LONG, 1, works).await;
    // The second call follows the marker of `add`; after it there is none.
    until("the worker is idle", || fake.calls("take") >= 2).await;
    fake.advance(delay);
    timeout(LONG, ran.notified()).await.unwrap();
    process.end().await;
}

/// QU-18: Redis goes away while a job runs. The job goes on, its result is stored when Redis is back, and new jobs run.
/// There is one warning, not one for each try.
#[tokio::test]
async fn a_result_waits_for_redis() {
    let begun = std::time::Instant::now();
    let log = Log::capture();
    let fake = FakeRedis::start().await;
    let (started, go) = (Arc::new(Notify::new()), Arc::new(Notify::new()));
    let runs = Arc::new(Mutex::new(Vec::new()));
    let (begin, wait, seen) = (started.clone(), go.clone(), runs.clone());
    let works = handle(move |job| {
        let (begin, wait, seen) = (begin.clone(), wait.clone(), seen.clone());
        Box::pin(async move {
            seen.lock().unwrap().push(job.data.0);
            begin.notify_one();
            if job.data.0 == 1 {
                wait.notified().await;
            }
            Ok(())
        })
    });
    let lock = Duration::from_secs(120);
    let process = Process::start(Arc::new(connect(&fake).await), lock, 1, works).await;
    let queue = numbers(Arc::new(connect(&fake).await));
    queue.add(Number(1)).await.unwrap();
    timeout(LONG, started.notified()).await.unwrap();
    fake.set_down(true);
    go.notify_one();
    until("a warning", || log.count("trying again") > 0).await;
    sleep(Duration::from_millis(400)).await;
    fake.set_down(false);
    queue.add(Number(2)).await.unwrap();
    timeout(LONG, started.notified()).await.unwrap();
    process.end().await;
    assert_eq!(*runs.lock().unwrap(), [1, 2]);
    assert_eq!(queue.counts().await.unwrap().active, 0);
    // One in ten seconds, however long the machine took.
    let most = 1 + begun.elapsed().as_secs() as usize / 10;
    assert!(log.count("trying again") <= most);
}

/// QU-18: when Redis stays away until the lock has lapsed, the result is dropped with a warning, and the job runs again.
/// QU-16: so is the result of a worker whose job was given to another.
#[tokio::test]
async fn a_result_that_comes_too_late_is_dropped() {
    for away in [true, false] {
        let log = Log::capture();
        let fake = FakeRedis::start().await;
        let (started, go) = (Arc::new(Notify::new()), Arc::new(Notify::new()));
        let (begin, wait) = (started.clone(), go.clone());
        let works = handle(move |_| {
            let (begin, wait) = (begin.clone(), wait.clone());
            Box::pin(async move {
                begin.notify_one();
                wait.notified().await;
                Ok(())
            })
        });
        let lock = if away {
            Duration::from_millis(300)
        } else {
            LONG
        };
        let process = Process::start(Arc::new(connect(&fake).await), lock, 1, works).await;
        let queue = numbers(Arc::new(connect(&fake).await));
        queue.add(Number(1)).await.unwrap();
        timeout(LONG, started.notified()).await.unwrap();
        if away {
            fake.set_down(true);
            go.notify_one();
            until("dropped", || log.count("the store cannot be reached") > 0).await;
            fake.set_down(false);
        } else {
            fake.advance(LONG);
            let other = connect(&fake).await;
            assert_eq!(other.recover("numbers", 5).await.unwrap().len(), 1);
            go.notify_one();
            until("dropped", || log.count("its lock had lapsed") > 0).await;
        }
        fake.advance(LONG);
        go.notify_one();
        timeout(LONG, started.notified()).await.unwrap();
        process.end().await;
        assert_eq!(queue.counts().await.unwrap().active, 0);
        assert_eq!(log.count("is dropped (it was done)"), 1);
    }
}

/// QU-20: the shutdown comes while a call that takes jobs is on its way. The call ends, and its jobs go back at once,
/// without an attempt or a stall. Nothing runs.
#[tokio::test]
async fn jobs_that_arrive_after_the_stop_go_back() {
    let fake = FakeRedis::start().await;
    let (arrived, go) = (Arc::new(Notify::new()), Arc::new(Notify::new()));
    fake.fault("take", Fault::Hold(arrived.clone(), go.clone()));
    let queue = numbers(Arc::new(connect(&fake).await));
    for number in 0..3 {
        queue.add(Number(number)).await.unwrap();
    }
    let refuses = handle(|_| panic!("a job ran after the stop"));
    let store = Arc::new(connect(&fake).await);
    let process = Process::start(store, LONG, 2, refuses).await;
    timeout(LONG, arrived.notified()).await.unwrap();
    process.workers.stop();
    go.notify_one();
    process.end().await;
    let counts = queue.counts().await.unwrap();
    assert_eq!((counts.waiting, counts.active), (3, 0));
    let store = connect(&fake).await;
    let tokens = vec!["t".to_owned()];
    let taken = store
        .take("numbers", "w", Vec::new(), call(), tokens, LOCK)
        .await
        .unwrap();
    assert_eq!(
        (taken.jobs[0].data.as_str(), taken.jobs[0].attempt),
        ("0", 1)
    );
}

/// 1.7: an idle worker asks again without a marker, and a waiting call uses one connection again and again.
#[tokio::test]
async fn waiting_connections_are_used_again() {
    let fake = FakeRedis::start().await;
    let store = connect(&fake).await;
    let queues = ["mail".to_owned()];
    for _ in 0..3 {
        store
            .wait(&queues, Duration::from_millis(10))
            .await
            .unwrap();
    }
    assert_eq!(fake.accepted(), 2);
    // A caller that leaves takes its connection along, so that the marker is still there for the next one.
    let waiting = store.wait(&queues, LONG);
    assert!(timeout(Duration::from_millis(50), waiting).await.is_err());
    store.add("mail", job("a")).await.unwrap();
    timeout(LONG, store.wait(&queues, LONG))
        .await
        .unwrap()
        .unwrap();
    store.close().await;
    assert_unavailable(store.counts("mail").await);
}

/// QU-X5: the server is away, too old, or refuses; and what is not a URL for it.
#[tokio::test]
async fn a_bad_server_ends_the_start() {
    let error = |result: pravel::Result<RedisBackend>| result.err().unwrap().to_string();
    let fake = FakeRedis::start().await;
    fake.set_info("redis_version:5.0.7\r\n");
    let shown = fake.url("");
    let text = error(RedisBackend::connect(&shown, None).await);
    assert_eq!(
        text,
        format!("the queue at `{shown}` needs Redis 6.2 or later, found 5.0.7")
    );
    let listener = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
    let url = format!("redis://{}", listener.local_addr().unwrap());
    drop(listener);
    let text = error(RedisBackend::connect(&url, None).await);
    let begin = format!("cannot reach the queue at `{url}`: ");
    assert!(text.starts_with(&begin), "{text}");
    assert!(text.to_lowercase().contains("connection refused"), "{text}");
    for url in [
        "http://127.0.0.1:1",
        "nonsense",
        "redis://",
        "unix:///tmp/x",
    ] {
        let text = error(RedisBackend::connect(url, None).await);
        assert!(text.contains("the URL of the queue is not valid"), "{text}");
    }
}

/// QU-X5: `rediss://` without its feature is refused. With it, the client does not panic for want of a provider.
#[tokio::test]
async fn tls_needs_its_feature() {
    let fake = FakeRedis::start().await;
    let url = fake.url("").replace("redis://", "rediss://");
    let connected = timeout(LONG, RedisBackend::connect(&url, None)).await;
    let text = connected.unwrap().err().unwrap().to_string();
    let expected = if cfg!(feature = "tls") {
        format!("cannot reach the queue at `{url}`: ")
    } else {
        "`rediss://` needs the feature `tls` of pravel-queue".to_owned()
    };
    assert!(text.starts_with(&expected), "{text}");
}

/// QU-X6: a server that may delete keys gives a warning.
#[tokio::test]
async fn eviction_is_warned_about() {
    let log = Log::capture();
    let fake = FakeRedis::start().await;
    connect(&fake).await;
    let warning =
        "Redis may delete jobs when its memory is full: set `maxmemory-policy noeviction`";
    assert_eq!(log.count(warning), 0);
    fake.set_info("redis_version:6.2.0\r\nmaxmemory_policy:allkeys-lru\r\n");
    connect(&fake).await;
    assert_eq!(log.count(warning), 1);
}

/// SEC-1: a password for another host without TLS gives a warning, which names scheme, host and port. The check needs
/// no server.
#[test]
fn a_password_in_plain_text_is_warned_about() {
    let log = Log::capture();
    for url in [
        "redis://:s3cret@localhost",
        "redis://cache:6379",
        "redis://u@cache",
    ] {
        crate::redis::check_url(url).unwrap();
    }
    assert_eq!(log.count("unencrypted"), 0);
    crate::redis::check_url("redis://u:s3cret@cache:6379").unwrap();
    let warning = "the password for `redis://cache:6379` is sent unencrypted";
    assert_eq!(log.count(warning), 1);
    assert!(!log.text().contains("s3cret"));
}

/// SEC-2 and SEC-3: no error, `Debug` or log line has the password or a payload, for a server that is away, one that
/// refuses, one that repeats the password, and a URL that is not one.
#[tokio::test]
async fn secrets_are_not_shown() {
    let log = Log::capture();
    let mut texts = Vec::new();
    let fake = FakeRedis::start().await;
    let url = fake.url("admin:s3cret@");
    let store = RedisBackend::connect(&url, None).await.unwrap();
    for refusal in [
        "NOAUTH Authentication required.",
        "ERR wrong password s3cret for admin\u{1b}[31m",
    ] {
        fake.refuse(refusal);
        let failed = store.counts("mail").await.unwrap_err();
        texts.push(format!("{failed} {failed:?}"));
        let new = NewJob {
            data: "\"p4yload\"".to_owned(),
            ..job("a")
        };
        let failed = store.add("mail", new).await.unwrap_err();
        texts.push(format!("{failed} {failed:?}"));
        let failed = RedisBackend::connect(&url, None).await.err().unwrap();
        texts.push(format!("{failed} {failed:?}"));
    }
    fake.set_down(true);
    for url in [
        url.as_str(),
        "redis://admin:s3cret@",
        "redis://s3cret@ho st",
        "s3cret",
    ] {
        let failed = RedisBackend::connect(url, None).await.err().unwrap();
        texts.push(format!("{failed} {failed:?}"));
    }
    let options = crate::QueueOptions::redis(&url);
    texts.push(format!("{options:?}"));
    texts.push(log.text());
    for text in texts {
        for secret in ["s3cret", "admin", "p4yload", "\u{1b}"] {
            assert!(!text.contains(secret), "{secret} in {text}");
        }
    }
}
