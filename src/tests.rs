//! Processors in an application, on memory and the paused clock of Tokio.

use std::{
    cell::RefCell,
    sync::{
        Arc, Mutex,
        atomic::{AtomicUsize, Ordering},
    },
    time::Duration,
};

use pravel::{
    AppError, BoxFuture, Discoverable, Discovered, Export, Factory, Module, ModuleBuilder,
    ModuleOptions, NoHttp, OnApplicationBootstrap, OnModuleInit, Outcome, Result, ShutdownHandle,
};
use pravel_testing::Test;
use serde::{Deserialize, Serialize};
use tokio::{
    sync::{Notify, mpsc},
    task::JoinHandle,
    time::{Instant, sleep, timeout},
};

use crate::{
    Backoff, Job, JobData, JobOptions, MemoryBackend, Queue, QueueBackend, QueueError, QueueModule,
    QueueOptions, UnrecoverableError, process, test_log::Log,
};

/// How long a test waits for something that must happen.
const LONG: Duration = Duration::from_secs(600);

/// The payload of these tests.
#[derive(Debug, Serialize, Deserialize, PartialEq)]
struct Mail(u32);

impl JobData for Mail {
    const QUEUE: &'static str = "mail";
}

/// A payload of another queue.
#[derive(Serialize, Deserialize)]
struct Video {
    name: String,
}

impl JobData for Video {
    const QUEUE: &'static str = "video";
}

/// Adds the processors of a test.
type Offer = Box<dyn Fn(&mut Discovered)>;

thread_local! {
    /// What the class of the next application offers.
    static OFFER: RefCell<Option<Offer>> = const { RefCell::new(None) };
    /// What the init and bootstrap hooks of it did.
    static HOOKS: RefCell<Vec<&'static str>> = const { RefCell::new(Vec::new()) };
}

/// Notes that a hook ran.
fn note(hook: &'static str) {
    HOOKS.with_borrow_mut(|hooks| hooks.push(hook));
}

/// The options, all in memory.
struct InMemory;

impl ModuleOptions for InMemory {
    type Options = QueueOptions;
    type Imports = ();

    /// Keeps the jobs in this process.
    async fn create((): ()) -> Result<QueueOptions> {
        Ok(QueueOptions::memory().max_job_size(64))
    }
}

/// Other options, for an application with two modules.
struct Elsewhere;

impl ModuleOptions for Elsewhere {
    type Options = QueueOptions;
    type Imports = ();

    /// Names a server that does not exist.
    async fn create((): ()) -> Result<QueueOptions> {
        Ok(QueueOptions::redis("redis://:s3cret@127.0.0.1:1"))
    }
}

/// A class that offers what [`OFFER`] says.
struct Class;

impl Discoverable for Class {
    /// Calls the offer of the test.
    fn discover(self: &Arc<Self>, found: &mut Discovered) {
        OFFER.with_borrow(|offer| {
            if let Some(offer) = offer {
                offer(found);
            }
        });
    }
}

impl OnModuleInit for Class {
    /// Notes the hook.
    async fn on_module_init(&self) -> Result<()> {
        note("init");
        Ok(())
    }
}

/// The root module, whose queues are those of `O`.
struct Root<O: ModuleOptions<Options = QueueOptions>> {
    queues: Arc<QueueModule<O>>,
    class: Arc<Class>,
}

impl<O: ModuleOptions<Options = QueueOptions>> Module for Root<O> {
    type Imports = (Arc<QueueModule<O>>,);

    /// Creates the class.
    async fn create((queues,): Self::Imports) -> Result<Self> {
        let class = Arc::new(Class);
        Ok(Self { queues, class })
    }

    /// Offers the class and registers the hooks.
    fn configure(self: &Arc<Self>, module: &mut ModuleBuilder) {
        module.discover(&self.class);
        module.on_module_init(&self.class);
        module.on_application_bootstrap(self);
    }
}

impl<O: ModuleOptions<Options = QueueOptions>, T: JobData> Export<Queue<T>> for Root<O> {
    /// Hands the queue on.
    fn export(&self) -> Arc<Queue<T>> {
        self.queues.export()
    }
}

impl<O: ModuleOptions<Options = QueueOptions>> OnApplicationBootstrap for Root<O> {
    /// Adds a job and gives it time to run, which it must not do (QU-7).
    async fn on_application_bootstrap(&self) -> Result<()> {
        let queue: Arc<Queue<Mail>> = self.export();
        queue.add(Mail(0)).await?;
        sleep(Duration::from_secs(60)).await;
        assert_eq!(queue.counts().await?.waiting, 1);
        note("bootstrap");
        Ok(())
    }
}

/// An application that serves its processors.
struct Serving {
    mail: Arc<Queue<Mail>>,
    handle: ShutdownHandle,
    task: JoinHandle<Result<(), AppError>>,
}

impl Serving {
    /// Starts an application whose class offers `offer`. It waits `drain` for running jobs.
    async fn start(drain: Duration, offer: impl Fn(&mut Discovered) + 'static) -> Self {
        OFFER.set(Some(Box::new(offer)));
        let mut app = Factory::create_with_adapter::<Root<InMemory>, _>(NoHttp)
            .await
            .unwrap();
        app.set_shutdown_timeout(Some(drain));
        Self {
            mail: app.get(),
            handle: app.shutdown_handle(),
            task: tokio::spawn(app.serve_connected()),
        }
    }

    /// Stops it, and returns when the shutdown is over.
    async fn stop(self) {
        self.handle.shutdown();
        timeout(LONG, self.task).await.unwrap().unwrap().unwrap();
    }

    /// Waits until no job waits, runs or is delayed.
    async fn idle(&self) {
        let idle = async {
            loop {
                let counts = self.mail.counts().await.unwrap();
                if counts.waiting + counts.active + counts.delayed == 0 {
                    return;
                }
                sleep(Duration::from_millis(10)).await;
            }
        };
        timeout(LONG, idle).await.unwrap();
    }
}

/// Returns an offer of one processor of `mail`, called `A::send`.
fn mail<Fut>(
    concurrency: usize,
    run: impl Fn(Job<Mail>) -> Fut + Send + Sync + 'static,
) -> impl Fn(&mut Discovered) + 'static
where
    Fut: Future<Output: Outcome> + Send + 'static,
{
    let run = Arc::new(run);
    move |found| {
        let run = run.clone();
        process("mail")
            .concurrency(concurrency)
            .bind(found, "A::send", move |job| run(job));
    }
}

/// Starts an application that must not start, and returns the text of its error.
async fn start_error<M: Module>(offer: impl Fn(&mut Discovered) + 'static) -> String {
    OFFER.set(Some(Box::new(offer)));
    HOOKS.take();
    let error = match Factory::create_application_context::<M>().await {
        Ok(_) => panic!("the application started"),
        Err(error) => error.to_string(),
    };
    assert!(HOOKS.take().is_empty(), "a hook ran");
    error
}

/// QU-6, QU-X1 to QU-X3: declarations that are wrong end the start before the first hook.
#[tokio::test(start_paused = true)]
async fn wrong_processors_end_the_start() {
    let text = start_error::<Root<InMemory>>(|found| {
        process("mail").bind(found, "A::send", |_: Job<Mail>| async {});
        process("mail").bind(found, "B::run", |_: Job<Mail>| async {});
    });
    assert_eq!(
        text.await,
        "invalid handler `B::run`: the queue `mail` already has the processor `A::send`. For several kinds of job, make the payload an enum"
    );
    let text = start_error::<Root<InMemory>>(|found| {
        process("mail").bind(found, "A::send", |_: Job<Video>| async {});
    });
    assert_eq!(
        text.await,
        "invalid handler `A::send`: it takes jobs of the queue `video`, but is declared for `mail`"
    );
    let text = start_error::<Root<InMemory>>(|found| {
        process("my mail").bind(found, "A::send", |_: Job<Mail>| async {});
    });
    assert_eq!(
        text.await,
        "invalid handler `A::send`: a queue name has 1 to 64 letters, digits, `-`, `_` or `.`"
    );
}

/// A root module that imports two different `QueueModule`s.
struct Twice;

/// The second options, in memory too.
struct AlsoInMemory;

impl ModuleOptions for AlsoInMemory {
    type Options = QueueOptions;
    type Imports = ();

    /// Keeps the jobs in this process.
    async fn create((): ()) -> Result<QueueOptions> {
        Ok(QueueOptions::memory())
    }
}

impl Module for Twice {
    type Imports = (Arc<Root<InMemory>>, Arc<QueueModule<AlsoInMemory>>);

    /// Creates the module.
    async fn create(_imports: Self::Imports) -> Result<Self> {
        Ok(Self)
    }
}

/// QU-X4: a processor belongs to one `QueueModule`.
#[tokio::test(start_paused = true)]
async fn two_modules_end_the_start() {
    let text = start_error::<Twice>(mail(1, |_| async {})).await;
    assert_eq!(
        text,
        "invalid handler `A::send`: the application has two `QueueModule`s. Use the same options in every import"
    );
}

/// QU-X3 for a queue without a processor, and the options that `add` checks.
#[tokio::test(start_paused = true)]
async fn add_checks_its_input() {
    /// A payload whose queue has a bad name.
    #[derive(Serialize, Deserialize)]
    struct Bad;
    impl JobData for Bad {
        const QUEUE: &'static str = "a b";
    }
    let context = Factory::create_application_context::<Root<InMemory>>();
    let context = context.await.unwrap();
    let error = context.get::<Queue<Bad>>().add(Bad).await.unwrap_err();
    assert_eq!(
        error.to_string(),
        "the queue is not available: a queue name has 1 to 64 letters, digits, `-`, `_` or `.`"
    );
    let queue = context.get::<Queue<Video>>();
    let video = |length: usize| Video {
        name: "x".repeat(length),
    };
    // The JSON around the text has 11 bytes.
    queue.add(video(53)).await.unwrap();
    let error = queue.add(video(54)).await.unwrap_err();
    assert!(
        matches!(
            error,
            QueueError::TooLarge {
                size: 65,
                limit: 64
            }
        ),
        "{error}"
    );
    let options = JobOptions::new().job_id("a b");
    let error = queue.add_with(video(1), options).await.unwrap_err();
    assert!(matches!(error, QueueError::InvalidId));
    assert!(matches!(queue.retry("x").await, Err(QueueError::NotFound)));
    assert!(matches!(queue.remove("x").await, Err(QueueError::NotFound)));
}

/// QU-7: nothing runs before the last `on_application_bootstrap` is done, and nothing at all in an application
/// context, which can add.
#[tokio::test(start_paused = true)]
async fn jobs_run_after_bootstrap_only() {
    let runs = Arc::new(AtomicUsize::new(0));
    let count = runs.clone();
    let offer = move || {
        let count = count.clone();
        mail(1, move |_| {
            count.fetch_add(1, Ordering::SeqCst);
            async {}
        })
    };
    OFFER.set(Some(Box::new(offer())));
    let mut context = Factory::create_application_context::<Root<InMemory>>()
        .await
        .unwrap();
    let queue = context.get::<Queue<Mail>>();
    assert!(queue.add(Mail(1)).await.unwrap().is_new);
    sleep(Duration::from_secs(3600)).await;
    assert_eq!(queue.counts().await.unwrap().waiting, 2);
    context.close().await.unwrap();
    assert_eq!(runs.load(Ordering::SeqCst), 0);
    // The assertion inside `on_application_bootstrap` watches this one.
    let app = Serving::start(LONG, offer()).await;
    app.idle_after_bootstrap().await;
    assert_eq!(runs.load(Ordering::SeqCst), 1);
    app.stop().await;
}

impl Serving {
    /// Waits until the application serves, and until the job of the bootstrap hook is done.
    async fn idle_after_bootstrap(&self) {
        let serving = async {
            while self.mail.counts().await.unwrap().workers == 0 {
                sleep(Duration::from_millis(10)).await;
            }
        };
        timeout(LONG, serving).await.unwrap();
        self.idle().await;
    }
}

/// QU-8 and QU-5: as many jobs run at a time as the processor allows, a slot that gets free is used at once, and an
/// idle worker is not late for a delayed job.
#[tokio::test(start_paused = true)]
async fn concurrency_limits_the_running_jobs() {
    let running = Arc::new(AtomicUsize::new(0));
    let most = Arc::new(AtomicUsize::new(0));
    let ends = Arc::new(Mutex::new(Vec::new()));
    let (now, peak, done) = (running.clone(), most.clone(), ends.clone());
    let app = Serving::start(
        LONG,
        mail(3, move |job| {
            let (now, peak, done) = (now.clone(), peak.clone(), done.clone());
            async move {
                peak.fetch_max(now.fetch_add(1, Ordering::SeqCst) + 1, Ordering::SeqCst);
                sleep(Duration::from_secs(10)).await;
                now.fetch_sub(1, Ordering::SeqCst);
                done.lock().unwrap().push((job.data.0, Instant::now()));
            }
        }),
    )
    .await;
    app.idle_after_bootstrap().await;
    ends.lock().unwrap().clear();
    let begin = Instant::now();
    for number in 1..=7 {
        app.mail.add(Mail(number)).await.unwrap();
    }
    app.idle().await;
    assert_eq!(most.load(Ordering::SeqCst), 3);
    let last = ends.lock().unwrap().last().unwrap().1;
    assert!(last - begin < Duration::from_secs(31), "{:?}", last - begin);
    let begin = Instant::now();
    let delay = Duration::from_millis(7300);
    app.mail
        .add_with(Mail(8), JobOptions::new().delay(delay))
        .await
        .unwrap();
    app.idle().await;
    let took = ends.lock().unwrap().last().unwrap().1 - begin;
    let expected = delay + Duration::from_secs(10);
    assert!(took >= expected && took <= expected + Duration::from_secs(1));
    app.stop().await;
}

/// QU-9, QU-12 and QU-13: an error and a panic, also of a method that is not `async`, fail the attempt; the pauses
/// double; the last failure is kept and logged, and `retry` runs the job again.
#[tokio::test(start_paused = true)]
async fn failures_are_tried_again_and_kept() {
    let log = Log::capture();
    let times = Arc::new(Mutex::new(Vec::new()));
    let seen = times.clone();
    let app = Serving::start(
        LONG,
        mail(1, move |job| {
            if job.data.0 == 1 {
                let mut seen = seen.lock().unwrap();
                seen.push((job.attempt(), job.is_last_attempt(), Instant::now()));
                drop(seen);
                assert!(job.attempt() != 2, "it is the second");
            }
            async move {
                match job.data.0 {
                    1 => Err(std::io::Error::other("no\nluck")),
                    _ => Ok(()),
                }
            }
        }),
    )
    .await;
    app.idle_after_bootstrap().await;
    let options = JobOptions::new()
        .attempts(3)
        .backoff(Backoff::Exponential(Duration::from_secs(2)))
        .job_id("one");
    app.mail.add_with(Mail(1), options).await.unwrap();
    app.idle().await;
    let times: Vec<_> = std::mem::take(&mut *times.lock().unwrap());
    let numbers: Vec<_> = times.iter().map(|(n, last, _)| (*n, *last)).collect();
    assert_eq!(numbers, [(1, false), (2, false), (3, true)]);
    let pauses: Vec<u64> = times
        .windows(2)
        .map(|pair| (pair[1].2 - pair[0].2).as_secs())
        .collect();
    assert_eq!(pauses, [2, 4]);
    let failed = app.mail.get_failed(10).await.unwrap().remove(0);
    assert_eq!((&*failed.id, &*failed.error), ("one", "no\\nluck"));
    assert_eq!((failed.data, failed.attempts), (1.into(), 3));
    for line in [
        "WARN pravel_queue::worker: job `one` of `mail` failed (attempt 1 of 3), next in 2s: no\\nluck",
        "WARN pravel_queue::worker: job `one` of `mail` failed (attempt 2 of 3), next in 4s: the processor panicked: it is the second",
        "ERROR pravel_queue::worker: job `one` of `mail` failed for good (attempt 3 of 3): no\\nluck",
    ] {
        assert_eq!(log.count(line), 1, "{line} in {}", log.text());
    }
    app.mail.retry("one").await.unwrap();
    app.idle().await;
    assert_eq!(app.mail.counts().await.unwrap().failed, 1);
    assert_eq!(log.count("failed for good (attempt 3 of 3)"), 2);
    app.stop().await;
}

/// An error that was caused by one that is final.
#[derive(Debug)]
struct Outer(UnrecoverableError);

impl std::fmt::Display for Outer {
    /// Writes a text of its own.
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str("outer")
    }
}

impl std::error::Error for Outer {
    /// Returns the cause.
    fn source(&self) -> Option<&(dyn std::error::Error + 'static)> {
        Some(&self.0)
    }
}

/// QU-13: an `UnrecoverableError`, also as the cause of another error, skips the attempts that are left.
#[tokio::test(start_paused = true)]
async fn an_unrecoverable_error_is_final() {
    let app = Serving::start(
        LONG,
        mail(1, |job| async move {
            let error = UnrecoverableError::new("gone");
            match job.data.0 {
                0 => Ok(()),
                1 => Err(pravel::Exception::from(error)),
                _ => Err(Outer(error).into()),
            }
        }),
    )
    .await;
    app.idle_after_bootstrap().await;
    for number in [1, 2] {
        let options = JobOptions::new().attempts(9);
        app.mail.add_with(Mail(number), options).await.unwrap();
        app.idle().await;
        sleep(Duration::from_millis(5)).await;
    }
    let failed = app.mail.get_failed(10).await.unwrap();
    let shown: Vec<_> = failed.iter().map(|j| (&*j.error, j.attempts)).collect();
    assert_eq!(shown, [("outer", 1), ("gone", 1)]);
    app.stop().await;
}

/// QU-11 and SEC-3: a payload of another shape fails for good without running. The text of `serde` is stored; the log
/// quotes nothing of the payload.
#[tokio::test(start_paused = true)]
async fn a_payload_of_another_shape_fails() {
    /// An older version of the payload of `mail`.
    #[derive(Serialize, Deserialize)]
    struct Old(String);
    impl JobData for Old {
        const QUEUE: &'static str = "mail";
    }
    let log = Log::capture();
    let app = Serving::start(
        LONG,
        mail(1, |job| async move { assert_eq!(job.data.0, 0) }),
    )
    .await;
    app.idle_after_bootstrap().await;
    let old = Queue::<Old>::new(app.mail.shared());
    let options = JobOptions::new().attempts(5);
    old.add_with(Old("p4yload".to_owned()), options)
        .await
        .unwrap();
    app.idle().await;
    let failed = app.mail.get_failed(1).await.unwrap().remove(0);
    assert!(failed.error.starts_with("the payload is not a `"));
    assert!(failed.error.contains("invalid type: string"));
    assert_eq!(failed.data, "p4yload");
    assert_eq!(log.count("failed for good (attempt 1 of 5)"), 1);
    assert!(!log.text().contains("p4yload"));
    app.stop().await;
}

/// QU-10: a queue that nobody works on is warned about at once and then once a minute, and only by `add`.
#[tokio::test(start_paused = true)]
async fn a_queue_without_a_worker_is_warned_about() {
    let log = Log::capture();
    let app = Serving::start(LONG, mail(1, |_| async {})).await;
    app.idle_after_bootstrap().await;
    let video = Queue::<Video>::new(app.mail.shared());
    let add = async || {
        let name = String::new();
        video.add(Video { name }).await.unwrap();
        app.mail.add(Mail(1)).await.unwrap();
        log.count("the queue `video` has no worker: its jobs wait")
    };
    assert_eq!(add().await, 1);
    sleep(Duration::from_secs(59)).await;
    assert_eq!(add().await, 1);
    sleep(Duration::from_secs(1)).await;
    assert_eq!(add().await, 2);
    // The bootstrap hook added a job before the worker was there.
    assert_eq!(log.count("the queue `mail` has no worker"), 1);
    assert_eq!(video.counts().await.unwrap().workers, 0);
    assert_eq!(app.mail.counts().await.unwrap().workers, 1);
    app.stop().await;
}

/// QU-10: a worker whose slots are full for longer than 30 seconds still counts, and keeps its job (QU-15).
#[tokio::test(start_paused = true)]
async fn a_long_job_keeps_its_lock() {
    let log = Log::capture();
    let runs = Arc::new(AtomicUsize::new(0));
    let count = runs.clone();
    let app = Serving::start(
        LONG,
        mail(1, move |job| {
            let count = count.clone();
            async move {
                if job.data.0 == 1 {
                    count.fetch_add(1, Ordering::SeqCst);
                    sleep(Duration::from_secs(300)).await;
                }
            }
        }),
    )
    .await;
    app.idle_after_bootstrap().await;
    app.mail.add(Mail(1)).await.unwrap();
    for _ in 0..29 {
        sleep(Duration::from_secs(10)).await;
        let counts = app.mail.counts().await.unwrap();
        assert_eq!((counts.active, counts.workers), (1, 1));
    }
    app.idle().await;
    assert_eq!(runs.load(Ordering::SeqCst), 1);
    assert_eq!(log.count("lapsed") + log.count("stopped responding"), 0);
    app.stop().await;
}

/// QU-19: the shutdown takes no more jobs and waits for the running one, which can still add.
#[tokio::test(start_paused = true)]
async fn shutdown_waits_for_running_jobs() {
    let log = Log::capture();
    let (started, mut starts) = mpsc::unbounded_channel();
    let slot: Arc<Mutex<Option<Arc<Queue<Mail>>>>> = Arc::default();
    let own = slot.clone();
    let app = Serving::start(
        LONG,
        mail(1, move |job| {
            let (started, own) = (started.clone(), own.clone());
            async move {
                started.send(job.data.0).unwrap();
                if job.data.0 == 1 {
                    sleep(Duration::from_secs(120)).await;
                    let queue = own.lock().unwrap().clone().unwrap();
                    queue.add(Mail(3)).await.unwrap();
                }
            }
        }),
    )
    .await;
    app.idle_after_bootstrap().await;
    *slot.lock().unwrap() = Some(app.mail.clone());
    app.mail.add(Mail(1)).await.unwrap();
    app.mail.add(Mail(2)).await.unwrap();
    assert_eq!(starts.recv().await, Some(0));
    assert_eq!(starts.recv().await, Some(1));
    let (queue, begin) = (app.mail.clone(), Instant::now());
    app.stop().await;
    assert!(begin.elapsed() >= Duration::from_secs(120));
    assert!(starts.try_recv().is_err(), "a job started after the stop");
    let counts = queue.counts().await.unwrap();
    assert_eq!((counts.waiting, counts.active), (2, 0));
    // QU-22: what the memory still held.
    assert_eq!(log.count("2 jobs in memory are lost: 2 of `mail`"), 1);
    assert_eq!(log.count("jobs are kept in memory"), 1);
    assert_eq!(log.count("outlived"), 0);
}

/// QU-21: a job that outlives the timeout is named, its lock lapses, and another worker runs it.
#[tokio::test(start_paused = true)]
async fn a_job_that_outlives_the_shutdown_is_named() {
    let log = Log::capture();
    let (started, mut starts) = mpsc::unbounded_channel();
    let app = Serving::start(
        Duration::from_secs(5),
        mail(1, move |job| {
            let started = started.clone();
            async move {
                started.send(()).unwrap();
                if job.data.0 == 1 {
                    std::future::pending::<()>().await;
                }
            }
        }),
    )
    .await;
    app.idle_after_bootstrap().await;
    starts.recv().await.unwrap();
    let options = JobOptions::new().job_id("slow");
    app.mail.add_with(Mail(1), options).await.unwrap();
    starts.recv().await.unwrap();
    let store = app.mail.shared();
    app.stop().await;
    assert_eq!(
        log.count("these jobs outlived the shutdown and run again when their locks have lapsed: `slow` of `mail` (A::send)"),
        1
    );
    // Nobody renews the lock any more.
    sleep(Duration::from_secs(30)).await;
    let lapsed = store.backend().recover("mail", 1).await.unwrap();
    assert_eq!(lapsed.len(), 1);
    assert!(!lapsed[0].failed);
}

/// QU-22: the warning at the end counts the jobs of each queue, failed ones too, and leaves out completed ones.
#[tokio::test(start_paused = true)]
async fn memory_says_what_it_loses() {
    let log = Log::capture();
    let store = Arc::new(MemoryBackend::new());
    store.close().await;
    assert_eq!(log.count("lost"), 0);
    let shared = crate::queue::Shared::new(store.clone(), 1000);
    let mail = Queue::<Mail>::new(shared.clone());
    mail.add(Mail(1)).await.unwrap();
    let options = JobOptions::new().delay(LONG);
    mail.add_with(Mail(2), options).await.unwrap();
    let name = String::new();
    Queue::new(shared).add(Video { name }).await.unwrap();
    store.close().await;
    let text = "3 jobs in memory are lost: 2 of `mail`, 1 of `video`";
    assert_eq!(log.count(text), 1);
}

/// 1.4: a test that replaces the store opens no connection, whatever the options say.
#[tokio::test(start_paused = true)]
async fn the_store_can_be_replaced() {
    OFFER.set(None);
    let store: Arc<dyn QueueBackend> = Arc::new(MemoryBackend::new());
    let module = Test::create_testing_module::<Root<Elsewhere>>()
        .override_provider::<dyn QueueBackend>()
        .use_value(store.clone())
        .compile()
        .await
        .unwrap();
    let context = module.create_application_context().await.unwrap();
    context.get::<Queue<Mail>>().add(Mail(5)).await.unwrap();
    assert_eq!(store.counts("mail").await.unwrap().waiting, 2);
}

/// QU-X5 in an application: without the replacement the start fails, and shows no password.
#[tokio::test]
async fn a_server_that_is_away_ends_the_start() {
    let text = start_error::<Root<Elsewhere>>(|_| {}).await;
    assert!(
        text.contains("cannot reach the queue at `redis://127.0.0.1:1`"),
        "{text}"
    );
    assert!(!text.contains("s3cret"));
}

/// QU-17: a handler that blocks its thread keeps its job while another thread renews the lock.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_blocking_handler_is_renewed_on_another_thread() {
    let store = Arc::new(MemoryBackend::new());
    let lock = Duration::from_secs(2);
    let workers = crate::worker::Workers::new(store.clone(), lock, 0);
    let (release, blocked) = std::sync::mpsc::channel::<()>();
    let (blocked, started) = (Mutex::new(blocked), Arc::new(Notify::new()));
    let begin = started.clone();
    let processor = process("mail").processor("A::send", move |_: Job<Mail>| {
        begin.notify_one();
        // Returns when the test drops the sender.
        let _ = blocked.lock().unwrap().recv();
        async {}
    });
    workers.register(vec![Arc::new(processor)]).unwrap();
    let server = Box::new(crate::worker::WorkerServer {
        workers: workers.clone(),
    });
    let (stop, stopped) = tokio::sync::oneshot::channel::<()>();
    let shutdown: BoxFuture<'static, ()> = Box::pin(async {
        let _ = stopped.await;
    });
    let running = pravel::ConnectedServer::start(server, shutdown);
    let task = tokio::spawn(running.await.unwrap());
    let queue = Queue::<Mail>::new(crate::queue::Shared::new(store.clone(), 100));
    queue.add(Mail(1)).await.unwrap();
    timeout(LONG, started.notified()).await.unwrap();
    // Longer than the lock: without a renewal the job would have lapsed, and failed.
    sleep(lock * 2).await;
    let counts = queue.counts().await.unwrap();
    assert_eq!((counts.active, counts.failed), (1, 0));
    drop(release);
    stop.send(()).unwrap();
    timeout(LONG, task).await.unwrap().unwrap().unwrap();
    assert_eq!(queue.counts().await.unwrap().active, 0);
}
