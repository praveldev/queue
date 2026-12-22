//! `#[process]` in classes that `#[module]` finds (DM-R1 to DM-R4), next to the same class by hand.

#![deny(warnings)]
#![allow(clippy::unwrap_used, missing_docs)]

use std::{sync::Mutex, time::Duration};

use pravel::{Discoverable, Discovered, NoHttp, prelude::*};
use pravel_queue::{Job, JobData, Queue, QueueModule, QueueOptions, process};
use serde::{Deserialize, Serialize};
use tokio::time::{sleep, timeout};

/// The jobs of the queue `mail`.
#[derive(Serialize, Deserialize)]
pub enum MailJob {
    Welcome { user_id: i64 },
    Invoice { order_id: i64 },
}

impl JobData for MailJob {
    const QUEUE: &'static str = "mail";
}

/// Declares a payload of one number.
macro_rules! number {
    ($name:ident, $queue:literal) => {
        /// A payload.
        #[derive(Serialize, Deserialize)]
        pub struct $name(pub i64);

        impl JobData for $name {
            const QUEUE: &'static str = $queue;
        }
    };
}

number!(Plain, "plain");
number!(Silent, "silent");
number!(ByHand, "by-hand");

/// Where the jobs are kept.
pub struct AppQueue;

impl ModuleOptions for AppQueue {
    type Options = QueueOptions;
    type Imports = ();

    /// Keeps the jobs in memory.
    async fn create((): ()) -> Result<QueueOptions> {
        Ok(QueueOptions::memory())
    }
}

/// What the methods did.
#[injectable]
impl Record {
    fn new() -> Self {
        Self {
            lines: Mutex::new(Vec::new()),
        }
    }
}

/// Collects lines.
pub struct Record {
    lines: Mutex<Vec<String>>,
}

impl Record {
    /// Adds a line.
    fn add(&self, line: String) {
        self.lines.lock().unwrap().push(line);
    }
}

/// Stands for the crate of the events: an attribute of another crate in the same class.
mod events {
    use pravel::Discovered;

    /// A listener of an event.
    pub(crate) struct OnEvent(&'static str);

    /// Names the event.
    pub(crate) fn on_event(name: &'static str) -> OnEvent {
        OnEvent(name)
    }

    /// What is collected.
    pub(crate) struct Listener(pub(crate) &'static str, pub(crate) &'static str);

    impl OnEvent {
        /// Adds the listener.
        pub(crate) fn bind<F>(self, found: &mut Discovered, method: &'static str, _run: F) {
            found.add(Listener(self.0, method));
        }
    }
}
use events::on_event;

/// The names of the listeners that were found.
static LISTENERS: Mutex<Vec<(&'static str, &'static str)>> = Mutex::new(Vec::new());

/// Collects the listeners.
pub struct EventsModule;

impl Module for EventsModule {
    type Imports = ();

    /// Creates the module.
    async fn create((): ()) -> Result<Self> {
        Ok(Self)
    }

    /// Asks for the listeners.
    fn configure(self: &Arc<Self>, module: &mut ModuleBuilder) {
        module.collect::<events::Listener, _>(|found| {
            LISTENERS
                .lock()
                .unwrap()
                .extend(found.iter().map(|listener| (listener.0, listener.1)));
            Ok(())
        });
    }
}

/// Several processors of every form, and a listener of another crate.
#[injectable]
impl MailProcessor {
    fn constructor(record: Record);

    /// Works on every kind of job of one payload.
    #[process("mail", concurrency = 5)]
    async fn send(job: Job<MailJob>) -> Result<()> {
        self.record.add(match &job.data {
            MailJob::Welcome { user_id } => format!("welcome {user_id} {}", job.attempt()),
            MailJob::Invoice { order_id } => format!("invoice {order_id}"),
        });
        Ok(())
    }

    /// Is not async, and has an error that is no `Exception`.
    #[process("plain")]
    fn plain(&self, job: Job<Plain>) -> Result<i64, std::num::ParseIntError> {
        self.record.add(format!("plain {}", job.data.0));
        "x".parse()
    }

    /// Returns nothing.
    #[process("silent")]
    async fn silent(job: Job<Silent>) {
        self.record.add(format!("silent {}", job.data.0));
    }

    /// Belongs to another crate.
    #[on_event("order.created")]
    async fn on_created() {}
}

/// The same without macros.
#[injectable]
impl HandWritten {
    fn constructor(record: Record);

    /// Works on a job.
    async fn run(&self, job: Job<ByHand>) -> Result<()> {
        self.record.add(format!("by hand {}", job.data.0));
        Ok(())
    }
}

impl Discoverable for HandWritten {
    /// Offers the processor.
    fn discover(self: &Arc<Self>, found: &mut Discovered) {
        let this = self.clone();
        process("by-hand").concurrency(5).bind(
            found,
            "HandWritten::run",
            move |job: Job<ByHand>| {
                let this = this.clone();
                async move { this.run(job).await }
            },
        );
    }
}

/// Adds jobs.
#[injectable]
impl UsersService {
    fn constructor(
        mail: Queue<MailJob>,
        plain: Queue<Plain>,
        silent: Queue<Silent>,
        by_hand: Queue<ByHand>,
    );

    /// Adds one job to each queue and two to `mail`.
    pub async fn register() -> Result<()> {
        self.mail.add(MailJob::Welcome { user_id: 7 }).await?;
        self.mail.add(MailJob::Invoice { order_id: 8 }).await?;
        self.plain.add(Plain(1)).await?;
        self.silent.add(Silent(2)).await?;
        self.by_hand.add(ByHand(3)).await?;
        Ok(())
    }

    /// Tells how many jobs of `plain` have failed.
    pub async fn failed() -> Result<u64> {
        Ok(self.plain.counts().await?.failed)
    }
}

/// The root module.
#[module(
    imports = [QueueModule<AppQueue>, EventsModule],
    providers = [Record, UsersService, MailProcessor, HandWritten],
    exports = [Record, UsersService],
)]
pub struct AppModule;

/// Each method runs with its job, wherever it was declared, and `Queue<T>` is injected for every `T` from one import.
#[tokio::test(start_paused = true)]
async fn declared_methods_work_on_their_queues() {
    let app = Factory::create_with_adapter::<AppModule, _>(NoHttp)
        .await
        .unwrap();
    let (users, record) = (app.get::<UsersService>(), app.get::<Record>());
    let handle = app.shutdown_handle();
    let task = tokio::spawn(app.serve_connected());
    users.register().await.unwrap();
    let done = async {
        while record.lines.lock().unwrap().len() < 5 {
            sleep(Duration::from_millis(10)).await;
        }
    };
    timeout(Duration::from_secs(60), done).await.unwrap();
    handle.shutdown();
    task.await.unwrap().unwrap();
    let mut lines = record.lines.lock().unwrap().clone();
    lines.sort();
    let expected = [
        "by hand 3",
        "invoice 8",
        "plain 1",
        "silent 2",
        "welcome 7 1",
    ];
    assert_eq!(lines, expected);
    assert_eq!(users.failed().await.unwrap(), 1);
    assert_eq!(
        *LISTENERS.lock().unwrap(),
        [("order.created", "MailProcessor::on_created")]
    );
}
