---
name: pravel-queue
description: "Background jobs for Pravel (Rust) on Redis or memory, the counterpart of @nestjs/bullmq. Use when adding a queue, job, worker, processor, @Processor, @InjectQueue, BullModule, retries, backoff or delayed jobs."
---

# pravel-queue

## Install

```toml
pravel = { git = "https://github.com/praveldev/pravel" }
pravel-queue = { git = "https://github.com/praveldev/queue" }
serde = { version = "1", features = ["derive"] }
```

Or `pravel add pravel-queue`.

| Feature | Adds |
|---|---|
| `tls` | `rediss://` URLs |

## Minimal example

```rust
use std::time::Duration;

use pravel::prelude::*;
use pravel_queue::{Backoff, Job, JobData, JobOptions, Queue, QueueModule, QueueOptions, process};
use serde::{Deserialize, Serialize};

/// The jobs of the queue `mail`.
#[derive(Serialize, Deserialize)]
pub struct Welcome {
    /// Who to write to.
    pub user_id: i64,
}

impl JobData for Welcome {
    const QUEUE: &'static str = "mail";
}

/// Where the jobs are kept (`forRoot`).
pub struct AppQueue;

impl ModuleOptions for AppQueue {
    type Options = QueueOptions;
    type Imports = ();

    /// In memory. For production: `QueueOptions::redis("redis://..")`.
    async fn create((): ()) -> Result<QueueOptions> {
        Ok(QueueOptions::memory())
    }
}

/// Works on the jobs.
#[injectable]
impl MailProcessor {
    /// Sends the mail. An `Err` fails the attempt.
    #[process("mail", concurrency = 5)]
    async fn send(job: Job<Welcome>) -> Result<()> {
        println!("welcome {}, job {}", job.data.user_id, job.id());
        Ok(())
    }
}

/// Adds jobs.
#[injectable]
impl UsersService {
    fn constructor(mail: Queue<Welcome>);

    /// Tries three times, one second apart and then two.
    pub async fn register(user_id: i64) -> Result<()> {
        let options = JobOptions::new().attempts(3).backoff(Backoff::Exponential(Duration::from_secs(1)));
        self.mail.add_with(Welcome { user_id }, options).await?;
        Ok(())
    }
}

/// The application.
#[module(
    imports = [QueueModule<AppQueue>],
    providers = [UsersService, MailProcessor],
    exports = [UsersService, Queue<Welcome>],
)]
pub struct AppModule;

/// Adds a job. An application context takes no jobs, so it stays waiting.
#[pravel::main]
async fn main() -> Result<(), AppError> {
    let mut app = Factory::create_application_context::<AppModule>().await?;
    app.get::<UsersService>().register(7).await.expect("the job is stored");
    let counts = app.get::<Queue<Welcome>>().counts().await.expect("the store answers");
    assert_eq!(counts.waiting, 1);
    app.close().await
}
```

## Common tasks

| Task | API |
|---|---|
| Run the workers with HTTP | `Factory::create::<AppModule>()`, then `app.listen(3000)` |
| Run the workers without HTTP | `Factory::create_with_adapter::<AppModule, _>(pravel::NoHttp)`, then `app.serve_connected()` |
| Wait for running jobs on shutdown | `app.enable_shutdown_hooks()` |
| Add a job | `queue.add(data)`, `queue.add_with(data, options)` give `Added { id, is_new }` |
| Delay, priority (lower goes first) | `JobOptions::new().delay(duration).priority(1)` |
| Add only once | `.job_id("welcome:7")` (1 to 256 bytes, no white space) |
| Fail without more attempts | `return Err(UnrecoverableError::new("no such user").into())` |
| Inspect and repair | `counts()`, `get_failed(limit)`, `retry(&id)`, `remove(&id)` |
| In the processor | `job.data`, `job.id()`, `job.attempt()`, `job.is_last_attempt()` |
| Store options | `prefix("shop")`, `lock_duration(..)`, `max_stalled(n)`, `max_job_size(bytes)` |

Defaults: 1 attempt, no backoff, completed job ids kept 1 hour, lock 30 seconds (at least 5), `max_stalled` 1, payload limit 1 MiB.

## Rules that are easy to get wrong

- A job can run twice (the process dies or loses Redis after the work). Make processors safe to repeat; `job.id()` is the same in every attempt.
- Redis needs `maxmemory-policy noeviction`, or jobs may be deleted. Turn on AOF.
- `QueueOptions::memory()` loses its jobs at the end of the process: development and tests only.
- Jobs are taken only by an application that runs `listen` or `serve_connected`. An application context only adds.
- A queue has one processor, and the name in `#[process("..")]` equals `JobData::QUEUE`; otherwise the application does not start. For several kinds of job, make the payload an `enum`.
- A queue name has 1 to 64 letters, digits, `-`, `_` or `.`. Every module that adds jobs imports `QueueModule<O>`, always with the same `O`.
- Failed jobs stay until retried or removed: watch `counts().failed`. Blocking work in a processor can lose the lock: use `tokio::task::spawn_blocking`.
- Guards, interceptors, pipes and filters do not run around a processor. `#[process]` goes in an `#[injectable]` class in `providers`, not in a controller.

## Testing

With `pravel-testing`, put a memory store in place of Redis (with `pravel_queue::{MemoryBackend, QueueBackend}`):

```text
let module = Test::create_testing_module::<AppModule>()
    .override_provider::<dyn QueueBackend>()
    .use_value(Arc::new(MemoryBackend::new()))
    .compile()
    .await?;
let queue = module.get::<Queue<Welcome>>()?;
```

To run processors, serve the application and stop it afterwards:

```text
let app = module.create_application();
let stop = app.shutdown_handle();
let running = tokio::spawn(app.serve_connected());
// add jobs, then poll until the effect is visible, with a time limit
stop.shutdown();
running.await??;
```

## Do not

| NestJS habit | Write instead |
|---|---|
| `BullModule.registerQueue({ name })`, `@InjectQueue('mail')` | `impl JobData` with `QUEUE`, then inject `Queue<Welcome>` |
| `class X extends WorkerHost` with a `switch` on `job.name` | One `#[process]` method and an `enum` payload |
| `throw` | Return `Err(..)` |
| Sharing a queue with a BullMQ application | Not possible: the data in Redis differs |

Not supported: repeatable jobs and schedulers (see `pravel-schedule` for cron), flows, progress, job results, `QueueEvents`, queue rate limits, pausing, sandboxed processors, Redis Cluster.
