![Pravel Queue: background jobs in Redis or in memory](assets/banner.png)

# Pravel Queue

[![CI](https://github.com/praveldev/queue/actions/workflows/ci.yml/badge.svg)](https://github.com/praveldev/queue/actions/workflows/ci.yml)
[![License: MIT OR Apache-2.0](https://img.shields.io/badge/license-MIT%20OR%20Apache--2.0-blue.svg)](#license)
[![Rust 1.100+](https://img.shields.io/badge/rust-1.100%2B-orange.svg)](Cargo.toml)

> **Status: in development and not ready for production.** `pravel-queue` is an extension of [Pravel](https://github.com/praveldev/pravel), a Rust framework with the structure of NestJS. It is not on crates.io, and its API may change before 1.0.

`pravel-queue` is the counterpart of `@nestjs/bullmq`: jobs that are stored, retried and worked on in the background. Jobs are kept in Redis or in memory. Every Rust block on this page is a doctest. Tested with Redis 8.

```toml
pravel-queue = { git = "https://github.com/praveldev/queue" }
serde = { version = "1", features = ["derive"] }
```

**A job can run twice**: when the process dies, or loses Redis, after the work and before the result is stored, the job runs again. **A processor must be safe to repeat.** `job.id()` is the same in every attempt, so use it to do an effect once.

**The store in memory loses its jobs at the end of the process.** It is for development and tests.

**Redis needs `maxmemory-policy noeviction`**, or it may delete jobs when its memory is full. Turn on AOF too, so that jobs survive a restart of Redis.

## Add a job and work on it

NestJS:

```ts
@Processor('mail')
export class MailProcessor extends WorkerHost {
  async process(job: Job<{ userId: number }>) {}
}

@Injectable()
export class UsersService {
  constructor(@InjectQueue('mail') private mail: Queue) {}
  register(userId: number) { return this.mail.add('welcome', { userId }, { attempts: 3 }); }
}

@Module({
  imports: [BullModule.forRoot({ connection: { host: 'redis' } }), BullModule.registerQueue({ name: 'mail' })],
  providers: [UsersService, MailProcessor],
})
export class AppModule {}
```

pravel:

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

    /// In memory, so that this example needs no server. Use `QueueOptions::redis("redis://..")`.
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

Without macros, the class offers its processor itself:

```rust
use std::sync::Arc;

use pravel::{Discoverable, Discovered, Result};
use pravel_queue::{Job, JobData, process};
use serde::{Deserialize, Serialize};

/// The jobs of the queue `mail`.
#[derive(Serialize, Deserialize)]
struct Welcome {
    user_id: i64,
}

impl JobData for Welcome {
    const QUEUE: &'static str = "mail";
}

/// Works on the jobs.
struct MailProcessor;

impl MailProcessor {
    /// Sends the mail.
    async fn send(&self, job: Job<Welcome>) -> Result<()> {
        let _ = job.data.user_id;
        Ok(())
    }
}

impl Discoverable for MailProcessor {
    /// Offers the processor to `QueueModule`.
    fn discover(self: &Arc<Self>, found: &mut Discovered) {
        let this = self.clone();
        process("mail").concurrency(5).bind(found, "MailProcessor::send", move |job: Job<Welcome>| {
            let this = this.clone();
            async move { this.send(job).await }
        });
    }
}

/// Compiles.
fn main() {}
```

## Options

| `QueueOptions` | BullMQ |
|---|---|
| `redis(url)`, `memory()` | `connection`. Redis 6.2 or later, or Valkey; `rediss://` with the feature `tls` |
| `prefix(..)` | `prefix` |
| `lock_duration(..)`, 30 seconds | `lockDuration` |
| `max_stalled(n)`, 1 | `maxStalledCount` |
| `max_job_size(bytes)`, 1 MiB | |

| `JobOptions` | BullMQ |
|---|---|
| `delay(..)` | `delay` |
| `attempts(n)`, 1 | `attempts` |
| `backoff(Backoff::Fixed(..))`, `Exponential` | `backoff` |
| `priority(n)`: lower goes first | `priority` |
| `job_id(..)`: a second job of the name is not added | `jobId` |
| `keep_completed(..)`, one hour | `removeOnComplete: { age }` |

`Queue<T>` has `add`, `add_with`, `counts`, `get_failed`, `retry` and `remove`. A job whose attempts are used up stays as failed until you retry or remove it: watch `counts().failed`. Return an `UnrecoverableError` to fail at once. In a test, `override_provider::<dyn QueueBackend>()` puts a `MemoryBackend` in place of Redis.

## Differences from NestJS

- A queue is a payload type: `JobData::QUEUE` names it and `Queue<T>` is injected. There is no `registerQueue`.
- A queue has one processor. For several kinds of job, make the payload an `enum`.
- Jobs are taken only by an application served with `listen` or `serve_connected`. An application context can add them.
- The data in Redis is not that of BullMQ: a NestJS application and this one do not share a queue.
- A method that blocks its thread can lose the lock of its job, and the job then runs twice: use `tokio::task::spawn_blocking`.
- Guards, interceptors, pipes and filters do not run around a processor.

## Not supported yet

Repeatable jobs and job schedulers, flows, progress, results of jobs, `QueueEvents`, rate limits of a queue, pausing, sandboxed processors, and Redis Cluster.

## For AI assistants

[skills/pravel-queue](skills/pravel-queue/SKILL.md) is an agent skill: one file with what an assistant needs to use this crate. Copy the folder to `.claude/skills/` of your project, or to the place where your tool looks for skills. Its Rust blocks run as tests. [AGENTS.md](AGENTS.md) is for assistants that work on this repository.

## Contributing

Issues and pull requests are welcome: see [CONTRIBUTING.md](CONTRIBUTING.md) and the [code of conduct](CODE_OF_CONDUCT.md). Report a vulnerability in private, as [SECURITY.md](SECURITY.md) describes. What changed is in the [changelog](CHANGELOG.md).

## License

Licensed under either of [Apache License, Version 2.0](LICENSE-APACHE) or [MIT license](LICENSE-MIT) at your option.

Unless you explicitly state otherwise, any contribution intentionally submitted for inclusion in `pravel-queue` by you, as defined in the Apache-2.0 license, shall be dual licensed as above, without any additional terms or conditions.
