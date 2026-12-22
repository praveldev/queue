//! Job queues for pravel on Redis, the counterpart of `@nestjs/bullmq`.
//!
//! [`QueueModule`] exports a [`Queue<T>`](Queue) for every payload `T`, and runs the methods that are marked with
//! `#[process("..")]` in classes listed in `providers`. By hand, such a class implements
//! [`Discoverable`](pravel::Discoverable):
//!
//! ```
//! use std::sync::Arc;
//! use pravel::{Discoverable, Discovered, Result};
//! use pravel_queue::{Job, JobData, process};
//! use serde::{Deserialize, Serialize};
//!
//! /// The jobs of the queue `mail`.
//! #[derive(Serialize, Deserialize)]
//! struct Welcome { user_id: i64 }
//!
//! impl JobData for Welcome { const QUEUE: &'static str = "mail"; }
//!
//! struct MailProcessor;
//!
//! impl MailProcessor {
//!     /// Works on one job.
//!     async fn send(&self, _job: Job<Welcome>) -> Result<()> { Ok(()) }
//! }
//!
//! impl Discoverable for MailProcessor {
//!     /// Offers the processor of the queue `mail`.
//!     fn discover(self: &Arc<Self>, found: &mut Discovered) {
//!         let this = self.clone();
//!         process("mail").concurrency(5).bind(found, "MailProcessor::send", move |job: Job<Welcome>| {
//!             let this = this.clone();
//!             async move { this.send(job).await }
//!         });
//!     }
//! }
//! ```
//!
//! **A job runs at least once, and it can run twice**: see [`Queue`].
//!
//! **Status:** new. The tests that need a server are ignored (`REDIS_URL`); they pass with Redis 8.

mod address;
mod backend;
mod job;
mod memory;
mod module;
mod options;
mod processor;
mod queue;
mod redis;
mod worker;

#[cfg(test)]
mod contract;
#[cfg(test)]
mod fake_redis;
#[cfg(test)]
mod redis_tests;
#[cfg(test)]
mod test_log;
#[cfg(test)]
mod tests;

pub use backend::QueueBackend;
pub use job::{Job, JobData, UnrecoverableError};
pub use memory::MemoryBackend;
pub use module::QueueModule;
pub use options::QueueOptions;
pub use processor::{Process, Processor, process};
pub use queue::{Added, Backoff, FailedJob, JobCounts, JobOptions, Queue, QueueError};

/// Compiles the Rust blocks of the README as doctests.
#[cfg(doctest)]
#[doc = include_str!("../README.md")]
pub struct ReadmeDoctests;

/// Compiles the Rust blocks of the agent skill as doctests.
#[cfg(doctest)]
#[doc = include_str!("../skills/pravel-queue/SKILL.md")]
pub struct SkillDoctests;
