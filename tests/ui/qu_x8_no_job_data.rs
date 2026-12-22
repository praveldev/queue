//! QU-X8: a payload that does not name its queue, for a queue and for a processor.

use pravel::prelude::*;
use pravel_queue::{Job, Queue, QueueModule, QueueOptions, process};
use serde::{Deserialize, Serialize};

/// Forgets `JobData`.
#[derive(Serialize, Deserialize)]
pub struct MailJob;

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

/// Adds jobs.
async fn add(queue: &Queue<MailJob>) {
    let _ = queue.add(MailJob).await;
}

#[injectable]
impl UsersService {
    fn constructor(mail: Queue<MailJob>);
}

#[injectable]
impl MailProcessor {
    /// Works on a payload without `JobData`.
    #[process("mail")]
    async fn send(job: Job<MailJob>) {
        let _ = job;
    }
}

/// Imports the queues.
#[module(imports = [QueueModule<AppQueue>], providers = [UsersService, MailProcessor])]
struct UsersModule;

/// Never runs.
fn main() {}
