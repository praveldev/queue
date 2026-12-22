//! QU-X9: methods with `#[process]` that take nothing, something else than a job, or too much.

use pravel::prelude::*;
use pravel_queue::{Job, JobData, process};
use serde::{Deserialize, Serialize};

/// The jobs of the queue `mail`.
#[derive(Serialize, Deserialize)]
pub struct MailJob;

impl JobData for MailJob {
    const QUEUE: &'static str = "mail";
}

#[injectable]
impl Nothing {
    /// Takes nothing.
    #[process("mail")]
    async fn send() {}
}

#[injectable]
impl Payload {
    /// Takes the payload without its job.
    #[process("mail")]
    async fn send(job: MailJob) {
        let _ = job;
    }
}

#[injectable]
impl TooMuch {
    /// Takes a second parameter.
    #[process("mail")]
    async fn send(job: Job<MailJob>, more: u8) {
        let _ = (job, more);
    }
}

/// Never runs.
fn main() {}
