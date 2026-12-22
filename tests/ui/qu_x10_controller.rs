//! QU-X10: a processor in a controller.

use pravel::prelude::*;
use pravel_queue::{Job, JobData, process};
use serde::{Deserialize, Serialize};

/// The jobs of the queue `mail`.
#[derive(Serialize, Deserialize)]
pub struct MailJob;

impl JobData for MailJob {
    const QUEUE: &'static str = "mail";
}

#[controller("mail")]
impl MailController {
    /// Is in the wrong class.
    #[process("mail")]
    async fn send(job: Job<MailJob>) {
        let _ = job;
    }
}

/// Never runs.
fn main() {}
