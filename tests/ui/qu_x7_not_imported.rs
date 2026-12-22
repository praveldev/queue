//! QU-X7: a class takes a queue in a module that does not import `QueueModule`.

use pravel::prelude::*;
use pravel_queue::{JobData, Queue};
use serde::{Deserialize, Serialize};

/// The jobs of the queue `mail`.
#[derive(Serialize, Deserialize)]
pub struct MailJob;

impl JobData for MailJob {
    const QUEUE: &'static str = "mail";
}

#[injectable]
impl UsersService {
    fn constructor(mail: Queue<MailJob>);
}

/// Forgets the import.
#[module(providers = [UsersService])]
struct UsersModule;

/// Never runs.
fn main() {}
