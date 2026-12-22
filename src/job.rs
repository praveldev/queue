//! The payload of a queue and one attempt at a job (`Job`).

use std::{error::Error, fmt, time::SystemTime};

use serde::{Serialize, de::DeserializeOwned};

/// The payload of the jobs of one queue. An enum gives a queue several kinds of job.
#[diagnostic::on_unimplemented(
    message = "`{Self}` is not the payload of a queue",
    note = "implement `JobData` for it and name the queue"
)]
pub trait JobData: Serialize + DeserializeOwned + Send + 'static {
    /// The name of the queue: 1 to 64 letters, digits, `-`, `_` or `.`.
    const QUEUE: &'static str;
}

/// One attempt at a job (`Job`).
#[non_exhaustive]
pub struct Job<T> {
    /// The payload.
    pub data: T,
    id: String,
    attempt: u32,
    attempts: u32,
    created: SystemTime,
}

impl<T> Job<T> {
    /// Creates the view of an attempt. `attempt` counts from 1.
    pub(crate) fn new(
        data: T,
        id: String,
        attempt: u32,
        attempts: u32,
        created: SystemTime,
    ) -> Self {
        Self {
            data,
            id,
            attempt,
            attempts,
            created,
        }
    }

    /// Returns the id. It is the same in every attempt, so it can guard an effect that must happen once.
    pub fn id(&self) -> &str {
        &self.id
    }

    /// Returns the number of this attempt, from 1 (`attemptsMade + 1`).
    pub fn attempt(&self) -> u32 {
        self.attempt
    }

    /// Tells whether a failure now is final.
    pub fn is_last_attempt(&self) -> bool {
        self.attempt >= self.attempts
    }

    /// Returns when the job was added (`timestamp`).
    pub fn created_at(&self) -> SystemTime {
        self.created
    }
}

/// An error after which the job is not tried again (`UnrecoverableError`). Return it from a handler, or put it in
/// the `source()` of the error that the handler returns.
#[derive(Debug, Clone)]
pub struct UnrecoverableError {
    message: String,
}

impl UnrecoverableError {
    /// Creates the error.
    pub fn new(message: impl Into<String>) -> Self {
        Self {
            message: message.into(),
        }
    }
}

impl fmt::Display for UnrecoverableError {
    /// Shows the message.
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(&self.message)
    }
}

impl Error for UnrecoverableError {}

#[cfg(test)]
mod tests {
    use std::time::SystemTime;

    use super::*;

    /// The last attempt is the one whose number equals the attempts allowed.
    #[test]
    fn the_last_attempt_is_known() {
        let job = Job::new((), "a".into(), 2, 3, SystemTime::UNIX_EPOCH);
        assert!(!job.is_last_attempt());
        let job = Job::new((), "a".into(), 3, 3, SystemTime::UNIX_EPOCH);
        assert!(job.is_last_attempt());
        assert_eq!((job.id(), job.attempt()), ("a", 3));
    }
}
