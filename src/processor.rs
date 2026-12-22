//! The methods that work on jobs (`@Processor`), and what is checked about them at the start.

use std::{
    error::Error,
    sync::{
        Arc,
        atomic::{AtomicBool, Ordering},
    },
};

use pravel::{AppError, BoxFuture, Discovered, Exception, Outcome};

use crate::{
    Job, JobData, UnrecoverableError,
    address::{ERROR_LIMIT, shown},
    backend::Claim,
    queue::{NAME_RULE, is_queue_name},
};

/// Why an attempt failed.
pub(crate) struct Failure {
    /// The text that is stored with the job.
    pub(crate) stored: String,
    /// The text that is logged, which never holds a part of the payload (SEC-3).
    pub(crate) logged: String,
    /// Whether further attempts are pointless.
    pub(crate) is_final: bool,
}

impl Failure {
    /// Describes a failed attempt by one text.
    pub(crate) fn new(text: &str, is_final: bool) -> Self {
        let text = shown(text, ERROR_LIMIT);
        Self {
            stored: text.clone(),
            logged: text,
            is_final,
        }
    }

    /// Describes the error of a handler. It is final when it is an [`UnrecoverableError`] or was caused by one.
    fn of(error: &Exception) -> Self {
        let mut cause: Option<&(dyn Error + 'static)> = Some(error.as_error());
        let mut is_final = false;
        while let Some(error) = cause {
            is_final |= error.is::<UnrecoverableError>();
            cause = error.source();
        }
        Self::new(&error.to_string(), is_final)
    }

    /// Describes a payload that is not a `T` (QU-11). The text of `serde` quotes the payload, so it is stored but not
    /// logged.
    fn payload<T>(error: &serde_json::Error) -> Self {
        let name = std::any::type_name::<T>();
        Self {
            stored: shown(
                &format!("the payload is not a `{name}`: {error}"),
                ERROR_LIMIT,
            ),
            logged: format!(
                "the payload is not a `{name}` (line {}, column {}); see the failed job",
                error.line(),
                error.column()
            ),
            is_final: true,
        }
    }
}

/// Runs one attempt with the payload as JSON.
type RunFn = dyn Fn(String, &Claim) -> BoxFuture<'static, Result<(), Failure>> + Send + Sync;

/// What [`Process::bind`] adds and [`QueueModule`](crate::QueueModule) collects. It has no public methods.
pub struct Processor {
    pub(crate) queue: String,
    /// The queue of the payload that the method takes.
    data_queue: &'static str,
    pub(crate) concurrency: usize,
    /// `Class::method`, for messages.
    pub(crate) handler: &'static str,
    pub(crate) run: Box<RunFn>,
    /// Set by the module that runs it.
    taken: AtomicBool,
}

/// The declaration of a processor, started by [`process`].
#[derive(Debug, Clone)]
#[must_use = "`bind` adds the processor"]
pub struct Process {
    name: String,
    concurrency: usize,
}

/// Starts the declaration of a processor for the queue `name` (`@Processor`). In a class, write
/// `#[process("mail", concurrency = 5)]` on a method that takes a [`Job`]:
///
/// ```
/// use pravel::prelude::*;
/// use pravel_queue::{Job, JobData, process};
/// use serde::{Deserialize, Serialize};
///
/// /// The jobs of the queue `mail`.
/// #[derive(Serialize, Deserialize)]
/// pub struct Welcome { user_id: i64 }
///
/// impl JobData for Welcome { const QUEUE: &'static str = "mail"; }
///
/// #[injectable]
/// impl MailProcessor {
///     #[process("mail", concurrency = 5)]
///     async fn send(job: Job<Welcome>) -> Result<()> {
///         println!("welcome {}, job {}", job.data.user_id, job.id());
///         Ok(())
///     }
/// }
/// ```
///
/// **The method can run twice for one job**: when the process dies, or loses Redis, after the work and before it was
/// noted. Use [`Job::id`] to do an effect once.
///
/// An `Err` or a panic fails the attempt. A method that blocks its thread can keep the lock of its job from being
/// renewed, and the job then runs twice: put such work in `tokio::task::spawn_blocking`. Guards, interceptors, pipes
/// and filters do not run around it.
pub fn process(name: impl Into<String>) -> Process {
    Process {
        name: name.into(),
        concurrency: 1,
    }
}

impl Process {
    /// Sets how many jobs this process runs at a time (`concurrency`). Default 1; 0 counts as 1.
    pub fn concurrency(mut self, count: usize) -> Self {
        self.concurrency = count.max(1);
        self
    }

    /// Adds the processor to what a class offers. `handler` names it in logs, as in `MailProcessor::send`.
    /// `#[process]` writes this call.
    pub fn bind<T, F, Fut>(self, found: &mut Discovered, handler: &'static str, run: F)
    where
        T: JobData,
        F: Fn(Job<T>) -> Fut + Send + Sync + 'static,
        Fut: Future + Send + 'static,
        Fut::Output: Outcome,
    {
        found.add(self.processor(handler, run));
    }

    /// Makes the processor, without the type of its payload.
    pub(crate) fn processor<T, F, Fut>(self, handler: &'static str, run: F) -> Processor
    where
        T: JobData,
        F: Fn(Job<T>) -> Fut + Send + Sync + 'static,
        Fut: Future + Send + 'static,
        Fut::Output: Outcome,
    {
        let run = Arc::new(run);
        Processor {
            queue: self.name,
            data_queue: T::QUEUE,
            concurrency: self.concurrency,
            handler,
            run: Box::new(move |data, claim| {
                let run = run.clone();
                let (id, created) = (claim.id.clone(), claim.created);
                let (attempt, attempts) = (claim.attempt, claim.attempts);
                // All of it runs in the task of the attempt, so that a panic anywhere is caught (QU-9).
                Box::pin(async move {
                    let data = serde_json::from_str::<T>(&data)
                        .map_err(|error| Failure::payload::<T>(&error))?;
                    run(Job::new(data, id, attempt, attempts, created))
                        .await
                        .into_outcome()
                        .map_err(|error| Failure::of(&error))
                })
            }),
            taken: AtomicBool::new(false),
        }
    }
}

/// Checks the processors of an application and takes them. Fails for a queue with two of them (QU-X1), a payload of
/// another queue (QU-X2), a bad name (QU-X3), and a processor that another `QueueModule` took (QU-X4).
pub(crate) fn check(processors: &[Arc<Processor>]) -> Result<(), AppError> {
    for (position, processor) in processors.iter().enumerate() {
        let name = &processor.queue;
        let first = processors
            .iter()
            .take(position)
            .find(|other| other.queue == *name);
        let reason = if !is_queue_name(name) {
            NAME_RULE.to_owned()
        } else if processor.data_queue != name {
            format!(
                "it takes jobs of the queue `{}`, but is declared for `{name}`",
                processor.data_queue
            )
        } else if let Some(first) = first {
            format!(
                "the queue `{name}` already has the processor `{}`. For several kinds of job, make the payload an enum",
                first.handler
            )
        } else if processor.taken.swap(true, Ordering::AcqRel) {
            "the application has two `QueueModule`s. Use the same options in every import"
                .to_owned()
        } else {
            continue;
        };
        return Err(AppError::invalid_handler(processor.handler, reason));
    }
    Ok(())
}
