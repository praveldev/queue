//! Jobs in Redis or Valkey. Every change is one Lua script, which Redis runs without anything in between.

use std::{
    error::Error,
    fmt,
    sync::{Mutex, MutexGuard, PoisonError},
    time::{Duration, SystemTime},
};

use pravel::BoxFuture;
use redis::{
    AsyncConnectionConfig, Client, Cmd, ConnectionInfo, ErrorKind, FromRedisValue,
    IntoConnectionInfo, RedisError, RedisResult, ServerErrorKind, ToRedisArgs, Value,
    aio::MultiplexedConnection,
    io::tcp::{TcpSettings, socket2::TcpKeepalive},
};
use tokio::time::timeout;

use crate::{
    address::{Address, SHOWN_LIMIT, scrub, shown},
    backend::{
        AddOutcome, Claim, End, Ending, Lapsed, NewJob, QueueBackend, SIGN_OF_LIFE, Taken, millis,
        sealed,
    },
    options::answer_wait,
    queue::{Backoff, FailedJob, JobCounts, QueueError, random_id},
};

/// How long a call waits for its connection and its answer (QU-3).
const PATIENCE: Duration = Duration::from_secs(5);

/// The most bytes of payload in one answer of `take`, unless one job alone has more: what a slow network carries within
/// [`PATIENCE`].
const TAKE_BYTES: usize = 1024 * 1024;

/// The oldest Redis with every command that the scripts use.
const OLDEST: (u32, u32) = (6, 2);

/// Returns the text of a script after the part that all scripts share.
macro_rules! script {
    ($name:literal) => {
        concat!(
            include_str!("scripts/common.lua"),
            include_str!(concat!("scripts/", $name, ".lua"))
        )
    };
}

/// Every script, for their hashes.
const SCRIPTS: [&str; 9] = [
    script!("add"),
    script!("take"),
    script!("renew"),
    script!("finish"),
    script!("recover"),
    script!("retry"),
    script!("remove"),
    script!("counts"),
    script!("failed"),
];

/// A command. For a script, which is called by its hash, there is the text for a server that does not know it.
struct Call {
    command: Cmd,
    text: Option<&'static str>,
}

impl Call {
    /// Adds an argument.
    fn arg(&mut self, arg: impl ToRedisArgs) -> &mut Self {
        self.command.arg(arg);
        self
    }

    /// Returns the same call of a script with its `text`.
    fn in_full(&self, text: &str) -> Cmd {
        let mut command = redis::cmd("EVAL");
        command.arg(text);
        for arg in self.command.args_iter().skip(2) {
            if let redis::Arg::Simple(arg) = arg {
                command.arg(arg);
            }
        }
        command
    }

    /// Sends the call, and once more in full when the server does not know the script: after a restart, a failover or
    /// `SCRIPT FLUSH`. Nothing ran then, so that is safe.
    async fn send<T: FromRedisValue>(
        &self,
        connection: &mut MultiplexedConnection,
    ) -> RedisResult<T> {
        match (self.command.query_async(connection).await, self.text) {
            (Err(error), Some(text))
                if error.kind() == ErrorKind::Server(ServerErrorKind::NoScript) =>
            {
                self.in_full(text).query_async(connection).await
            }
            (answer, _) => answer,
        }
    }
}

/// Adds the five arguments that end an attempt.
fn write_end(call: &mut Call, id: &str, token: &str, end: &End) {
    let (how, error, after) = match end {
        End::Completed => ("completed", "", Duration::ZERO),
        End::Release => ("release", "", Duration::ZERO),
        End::Retry { after, error } => ("retry", error.as_str(), *after),
        End::Failed { error } => ("failed", error.as_str(), Duration::ZERO),
    };
    call.arg(id)
        .arg(token)
        .arg(how)
        .arg(error)
        .arg(millis(after));
}

/// What went wrong with Redis: a text without secrets (SEC-2). The error of the client is not kept, because its text
/// was not searched.
#[derive(Debug)]
pub(crate) struct RedisFailure(String);

impl fmt::Display for RedisFailure {
    /// Writes the text.
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(&self.0)
    }
}

impl Error for RedisFailure {}

/// The connection for the scripts. Its lock is never held while something waits.
#[derive(Default)]
struct Slot {
    connection: Option<MultiplexedConnection>,
    /// Grows with each connection, so that a late error does not drop the next one.
    number: u64,
    /// Set at the end of the application.
    is_closed: bool,
}

/// Jobs in Redis.
///
/// One connection carries the scripts. Each processor that waits has one more, because `BZPOPMIN` blocks its
/// connection. A connection is dropped at the first error, and the next call opens another: so a connection that was
/// cut without notice is not used for longer than one call.
pub(crate) struct RedisBackend {
    info: ConnectionInfo,
    /// Kept to search texts for what it holds.
    url: String,
    /// What every key begins with, up to the name of the queue.
    prefix: String,
    /// The hashes of [`SCRIPTS`], as the server computed them.
    hashes: Vec<String>,
    slot: Mutex<Slot>,
    /// Held by the call that opens the connection, so that the others wait for it, each as long as it may.
    opening: tokio::sync::Mutex<()>,
    /// Connections for `BZPOPMIN` that nobody uses now.
    waiting: Mutex<Vec<MultiplexedConnection>>,
    pub(crate) patience: Duration,
}

/// Returns the TCP settings of `pravel-websockets`: keepalive probes after 15 idle seconds, and on Linux a
/// connection that has sent data that nobody acknowledges for 10 seconds is dropped.
fn tcp() -> TcpSettings {
    let settings = TcpSettings::default()
        .set_keepalive(TcpKeepalive::new().with_time(Duration::from_secs(15)));
    #[cfg(target_os = "linux")]
    let settings = settings.set_user_timeout(Duration::from_secs(10));
    settings
}

/// Checks a URL and warns about a password that travels in plain text (SEC-1). Fails with a text that repeats nothing
/// of the URL except its host.
pub(crate) fn check_url(url: &str) -> Result<ConnectionInfo, RedisFailure> {
    let invalid =
        || RedisFailure("the URL of the queue is not valid: write `redis://host:6379`".to_owned());
    let address = Address::parse(url).ok_or_else(invalid)?;
    match address.scheme.as_str() {
        "redis" => {
            if address.password().is_some() && !address.is_loopback() {
                tracing::warn!(
                    "the password for `{}` is sent unencrypted. Use `rediss://` unless the network is private",
                    address.shown()
                );
            }
        }
        "rediss" if cfg!(feature = "tls") => {}
        "rediss" => {
            return Err(RedisFailure(
                "`rediss://` needs the feature `tls` of pravel-queue".to_owned(),
            ));
        }
        _ => return Err(invalid()),
    }
    let info = url.into_connection_info().map_err(|_| invalid())?;
    Ok(info.set_tcp_settings(tcp()))
}

impl RedisBackend {
    /// Connects to `url` and checks the server. Keys begin with `<NAMESPACE>:queue:[<prefix>:]`. Fails when the URL is
    /// not valid, the server cannot be reached, or it is too old (QU-X5).
    pub(crate) async fn connect(url: &str, prefix: Option<&str>) -> pravel::Result<Self> {
        let prefix = prefix.map_or_else(String::new, |prefix| format!("{prefix}:"));
        let mut backend = Self {
            info: check_url(url)?,
            url: url.to_owned(),
            prefix: format!("{}:queue:{prefix}", pravel::NAMESPACE),
            hashes: Vec::new(),
            slot: Mutex::default(),
            opening: tokio::sync::Mutex::default(),
            waiting: Mutex::default(),
            patience: PATIENCE,
        };
        backend.hashes = backend.check_server().await?;
        Ok(backend)
    }

    /// Asks the server for its version (QU-X5) and for what it does when its memory is full (QU-X6).
    /// Returns the hashes of the scripts, which are the same on every server.
    async fn check_server(&self) -> Result<Vec<String>, RedisFailure> {
        let shown_url = crate::address::describe(&self.url);
        let unreachable = |error: RedisFailure| {
            RedisFailure(format!("cannot reach the queue at `{shown_url}`: {error}"))
        };
        let mut texts = Vec::new();
        for section in ["server", "memory"] {
            let mut info = Call {
                command: redis::cmd("INFO"),
                text: None,
            };
            info.arg(section);
            let answer = self.run::<String>(&info, self.patience).await;
            texts.push(answer.map_err(unreachable)?);
        }
        let text = texts.join("\n");
        let field = |name: &str| {
            text.lines()
                .find_map(|line| line.trim().strip_prefix(name)?.strip_prefix(':'))
        };
        if let Some(version) = field("redis_version") {
            let mut parts = version.split('.').map(|part| part.parse().unwrap_or(0));
            let found: (u32, u32) = (parts.next().unwrap_or(0), parts.next().unwrap_or(0));
            if found < OLDEST {
                return Err(RedisFailure(format!(
                    "the queue at `{shown_url}` needs Redis 6.2 or later, found {}",
                    shown(version, SHOWN_LIMIT)
                )));
            }
        }
        if field("maxmemory_policy").is_some_and(|policy| policy != "noeviction") {
            tracing::warn!(
                "Redis may delete jobs when its memory is full: set `maxmemory-policy noeviction`"
            );
        }
        let mut hash = Call {
            command: redis::cmd("EVAL"),
            text: None,
        };
        hash.arg("local out = {} for n, text in ipairs(ARGV) do out[n] = redis.sha1hex(text) end return out")
            .arg(0)
            .arg(&SCRIPTS);
        self.run(&hash, self.patience).await.map_err(unreachable)
    }

    /// Opens a connection. Has no time limit of its own except for the connect.
    async fn open(&self) -> RedisResult<MultiplexedConnection> {
        // Without this the client would end `BZPOPMIN` early. Every caller here has a limit.
        let config = AsyncConnectionConfig::new()
            .set_connection_timeout(Some(self.patience))
            .set_response_timeout(None);
        Client::open(self.info.clone())?
            .get_multiplexed_async_connection_with_config(&config)
            .await
    }

    /// Locks the slot. Poison is ignored: nothing is left half changed.
    fn slot(&self) -> MutexGuard<'_, Slot> {
        self.slot.lock().unwrap_or_else(PoisonError::into_inner)
    }

    /// Returns the open connection for scripts and its number, if there is one. Fails after the shutdown.
    fn current(&self) -> Result<Option<(MultiplexedConnection, u64)>, RedisFailure> {
        let slot = self.slot();
        if slot.is_closed {
            return Err(RedisFailure("the application has shut down".to_owned()));
        }
        let number = slot.number;
        Ok(slot.connection.clone().map(|open| (open, number)))
    }

    /// Returns the connection for scripts and its number, and opens it when there is none.
    async fn connection(&self) -> Result<(MultiplexedConnection, u64), RedisFailure> {
        if let Some(open) = self.current()? {
            return Ok(open);
        }
        let _opening = self.opening.lock().await;
        if let Some(open) = self.current()? {
            return Ok(open);
        }
        let connection = self.open().await.map_err(|error| self.failure(&error))?;
        let mut slot = self.slot();
        if !slot.is_closed {
            slot.connection = Some(connection.clone());
        }
        slot.number += 1;
        Ok((connection, slot.number))
    }

    /// Sends a call and waits for the answer, at most `limit`. Drops the connection at any error.
    async fn run<T: FromRedisValue>(
        &self,
        call: &Call,
        limit: Duration,
    ) -> Result<T, RedisFailure> {
        let mut used = None;
        let answered = async {
            let (mut connection, number) = self.connection().await?;
            used = Some(number);
            let answer = call.send(&mut connection).await;
            answer.map_err(|error| self.failure(&error))
        };
        let result = match timeout(limit, answered).await {
            Ok(result) => result,
            Err(_) => Err(silence(limit)),
        };
        if result.is_err()
            && let Some(used) = used
        {
            let mut slot = self.slot();
            if slot.number == used {
                slot.connection = None;
            }
        }
        result
    }

    /// Describes an error of the client without secrets (SEC-2, SEC-3).
    fn failure(&self, error: &RedisError) -> RedisFailure {
        RedisFailure(shown(&scrub(&error.to_string(), &self.url), SHOWN_LIMIT))
    }

    /// Returns what the keys of a queue begin with. The braces keep a queue in one slot of a cluster.
    fn keys(&self, queue: &str) -> String {
        format!("{}{{{queue}}}:", self.prefix)
    }

    /// Starts the call of a script, whose arguments follow.
    fn script(&self, text: &'static str, queue: &str) -> Call {
        let mut known = SCRIPTS.iter().zip(&self.hashes);
        // The server knows no script with an empty hash, and gets the text.
        let hash = known
            .find(|(script, _)| **script == text)
            .map_or("", |(_, hash)| hash);
        let mut command = redis::cmd("EVALSHA");
        command.arg(hash).arg(1).arg(self.keys(queue));
        let text = Some(text);
        Call { command, text }
    }

    /// Runs a script that can be repeated, and once more after a failure (QU-3): a connection that Redis closed while
    /// nobody used it shows at the next call only.
    async fn eval_twice<T: FromRedisValue>(&self, call: &Call) -> Result<T, QueueError> {
        match self.eval(call).await {
            Ok(answer) => Ok(answer),
            Err(_) => self.eval(call).await,
        }
    }

    /// Runs a script.
    async fn eval<T: FromRedisValue>(&self, call: &Call) -> Result<T, QueueError> {
        self.eval_within(call, self.patience).await
    }

    /// Runs a script and waits for the answer at most `limit`, which is a part of a lock, and at most [`PATIENCE`].
    async fn eval_within<T: FromRedisValue>(
        &self,
        call: &Call,
        limit: Duration,
    ) -> Result<T, QueueError> {
        let limit = limit.min(self.patience);
        self.run(call, limit).await.map_err(unavailable)
    }
}

/// Describes a call without an answer.
fn silence(limit: Duration) -> RedisFailure {
    RedisFailure(format!("no answer within {limit:?}"))
}

/// Turns a failure into the error of a queue.
fn unavailable(failure: RedisFailure) -> QueueError {
    QueueError::Unavailable(Box::new(failure))
}

/// Reads a part of an answer.
fn read<T: FromRedisValue>(value: Value) -> Result<T, QueueError> {
    T::from_redis_value(value).map_err(|_| unavailable(not_understood()))
}

/// Describes an answer of another shape than the scripts give.
fn not_understood() -> RedisFailure {
    RedisFailure("an answer that is not understood".to_owned())
}

/// Writes a backoff as it is stored: a letter and milliseconds.
fn write_backoff(backoff: Backoff) -> String {
    match backoff {
        Backoff::None => "n0".to_owned(),
        Backoff::Fixed(pause) => format!("f{}", millis(pause)),
        Backoff::Exponential(pause) => format!("e{}", millis(pause)),
    }
}

/// Reads what [`write_backoff`] wrote. Anything else means no pause.
fn read_backoff(text: &str) -> Backoff {
    let pause = |digits: &str| digits.parse().map(Duration::from_millis);
    if let Some(Ok(period)) = text.strip_prefix('f').map(pause) {
        Backoff::Fixed(period)
    } else if let Some(Ok(period)) = text.strip_prefix('e').map(pause) {
        Backoff::Exponential(period)
    } else {
        Backoff::None
    }
}

/// Returns the time that is `ms` milliseconds after 1970.
fn time(ms: u64) -> SystemTime {
    SystemTime::UNIX_EPOCH + Duration::from_millis(ms)
}

/// Reads bytes as text. A payload that is not UTF-8 is not JSON either, and fails as such.
fn text(bytes: &[u8]) -> String {
    String::from_utf8_lossy(bytes).into_owned()
}

impl sealed::Sealed for RedisBackend {}

impl QueueBackend for RedisBackend {
    /// Runs `add.lua`, and once more after a failure (QU-3): the id, and the name of this call, make that harmless.
    fn add<'a>(
        &'a self,
        queue: &'a str,
        job: NewJob,
    ) -> BoxFuture<'a, Result<AddOutcome, QueueError>> {
        Box::pin(async move {
            let mut command = self.script(script!("add"), queue);
            command
                .arg(&job.id)
                .arg(random_id()?)
                .arg(&job.data)
                .arg(job.attempts)
                .arg(write_backoff(job.backoff))
                .arg(job.priority)
                .arg(millis(job.delay))
                .arg(millis(job.keep));
            let (is_new, workers) = self.eval_twice(&command).await?;
            Ok(AddOutcome { is_new, workers })
        })
    }

    /// Runs `take.lua`. Half of the lock is left for another try when the answer is lost, and more when attempts end,
    /// whose locks run already.
    fn take<'a>(
        &'a self,
        queue: &'a str,
        worker: &'a str,
        ends: Vec<Ending>,
        call: u64,
        tokens: Vec<String>,
        lock: Duration,
    ) -> BoxFuture<'a, Result<Taken, QueueError>> {
        Box::pin(async move {
            let mut command = self.script(script!("take"), queue);
            command
                .arg(worker)
                .arg(millis(SIGN_OF_LIFE))
                .arg(millis(lock))
                .arg(TAKE_BYTES)
                .arg(call)
                .arg(ends.len());
            for Ending { id, token, end } in &ends {
                write_end(&mut command, id, token, end);
            }
            command.arg(&tokens);
            let limit = if ends.is_empty() {
                lock / 2
            } else {
                answer_wait(lock)
            };
            let (ended, answer): (Vec<bool>, Vec<Value>) =
                self.eval_within(&command, limit).await?;
            if ended.len() != ends.len() {
                return Err(unavailable(not_understood()));
            }
            let mut answer = answer.into_iter();
            let next_due: i64 = read(answer.next().unwrap_or(Value::Int(-1)))?;
            let mut jobs = Vec::new();
            for row in answer {
                type Row = (String, Vec<u8>, u32, u32, String, u64, String);
                let (id, data, attempts, made, backoff, created, token): Row = read(row)?;
                jobs.push(Claim {
                    id,
                    data: text(&data),
                    attempt: made + 1,
                    attempts,
                    backoff: read_backoff(&backoff),
                    token,
                    created: time(created),
                });
            }
            Ok(Taken {
                ended,
                jobs,
                next_due: u64::try_from(next_due).ok().map(Duration::from_millis),
            })
        })
    }

    /// Runs `renew.lua`.
    fn renew<'a>(
        &'a self,
        queue: &'a str,
        worker: &'a str,
        jobs: Vec<(String, String)>,
        lock: Duration,
    ) -> BoxFuture<'a, Result<Vec<bool>, QueueError>> {
        Box::pin(async move {
            let mut command = self.script(script!("renew"), queue);
            command
                .arg(worker)
                .arg(millis(SIGN_OF_LIFE))
                .arg(millis(lock));
            for (id, token) in &jobs {
                command.arg(id).arg(token);
            }
            self.eval_within(&command, answer_wait(lock)).await
        })
    }

    /// Runs `finish.lua`.
    fn finish<'a>(
        &'a self,
        queue: &'a str,
        id: &'a str,
        token: &'a str,
        end: End,
        lock: Duration,
    ) -> BoxFuture<'a, Result<bool, QueueError>> {
        Box::pin(async move {
            let mut command = self.script(script!("finish"), queue);
            write_end(&mut command, id, token, &end);
            self.eval_within(&command, answer_wait(lock)).await
        })
    }

    /// Runs `recover.lua`.
    fn recover<'a>(
        &'a self,
        queue: &'a str,
        max_stalled: u32,
    ) -> BoxFuture<'a, Result<Vec<Lapsed>, QueueError>> {
        Box::pin(async move {
            let mut command = self.script(script!("recover"), queue);
            command.arg(max_stalled);
            let rows: Vec<Value> = self.eval(&command).await?;
            rows.into_iter()
                .map(|row| read(row).map(|(id, failed)| Lapsed { id, failed }))
                .collect()
        })
    }

    /// Runs `retry.lua`.
    fn retry<'a>(&'a self, queue: &'a str, id: &'a str) -> BoxFuture<'a, Result<bool, QueueError>> {
        Box::pin(async move {
            self.eval(self.script(script!("retry"), queue).arg(id))
                .await
        })
    }

    /// Runs `remove.lua`.
    fn remove<'a>(
        &'a self,
        queue: &'a str,
        id: &'a str,
    ) -> BoxFuture<'a, Result<bool, QueueError>> {
        Box::pin(async move {
            self.eval(self.script(script!("remove"), queue).arg(id))
                .await
        })
    }

    /// Runs `counts.lua`.
    fn counts<'a>(&'a self, queue: &'a str) -> BoxFuture<'a, Result<JobCounts, QueueError>> {
        Box::pin(async move {
            let (waiting, delayed, active, failed, workers) = self
                .eval_twice(&self.script(script!("counts"), queue))
                .await?;
            Ok(JobCounts {
                waiting,
                delayed,
                active,
                failed,
                workers,
            })
        })
    }

    /// Runs `failed.lua`.
    fn failed<'a>(
        &'a self,
        queue: &'a str,
        limit: usize,
    ) -> BoxFuture<'a, Result<Vec<FailedJob>, QueueError>> {
        Box::pin(async move {
            if limit == 0 {
                return Ok(Vec::new());
            }
            // More than any queue holds, and still exact in Lua.
            let limit = limit.min(1 << 32);
            let rows: Vec<Value> = self
                .eval_twice(self.script(script!("failed"), queue).arg(limit))
                .await?;
            rows.into_iter()
                .map(|row| {
                    type Row = (String, Vec<u8>, Vec<u8>, u32, u64);
                    let (id, data, error, made, at): Row = read(row)?;
                    Ok(FailedJob::new(
                        id,
                        text(&data),
                        text(&error),
                        made,
                        time(at),
                    ))
                })
                .collect()
        })
    }

    /// Runs `BZPOPMIN` on a connection of its own. When the caller stops waiting, that connection is closed with it, so
    /// that no marker goes to somebody who left.
    fn wait<'a>(
        &'a self,
        queues: &'a [String],
        limit: Duration,
    ) -> BoxFuture<'a, Result<(), QueueError>> {
        Box::pin(async move {
            let mut command = redis::cmd("BZPOPMIN");
            for queue in queues {
                command.arg(format!("{}marker", self.keys(queue)));
            }
            // Zero would wait for ever.
            command.arg(limit.max(Duration::from_millis(10)).as_secs_f64());
            let idle = self
                .waiting
                .lock()
                .unwrap_or_else(PoisonError::into_inner)
                .pop();
            let call = async {
                let mut connection = match idle {
                    Some(connection) => connection,
                    None => self.open().await?,
                };
                command.query_async::<Value>(&mut connection).await?;
                RedisResult::Ok(connection)
            };
            let connection = match timeout(limit + self.patience, call).await {
                Ok(result) => result.map_err(|error| unavailable(self.failure(&error)))?,
                Err(_) => return Err(unavailable(silence(limit + self.patience))),
            };
            self.waiting
                .lock()
                .unwrap_or_else(PoisonError::into_inner)
                .push(connection);
            Ok(())
        })
    }

    /// Closes the connections.
    fn close(&self) -> BoxFuture<'_, ()> {
        Box::pin(async move {
            let mut slot = self.slot();
            slot.is_closed = true;
            slot.connection = None;
            self.waiting
                .lock()
                .unwrap_or_else(PoisonError::into_inner)
                .clear();
        })
    }
}
