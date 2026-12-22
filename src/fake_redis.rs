//! A Redis for the tests: a TCP server that speaks RESP2, with a clock that the test moves. `EVAL` runs the script in a
//! real Lua, so the scripts of the crate are what is tested. It cannot show where it differs from Redis itself.

use std::{
    collections::{HashMap, VecDeque},
    hash::{DefaultHasher, Hash, Hasher},
    sync::{
        Arc, Mutex,
        atomic::{AtomicBool, AtomicUsize, Ordering},
    },
    time::Duration,
};

use mlua::{Lua, Value as LuaValue, Variadic};
use tokio::{
    io::{AsyncReadExt, AsyncWriteExt},
    net::{TcpListener, TcpStream},
    sync::{Notify, watch},
    time::{Instant, sleep_until},
};

/// What happens to the next call of a script.
pub(crate) enum Fault {
    /// Nothing special.
    Pass,
    /// The connection closes and the script does not run.
    CloseBefore,
    /// The script runs and the connection closes without an answer.
    CloseAfter,
    /// The script does not run and nothing is answered.
    SilentBefore,
    /// The script runs and nothing is answered.
    SilentAfter,
    /// The script does not run and this error is answered.
    Refuse(&'static str),
    /// The first is told when the call is there; it runs when the second is.
    Hold(Arc<Notify>, Arc<Notify>),
}

/// A reply in RESP2.
#[derive(Debug, Clone)]
enum Reply {
    Ok,
    Int(i64),
    Bulk(Vec<u8>),
    Nil,
    Array(Vec<Reply>),
    Error(String),
}

impl Reply {
    /// Writes the reply as bytes.
    fn write(&self, out: &mut Vec<u8>) {
        match self {
            Self::Ok => out.extend(b"+OK\r\n"),
            Self::Int(number) => out.extend(format!(":{number}\r\n").bytes()),
            Self::Bulk(bytes) => {
                out.extend(format!("${}\r\n", bytes.len()).bytes());
                out.extend(bytes);
                out.extend(b"\r\n");
            }
            Self::Nil => out.extend(b"$-1\r\n"),
            Self::Array(items) => {
                out.extend(format!("*{}\r\n", items.len()).bytes());
                items.iter().for_each(|item| item.write(out));
            }
            Self::Error(text) => out.extend(format!("-{text}\r\n").bytes()),
        }
    }
}

/// Makes a bulk reply of a text.
fn bulk(text: impl ToString) -> Reply {
    Reply::Bulk(text.to_string().into_bytes())
}

/// The keys. A sorted set is kept in order.
#[derive(Default)]
struct Data {
    counters: HashMap<String, i64>,
    strings: HashMap<String, Vec<u8>>,
    hashes: HashMap<String, HashMap<String, Vec<u8>>>,
    sets: HashMap<String, Vec<(f64, String)>>,
    expiry: HashMap<String, u64>,
    /// The scripts that were run, by their hash.
    scripts: HashMap<String, Vec<u8>>,
    now: u64,
}

/// Reads an argument as text.
fn text(arg: &[u8]) -> String {
    String::from_utf8(arg.to_vec()).unwrap()
}

/// Reads an argument as a number. A score may be `-inf`, `+inf`, or start with `(`.
fn number(arg: &[u8]) -> f64 {
    text(arg)
        .trim_start_matches('(')
        .parse()
        .unwrap_or_else(|_| panic!("{} is not a number", text(arg)))
}

impl Data {
    /// Returns the position range of the members whose score lies between two bounds.
    fn between(&self, key: &str, low: &[u8], high: &[u8]) -> Vec<(f64, String)> {
        let (from, to) = (number(low), number(high));
        let inside = |score: f64| {
            (score > from || (score == from && !low.starts_with(b"(")))
                && (score < to || (score == to && !high.starts_with(b"(")))
        };
        let set = self.sets.get(key).cloned().unwrap_or_default();
        set.into_iter()
            .filter(|(score, _)| inside(*score))
            .collect()
    }

    /// Removes a member. Returns whether it was there.
    fn remove_member(&mut self, key: &str, member: &str) -> bool {
        let Some(set) = self.sets.get_mut(key) else {
            return false;
        };
        let before = set.len();
        set.retain(|(_, other)| other != member);
        before != set.len()
    }

    /// Deletes the keys whose time is over.
    fn expire(&mut self) {
        let now = self.now;
        let over: Vec<String> = self
            .expiry
            .iter()
            .filter(|(_, at)| **at <= now)
            .map(|(key, _)| key.clone())
            .collect();
        for key in over {
            self.expiry.remove(&key);
            self.hashes.remove(&key);
            self.strings.remove(&key);
        }
    }

    /// Runs one command that does not block.
    fn run(&mut self, args: &[Vec<u8>]) -> Reply {
        self.expire();
        let name = text(&args[0]).to_ascii_uppercase();
        let key = args.get(1).map(|arg| text(arg)).unwrap_or_default();
        let rest = args.get(2..).unwrap_or_default();
        let pairs = |members: Vec<(f64, String)>| {
            let flat = members.into_iter();
            Reply::Array(flat.flat_map(|(score, m)| [bulk(m), bulk(score)]).collect())
        };
        match name.as_str() {
            "TIME" => Reply::Array(vec![
                bulk(self.now / 1000),
                bulk(self.now % 1000 * 1000 + 7),
            ]),
            "INCR" => {
                let counter = self.counters.entry(key).or_default();
                *counter += 1;
                Reply::Int(*counter)
            }
            "EXISTS" => Reply::Int(
                (self.hashes.contains_key(&key) || self.strings.contains_key(&key)).into(),
            ),
            "DEL" => {
                self.expiry.remove(&key);
                let was_there = self.hashes.remove(&key).is_some();
                Reply::Int((self.strings.remove(&key).is_some() || was_there).into())
            }
            "GET" => match self.strings.get(&key) {
                Some(value) => Reply::Bulk(value.clone()),
                None => Reply::Nil,
            },
            "SET" => {
                assert_eq!(text(&rest[1]), "PX");
                assert!(number(&rest[2]) > 0.0, "SET with an expiry of zero");
                let at = self.now + number(&rest[2]) as u64;
                self.expiry.insert(key.clone(), at);
                self.strings.insert(key, rest[0].clone());
                Reply::Ok
            }
            "HSTRLEN" => {
                let hash = self.hashes.get(&key);
                let value = hash.and_then(|hash| hash.get(&text(&rest[0])));
                Reply::Int(value.map_or(0, |value| value.len() as i64))
            }
            "PEXPIRE" => {
                assert!(number(&rest[0]) > 0.0, "PEXPIRE deletes the key");
                self.expiry.insert(key, self.now + number(&rest[0]) as u64);
                Reply::Int(1)
            }
            "HSET" => {
                assert_eq!(rest.len() % 2, 0, "HSET with an odd number of arguments");
                let hash = self.hashes.entry(key).or_default();
                for pair in rest.chunks(2) {
                    hash.insert(text(&pair[0]), pair[1].clone());
                }
                Reply::Int(1)
            }
            "HGET" | "HMGET" => {
                let hash = self.hashes.get(&key);
                let field = |arg: &Vec<u8>| {
                    let value = hash.and_then(|hash| hash.get(&text(arg)));
                    value.map_or(Reply::Nil, |value| Reply::Bulk(value.clone()))
                };
                if name == "HGET" {
                    field(&rest[0])
                } else {
                    Reply::Array(rest.iter().map(field).collect())
                }
            }
            "HDEL" => {
                if let Some(hash) = self.hashes.get_mut(&key) {
                    rest.iter().for_each(|field| {
                        hash.remove(&text(field));
                    });
                }
                Reply::Int(1)
            }
            "HINCRBY" => {
                let hash = self.hashes.entry(key).or_default();
                let value = hash.entry(text(&rest[0])).or_insert_with(|| b"0".to_vec());
                let sum = number(value) as i64 + number(&rest[1]) as i64;
                *value = sum.to_string().into_bytes();
                Reply::Int(sum)
            }
            "ZADD" => {
                let member = text(&rest[1]);
                self.remove_member(&key, &member);
                let set = self.sets.entry(key).or_default();
                set.push((number(&rest[0]), member));
                set.sort_by(|a, b| a.0.total_cmp(&b.0).then_with(|| a.1.cmp(&b.1)));
                Reply::Int(1)
            }
            "ZREM" => Reply::Int(self.remove_member(&key, &text(&rest[0])).into()),
            "ZCARD" => Reply::Int(self.sets.get(&key).map_or(0, Vec::len) as i64),
            "ZCOUNT" => Reply::Int(self.between(&key, &rest[0], &rest[1]).len() as i64),
            "ZREMRANGEBYSCORE" => {
                let members = self.between(&key, &rest[0], &rest[1]);
                for (_, member) in &members {
                    self.remove_member(&key, member);
                }
                Reply::Int(members.len() as i64)
            }
            "ZRANGEBYSCORE" => {
                assert_eq!(text(&rest[2]), "LIMIT");
                let members = self.between(&key, &rest[0], &rest[1]).into_iter();
                let (skip, count) = (number(&rest[3]) as usize, number(&rest[4]) as usize);
                Reply::Array(
                    members
                        .skip(skip)
                        .take(count)
                        .map(|(_, m)| bulk(m))
                        .collect(),
                )
            }
            "ZRANGE" | "ZREVRANGE" => {
                let mut set = self.sets.get(&key).cloned().unwrap_or_default();
                if name == "ZREVRANGE" {
                    set.reverse();
                }
                let (from, to) = (number(&rest[0]) as usize, number(&rest[1]) as usize);
                let found: Vec<_> = set.into_iter().take(to + 1).skip(from).collect();
                if rest.len() > 2 {
                    assert_eq!(text(&rest[2]), "WITHSCORES");
                    pairs(found)
                } else {
                    Reply::Array(found.into_iter().map(|(_, m)| bulk(m)).collect())
                }
            }
            "EVAL" => self.eval(args),
            other => Reply::Error(format!("ERR unknown command '{other}'")),
        }
    }

    /// Runs a script, with `redis.call` bound to [`Data::run`].
    fn eval(&mut self, args: &[Vec<u8>]) -> Reply {
        let lua = Lua::new();
        let keys: usize = number(&args[2]) as usize;
        let table = |from: &[Vec<u8>]| {
            let items = from.iter().map(|arg| lua.create_string(arg).unwrap());
            lua.create_sequence_from(items).unwrap()
        };
        let globals = lua.globals();
        globals.set("KEYS", table(&args[3..3 + keys])).unwrap();
        globals.set("ARGV", table(&args[3 + keys..])).unwrap();
        let result = lua.scope(|scope| {
            let call = scope.create_function_mut(|lua, args: Variadic<LuaValue>| {
                let args: Vec<Vec<u8>> = args.iter().map(argument).collect();
                match self.run(&args) {
                    Reply::Error(text) => Err(mlua::Error::RuntimeError(text)),
                    reply => to_lua(lua, &reply),
                }
            })?;
            let redis = lua.create_table()?;
            redis.set("call", call)?;
            let hash =
                scope.create_function(|_, text: mlua::LuaString| Ok(hash(&text.as_bytes())))?;
            redis.set("sha1hex", hash)?;
            globals.set("redis", redis)?;
            let value: LuaValue = lua.load(&args[1][..]).eval()?;
            Ok(from_lua(&value))
        });
        result.unwrap_or_else(|error| Reply::Error(format!("ERR {error}").replace('\n', " ")))
    }
}

/// Returns the hash of a script. It is not SHA-1, and need not be: nobody but the server computes it.
fn hash(text: &[u8]) -> String {
    let mut hasher = DefaultHasher::new();
    text.hash(&mut hasher);
    format!("{:040x}", hasher.finish())
}

/// Writes an argument of `redis.call` as Redis does: numbers with 17 digits. Anything else is an error there too.
fn argument(value: &LuaValue) -> Vec<u8> {
    match value {
        LuaValue::String(text) => text.as_bytes().to_vec(),
        LuaValue::Integer(number) => number.to_string().into_bytes(),
        LuaValue::Number(number) => number.to_string().into_bytes(),
        other => panic!("redis.call with {other:?}"),
    }
}

/// Turns a reply into what a script gets: `false` for nil.
fn to_lua(lua: &Lua, reply: &Reply) -> mlua::Result<LuaValue> {
    Ok(match reply {
        Reply::Int(number) => LuaValue::Number(*number as f64),
        Reply::Bulk(bytes) => LuaValue::String(lua.create_string(bytes)?),
        Reply::Nil => LuaValue::Boolean(false),
        Reply::Array(items) => {
            let items: Vec<LuaValue> = items
                .iter()
                .map(|item| to_lua(lua, item))
                .collect::<mlua::Result<_>>()?;
            LuaValue::Table(lua.create_sequence_from(items)?)
        }
        Reply::Ok => {
            let status = lua.create_table()?;
            status.set("ok", "OK")?;
            LuaValue::Table(status)
        }
        Reply::Error(_) => panic!("no script gets {reply:?}"),
    })
}

/// Turns the result of a script into a reply: numbers lose their fraction, a table ends at its first nil.
fn from_lua(value: &LuaValue) -> Reply {
    match value {
        LuaValue::Integer(number) => Reply::Int(*number),
        LuaValue::Number(number) => Reply::Int(*number as i64),
        LuaValue::String(text) => Reply::Bulk(text.as_bytes().to_vec()),
        LuaValue::Boolean(true) => Reply::Int(1),
        LuaValue::Table(table) => Reply::Array(
            table
                .sequence_values::<LuaValue>()
                .map(|item| from_lua(&item.unwrap()))
                .collect(),
        ),
        _ => Reply::Nil,
    }
}

/// What the connections share.
struct Shared {
    data: Mutex<Data>,
    /// Faults by the name of the script, used in order.
    faults: Mutex<VecDeque<(&'static str, Fault)>>,
    /// Told after every command, for those that block.
    changed: Notify,
    /// While `true`, every connection is closed.
    down: watch::Sender<bool>,
    accepted: AtomicUsize,
    /// How many calls named a hash that the server did not know.
    unknown: AtomicUsize,
    /// Whether another command came behind one that was held.
    has_more: AtomicBool,
    /// The names of the scripts that were called.
    called: Mutex<Vec<String>>,
    /// The answer to `INFO`.
    info: Mutex<String>,
    /// What every command is answered with, when set.
    refusal: Mutex<Option<&'static str>>,
}

/// The fake.
pub(crate) struct FakeRedis {
    shared: Arc<Shared>,
    port: u16,
}

impl FakeRedis {
    /// Starts a server on a free port.
    pub(crate) async fn start() -> Self {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let port = listener.local_addr().unwrap().port();
        let shared = Arc::new(Shared {
            data: Mutex::new(Data {
                now: 1_766_400_000_123,
                ..Data::default()
            }),
            faults: Mutex::default(),
            changed: Notify::new(),
            down: watch::channel(false).0,
            accepted: AtomicUsize::new(0),
            unknown: AtomicUsize::new(0),
            has_more: AtomicBool::new(false),
            called: Mutex::default(),
            info: Mutex::new(
                "# Server\r\nredis_version:7.2.4\r\nmaxmemory_policy:noeviction\r\n".to_owned(),
            ),
            refusal: Mutex::default(),
        });
        let state = shared.clone();
        tokio::spawn(async move {
            while let Ok((socket, _)) = listener.accept().await {
                if !*state.down.borrow() {
                    state.accepted.fetch_add(1, Ordering::SeqCst);
                    tokio::spawn(connection(state.clone(), socket));
                }
            }
        });
        Self { shared, port }
    }

    /// Returns the URL, with `userinfo` such as `user:password@`.
    pub(crate) fn url(&self, userinfo: &str) -> String {
        format!("redis://{userinfo}127.0.0.1:{}", self.port)
    }

    /// Moves the clock of the server.
    pub(crate) fn advance(&self, time: Duration) {
        self.shared.data.lock().unwrap().now += time.as_millis() as u64;
        self.shared.changed.notify_waiters();
    }

    /// Plans what happens to a coming call of the script `name`.
    pub(crate) fn fault(&self, name: &'static str, fault: Fault) {
        self.shared.faults.lock().unwrap().push_back((name, fault));
    }

    /// Tells how many planned faults have not happened yet.
    pub(crate) fn faults_left(&self) -> usize {
        self.shared.faults.lock().unwrap().len()
    }

    /// Closes every connection and refuses new ones, or ends that.
    pub(crate) fn set_down(&self, down: bool) {
        self.shared.down.send_replace(down);
    }

    /// Sets the answer to `INFO`.
    pub(crate) fn set_info(&self, info: &str) {
        *self.shared.info.lock().unwrap() = info.to_owned();
    }

    /// Answers every command with an error.
    pub(crate) fn refuse(&self, error: &'static str) {
        *self.shared.refusal.lock().unwrap() = Some(error);
    }

    /// Counts the connections so far.
    pub(crate) fn accepted(&self) -> usize {
        self.shared.accepted.load(Ordering::SeqCst)
    }

    /// Forgets every script, as `SCRIPT FLUSH` and a restart do.
    pub(crate) fn flush_scripts(&self) {
        self.shared.data.lock().unwrap().scripts.clear();
    }

    /// Tells whether another command came on the connection of a held one.
    pub(crate) fn has_more(&self) -> bool {
        self.shared.has_more.load(Ordering::SeqCst)
    }

    /// Counts the calls that were answered with `NOSCRIPT`.
    pub(crate) fn unknown(&self) -> usize {
        self.shared.unknown.load(Ordering::SeqCst)
    }

    /// Counts the calls of a script so far. A `take` that ends attempts too is called "take and end".
    pub(crate) fn calls(&self, name: &str) -> usize {
        let called = self.shared.called.lock().unwrap();
        called.iter().filter(|called| *called == name).count()
    }

    /// Returns the keys that exist, sorted.
    pub(crate) fn keys(&self) -> Vec<String> {
        let mut data = self.shared.data.lock().unwrap();
        data.expire();
        let sets = data.sets.iter().filter(|(_, set)| !set.is_empty());
        let mut keys: Vec<String> = sets
            .map(|(key, _)| key.clone())
            .chain(data.hashes.keys().cloned())
            .chain(data.strings.keys().cloned())
            .chain(data.counters.keys().cloned())
            .collect();
        keys.sort();
        keys
    }

    /// Returns a field of a hash.
    pub(crate) fn field(&self, key: &str, field: &str) -> Option<String> {
        let data = self.shared.data.lock().unwrap();
        data.hashes.get(key)?.get(field).map(|value| text(value))
    }
}

/// Serves one connection until it closes or the server goes down.
async fn connection(shared: Arc<Shared>, mut socket: TcpStream) {
    let mut down = shared.down.subscribe();
    tokio::select! {
        _ = down.wait_for(|down| *down) => {}
        () = serve(&shared, &mut socket) => {}
    }
}

/// Answers commands until the client leaves or a fault closes the connection.
async fn serve(shared: &Shared, socket: &mut TcpStream) {
    let mut input = Vec::new();
    loop {
        while let Some((args, used)) = parse(&input) {
            input.drain(..used);
            let Some(reply) = answer(shared, socket, &args).await else {
                return;
            };
            let mut out = Vec::new();
            reply.write(&mut out);
            if socket.write_all(&out).await.is_err() {
                return;
            }
        }
        if !matches!(socket.read_buf(&mut input).await, Ok(1..)) {
            return;
        }
    }
}

/// Runs a command. Returns `None` when the connection is to be closed.
async fn answer(shared: &Shared, socket: &TcpStream, args: &[Vec<u8>]) -> Option<Reply> {
    if let Some(error) = *shared.refusal.lock().unwrap() {
        return Some(Reply::Error(error.to_owned()));
    }
    match text(&args[0]).to_ascii_uppercase().as_str() {
        "AUTH" | "SELECT" | "CLIENT" => Some(Reply::Ok),
        "INFO" => Some(bulk(shared.info.lock().unwrap())),
        "BZPOPMIN" => pop(shared, socket, args).await,
        command @ ("EVAL" | "EVALSHA") => {
            let mut args = args.to_vec();
            {
                let mut data = shared.data.lock().unwrap();
                if command == "EVALSHA" {
                    let Some(script) = data.scripts.get(&text(&args[1])) else {
                        shared.unknown.fetch_add(1, Ordering::SeqCst);
                        let error = "NOSCRIPT No matching script. Please use EVAL.";
                        return Some(Reply::Error(error.to_owned()));
                    };
                    args[1] = script.clone();
                } else {
                    data.scripts.insert(hash(&args[1]), args[1].clone());
                }
            }
            args[0] = b"EVAL".to_vec();
            let script = text(&args[1]);
            // The script for the hashes has no name, and nothing happens to it.
            let Some(name) = script.split("-- script: ").nth(1) else {
                return Some(shared.data.lock().unwrap().run(&args));
            };
            let name = match name.lines().next().unwrap() {
                "take" if text(&args[9]) != "0" => "take and end",
                name => name,
            };
            let name = name.to_owned();
            shared.called.lock().unwrap().push(name.clone());
            let fault = {
                let mut faults = shared.faults.lock().unwrap();
                let next = faults.iter().position(|(script, _)| *script == name);
                next.and_then(|at| faults.remove(at)).map(|(_, f)| f)
            };
            match &fault {
                Some(Fault::CloseBefore) => return None,
                Some(Fault::SilentBefore) => std::future::pending().await,
                Some(Fault::Refuse(error)) => return Some(Reply::Error((*error).to_owned())),
                Some(Fault::Hold(arrived, go)) => {
                    arrived.notify_one();
                    let mut byte = [0; 1];
                    tokio::select! {
                        () = go.notified() => {}
                        Ok(1..) = socket.peek(&mut byte) => {
                            shared.has_more.store(true, Ordering::SeqCst);
                            go.notified().await;
                        }
                    }
                }
                _ => {}
            }
            let reply = shared.data.lock().unwrap().run(&args);
            shared.changed.notify_waiters();
            match fault {
                Some(Fault::CloseAfter) => None,
                Some(Fault::SilentAfter) => std::future::pending().await,
                _ => Some(reply),
            }
        }
        _ => Some(shared.data.lock().unwrap().run(args)),
    }
}

/// Runs `BZPOPMIN`: waits for a member of one of the sets. Returns `None` when the client left meanwhile.
async fn pop(shared: &Shared, socket: &TcpStream, args: &[Vec<u8>]) -> Option<Reply> {
    let (limit, keys) = args[1..].split_last().unwrap();
    let end = Instant::now() + Duration::from_secs_f64(number(limit));
    loop {
        let changed = shared.changed.notified();
        tokio::pin!(changed);
        changed.as_mut().enable();
        for key in keys {
            let mut data = shared.data.lock().unwrap();
            if let Some(set) = data.sets.get_mut(&text(key)).filter(|set| !set.is_empty()) {
                let (score, member) = set.remove(0);
                return Some(Reply::Array(vec![
                    Reply::Bulk(key.clone()),
                    bulk(member),
                    bulk(score),
                ]));
            }
        }
        let mut byte = [0; 1];
        tokio::select! {
            () = changed => {}
            () = sleep_until(end) => return Some(Reply::Nil),
            _ = socket.peek(&mut byte) => return None,
        }
    }
}

/// Reads one command, an array of bulk strings. Returns it with its length in bytes, or `None` when more is to come.
fn parse(input: &[u8]) -> Option<(Vec<Vec<u8>>, usize)> {
    /// Reads a line such as `*3`, and returns its number and the position after it.
    fn line(input: &[u8], at: usize) -> Option<(usize, usize)> {
        let length = input.get(at..)?.windows(2).position(|w| w == b"\r\n")?;
        let digits = text(&input[at + 1..at + length]);
        Some((digits.parse().unwrap(), at + length + 2))
    }
    let (count, mut at) = line(input, 0)?;
    let mut args = Vec::new();
    for _ in 0..count {
        let (length, start) = line(input, at)?;
        args.push(input.get(start..start + length)?.to_vec());
        at = start + length + 2;
    }
    (at <= input.len()).then_some((args, at))
}
