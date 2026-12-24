use std::collections::{BTreeMap, HashMap};
use std::hash::{BuildHasher, RandomState};
use std::io::{BufRead, BufReader, Write};
use std::net::{Shutdown, TcpListener, TcpStream};
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::sync::{Arc, Mutex, MutexGuard, PoisonError, mpsc};
use std::thread::{self, JoinHandle};
use std::time::{Duration, Instant};

use redis::{Connection, ConnectionAddr, FromRedisValue};
use serde_json::{Value, json};

use super::buffer::{Buffer, Series};
use super::send::{Entry, Outcome, Sender, Totals};
use super::*;
use crate::Metrics;

const TIMEOUT: Duration = Duration::from_secs(2);
const NOW: u64 = 1_700_000_000;

static REDIS: Mutex<()> = Mutex::new(());

struct Redis {
    prefix: String,
    sender: Sender,
    connection: Connection,
    _alone: MutexGuard<'static, ()>,
}

fn redis_url() -> String {
    std::env::var("REDIS_URL").expect("set REDIS_URL to a Redis these tests may write to")
}

impl Redis {
    fn new() -> Self {
        let client = client(&redis_url()).unwrap();
        Self {
            prefix: format!("test-{:x}:", RandomState::new().hash_one(0)),
            connection: client.get_connection_with_timeout(TIMEOUT).unwrap(),
            sender: Sender::new(client, TIMEOUT),
            _alone: REDIS.lock().unwrap_or_else(PoisonError::into_inner),
        }
    }

    fn key(&self, rest: &str) -> String {
        format!("{{{}}}{rest}", self.prefix)
    }

    fn run<T: FromRedisValue>(&mut self, command: &[&str]) -> T {
        let mut cmd = redis::cmd(command[0]);
        cmd.arg(&command[1..]).query(&mut self.connection).unwrap()
    }

    fn metric(&self, kind: Kind, name: &str, labels: &[&str], buckets: &[f64]) -> SharedMetric {
        self.limited(kind, name, labels, buckets, 1000)
    }

    fn limited(
        &self,
        kind: Kind,
        name: &str,
        labels: &[&str],
        buckets: &[f64],
        limit: usize,
    ) -> SharedMetric {
        let buckets = buckets.to_vec();
        let definition = Definition::new(kind, "app", name, "Help", labels, &[], buckets).unwrap();
        SharedMetric::new(&definition, &self.prefix, limit)
    }

    fn send(&mut self, entries: &[Entry]) -> Result<Vec<Outcome>, String> {
        send(&mut self.sender, entries)
    }

    fn metrics(&self, url: &str, change: impl FnOnce(Shared) -> Shared) -> Metrics {
        let mut shared = Shared::new(url).prefix(&self.prefix).namespace("app");
        shared.timeout = TIMEOUT;
        let builder = Metrics::builder("local").strict(false);
        builder.shared(change(shared)).build().unwrap()
    }

    fn total(&mut self, member: &str) -> Option<String> {
        let hash = self.key(":counter:app_jobs_total");
        self.run(&["HGET", &hash, member])
    }

    fn dump(&mut self) -> BTreeMap<String, Vec<String>> {
        let pattern = self.key("*");
        let keys: Vec<String> = self.run(&["KEYS", &pattern]);
        keys.into_iter()
            .map(|key| {
                let kind: String = self.run(&["TYPE", &key]);
                let mut content: Vec<String> = match kind.as_str() {
                    "string" => vec![self.run(&["GET", &key])],
                    "list" => self.run(&["LRANGE", &key, "0", "-1"]),
                    "set" => self.run(&["SMEMBERS", &key]),
                    "zset" => self.run(&["ZRANGE", &key, "0", "-1", "WITHSCORES"]),
                    "hash" => {
                        let fields: BTreeMap<String, String> = self.run(&["HGETALL", &key]);
                        let fields = fields.into_iter();
                        fields.map(|(name, value)| name + "=" + &value).collect()
                    }
                    other => panic!("unexpected type {other}"),
                };
                if kind == "set" {
                    content.sort();
                }
                content.insert(0, kind);
                (key, content)
            })
            .collect()
    }
}

fn send(sender: &mut Sender, entries: &[Entry]) -> Result<Vec<Outcome>, String> {
    let connection = sender.ready()?;
    sender.send(connection, entries, NOW)
}

fn entry(metric: impl Into<Arc<SharedMetric>>, labels: &[&str], totals: Totals) -> Entry {
    Entry {
        metric: metric.into(),
        member: text::labels(labels.iter().copied()),
        totals,
    }
}

fn histogram(buckets: &[u64], sum: f64) -> Totals {
    Totals::Histogram {
        buckets: buckets.to_vec(),
        sum,
    }
}

#[test]
fn puts_the_prefix_in_one_pair_of_braces() {
    for (prefix, expected) in [
        ("", "{metrics}"),
        ("{}", "{metrics}"),
        ("{a}b", "{ab}"),
        ("metrics:", "{metrics:}"),
    ] {
        assert_eq!(hash_tag(prefix), expected);
    }
}

#[test]
fn escapes_the_help_for_the_text_format_and_then_as_json() {
    let help = "Back\\slash\nline \"é\"";
    let definition = Definition::new(Kind::Counter, "", "a", help, &[], &[], vec![]).unwrap();
    assert_eq!(
        SharedMetric::new(&definition, "", 0).meta,
        r#"{"name":"a","help":"Back\\\\slash\\nline \"\u00e9\"","type":"counter","labelNames":[]}"#
    );
}

#[track_caller]
fn refused(shared: Shared, expected: &str) {
    let error = Metrics::builder("app").shared(shared).build().unwrap_err();
    assert_eq!(error.to_string(), expected);
}

#[test]
fn build_checks_the_shared_settings() {
    let shared = || Shared::new("redis://127.0.0.1").namespace("app");
    refused(
        Shared::new("redis://127.0.0.1"),
        "the shared namespace is not set",
    );
    refused(shared().namespace("a-b"), "invalid shared namespace [a-b]");
    refused(
        shared().default_label("a-b", "c"),
        "invalid shared default label name [a-b]",
    );
    refused(
        shared().default_label("a", "b").default_label("a", "c"),
        "shared default label [a] is set twice",
    );
}

#[test]
fn build_refuses_an_address_without_repeating_it() {
    for url in [
        "",
        "127.0.0.1:6379",
        "http://user:secret@127.0.0.1",
        "redis://user:secret@",
        "redis://user:secret@127.0.0.1:port",
        "redis://user:secret@127.0.0.1/name",
        "redis://user:secret@127.0.0.1?protocol=secret",
    ] {
        refused(Shared::new(url).namespace(""), INVALID_ADDRESS);
    }
    for url in ["rediss://user:secret@127.0.0.1", "valkeys://127.0.0.1"] {
        refused(
            Shared::new(url).namespace(""),
            "encrypted Redis connections (rediss://) are not supported",
        );
    }
}

#[test]
fn build_keeps_the_shared_settings() {
    let shared = Shared::new("redis://127.0.0.1:7000/3").namespace("");
    let metrics = Metrics::builder("app").shared(shared).build().unwrap();
    let store = metrics.guard().store();
    assert_eq!(store.prefix, "metrics:");
    assert_eq!(store.limit, 1000);

    let shared = Shared::new("redis://127.0.0.1:7000/3")
        .namespace("jobs")
        .prefix("other:")
        .default_label("environment", &"é".repeat(201))
        .max_series(5)
        .max_series_for("runs_total", 0);
    let metrics = Metrics::builder("app").shared(shared).build().unwrap();
    let store = metrics.guard().store();
    let address = store.client.get_connection_info();
    assert_eq!(
        address.addr(),
        &ConnectionAddr::Tcp("127.0.0.1".to_owned(), 7000)
    );
    assert_eq!(address.redis_settings().db(), 3);
    assert_eq!(store.prefix, "other:");
    assert_eq!(store.namespace, "jobs");
    assert_eq!(
        store.defaults,
        [("environment".to_owned(), "é".repeat(200))]
    );
    assert_eq!(store.limit, 5);
    assert_eq!(store.limits["runs_total"], 0);
}

#[test]
fn stores_a_counter_and_a_histogram() {
    let mut redis = Redis::new();
    let defaults = [("environment".to_owned(), "test".to_owned())];
    let counter = Definition::new(
        Kind::Counter,
        "app",
        "jobs_total",
        "Jobs",
        &["queue"],
        &defaults,
        vec![],
    );
    let counter = Arc::new(SharedMetric::new(&counter.unwrap(), &redis.prefix, 1000));
    let seconds = redis.metric(Kind::Histogram, "seconds", &[], &[0.5, 1.0, 1e25]);
    let entries = [
        entry(counter.clone(), &["a/b", "test"], Totals::Counter(1.5)),
        entry(seconds, &[], histogram(&[2, 0, 3, 4], 0.25)),
        entry(counter, &["a/b", "test"], Totals::Counter(2.0)),
    ];
    assert_eq!(
        redis.send(&entries).unwrap(),
        [const { Outcome::Stored }; 3]
    );

    let hash = redis.key(":counter:app_jobs_total");
    let mut fields: BTreeMap<String, String> = redis.run(&["HGETALL", &hash]);
    let meta: Value = serde_json::from_str(&fields.remove("__meta").unwrap()).unwrap();
    assert_eq!(
        meta,
        json!({"name": "app_jobs_total", "help": "Jobs", "type": "counter",
            "labelNames": ["queue", "environment"]})
    );
    let expected = [(r#"["a\/b","test"]"#.to_owned(), "3.5".to_owned())];
    assert_eq!(fields, BTreeMap::from(expected));

    let hash = redis.key(":histogram:app_seconds");
    let mut fields: BTreeMap<String, String> = redis.run(&["HGETALL", &hash]);
    let meta: Value = serde_json::from_str(&fields.remove("__meta").unwrap()).unwrap();
    assert_eq!(
        meta,
        json!({"name": "app_seconds", "help": "Help", "type": "histogram",
            "labelNames": [], "buckets": [0.5, 1, 1e25]})
    );
    let expected = [
        (r#"{"b":0.5,"labelValues":[]}"#, "2"),
        (r#"{"b":1.0e+25,"labelValues":[]}"#, "3"),
        (r#"{"b":"+Inf","labelValues":[]}"#, "4"),
        (r#"{"b":"sum","labelValues":[]}"#, "0.25"),
    ];
    let expected = expected.map(|(name, value)| (name.to_owned(), value.to_owned()));
    assert_eq!(fields, BTreeMap::from(expected));

    let mut others = redis.dump();
    others.retain(|key, _| !key.contains("}:"));
    let expected = [
        ("layout", vec!["string".to_owned(), "1".to_owned()]),
        (
            "counter_METRIC_KEYS",
            vec!["set".to_owned(), redis.key(":counter:app_jobs_total")],
        ),
        (
            "histogram_METRIC_KEYS",
            vec!["set".to_owned(), redis.key(":histogram:app_seconds")],
        ),
        (
            "series:app_jobs_total",
            vec![
                "zset".to_owned(),
                r#"["a\/b","test"]"#.to_owned(),
                NOW.to_string(),
            ],
        ),
        (
            "series:app_seconds",
            vec!["zset".to_owned(), "[]".to_owned(), NOW.to_string()],
        ),
    ];
    let expected = expected.map(|(key, content)| (redis.key(key), content));
    assert_eq!(others, BTreeMap::from(expected));
}

#[test]
fn stores_200_entries_at_once() {
    let mut redis = Redis::new();
    let metric = Arc::new(redis.metric(Kind::Counter, "jobs_total", &["queue"], &[]));
    let entries: Vec<_> = (0..200)
        .map(|n| entry(metric.clone(), &[&n.to_string()], Totals::Counter(1.0)))
        .collect();
    let outcomes = redis.send(&entries).unwrap();
    assert_eq!(outcomes, [const { Outcome::Stored }; 200]);
    let hash = redis.key(":counter:app_jobs_total");
    assert_eq!(redis.run::<u64>(&["HLEN", &hash]), 201);
}

#[test]
fn stores_after_the_server_forgot_its_scripts() {
    let mut redis = Redis::new();
    let metric = redis.metric(Kind::Counter, "jobs_total", &[], &[]);
    let entries = [entry(metric, &[], Totals::Counter(1.0))];
    assert_eq!(redis.send(&entries).unwrap(), [Outcome::Stored]);
    redis.run::<()>(&["SCRIPT", "FLUSH"]);
    assert_eq!(redis.send(&entries).unwrap(), [Outcome::Stored]);
    let hash = redis.key(":counter:app_jobs_total");
    assert_eq!(redis.run::<String>(&["HGET", &hash, "[]"]), "2");
}

#[test]
fn refuses_a_new_series_over_the_limit() {
    let mut redis = Redis::new();
    let limited = |redis: &Redis, limit| {
        Arc::new(redis.limited(Kind::Counter, "jobs_total", &["queue"], &[], limit))
    };
    let two = limited(&redis, 2);
    let add =
        |metric: &Arc<SharedMetric>, queue| entry(metric.clone(), &[queue], Totals::Counter(1.0));
    let entries = ["a", "b", "c", "a"].map(|queue| add(&two, queue));
    assert_eq!(
        redis.send(&entries).unwrap(),
        [
            Outcome::Stored,
            Outcome::Stored,
            Outcome::Limit,
            Outcome::Stored
        ]
    );
    let hash = redis.key(":counter:app_jobs_total");
    assert_eq!(redis.run::<u64>(&["HLEN", &hash]), 3);

    let unlimited = limited(&redis, 0);
    let outcomes = redis.send(&[add(&unlimited, "c")]).unwrap();
    assert_eq!(outcomes, [Outcome::Stored]);
}

#[test]
fn stores_a_histogram_with_thousands_of_filled_buckets() {
    let mut redis = Redis::new();
    let bounds: Vec<f64> = (1..=8192).map(f64::from).collect();
    let metric = redis.metric(Kind::Histogram, "seconds", &[], &bounds);
    let entries = [entry(metric, &[], histogram(&[1; 8193], 1.0))];
    assert_eq!(redis.send(&entries).unwrap(), [Outcome::Stored]);
    let hash = redis.key(":histogram:app_seconds");
    assert_eq!(redis.run::<u64>(&["HLEN", &hash]), 8195);
}

const FIRST: &str = r#"{"b":1,"labelValues":[]}"#;
const SECOND: &str = r#"{"b":2,"labelValues":[]}"#;
const SUM: &str = r#"{"b":"sum","labelValues":[]}"#;

#[track_caller]
fn fails_completely(before: &[&[&str]], limit: usize, totals: Totals, expected: &str) {
    for stored in [false, true] {
        let mut redis = Redis::new();
        let broken = redis.limited(Kind::Histogram, "broken", &[], &[1.0, 2.0, 3.0], limit);
        let good = redis.metric(Kind::Counter, "good_total", &[], &[]);
        if stored {
            let first = redis.metric(Kind::Histogram, "broken", &[], &[1.0, 2.0, 3.0]);
            let first = entry(first, &[], histogram(&[5, 6, 0, 0], 0.1));
            assert_eq!(redis.send(&[first]).unwrap(), [Outcome::Stored]);
        }
        for command in before {
            let key = redis.key(command[1]);
            if command[0] != "HSET" {
                redis.run::<()>(&["DEL", &key]);
            }
            let mut command = command.to_vec();
            command[1] = &key;
            redis.run::<()>(&command);
        }

        let before = redis.dump();
        let totals = match &totals {
            Totals::Counter(value) => Totals::Counter(*value),
            Totals::Histogram { buckets, sum } => histogram(buckets, *sum),
        };
        let mut entries = vec![entry(broken, &[], totals)];
        let failed = Outcome::Failed(expected.to_owned());
        assert_eq!(redis.send(&entries).unwrap(), [failed]);
        assert_eq!(redis.dump(), before);

        entries.push(entry(good, &[], Totals::Counter(1.0)));
        let outcomes = redis.send(&entries).unwrap();
        assert!(matches!(outcomes[0], Outcome::Failed(_)));
        assert_eq!(outcomes[1..], [Outcome::Stored]);
        let mut after = redis.dump();
        after.retain(|key, _| before.contains_key(key));
        assert_eq!(after, before);
    }
}

fn three_buckets() -> Totals {
    histogram(&[1, 1, 1, 0], 4.5)
}

#[test]
fn stores_nothing_when_a_total_cannot_be_added() {
    let hash = ":histogram:app_broken";
    fails_completely(
        &[&["HSET", hash, SUM, "abc"]],
        1000,
        three_buckets(),
        "Redis answered: ERR hash value is not a float",
    );
    fails_completely(
        &[&["HSET", hash, SECOND, "abc"]],
        1000,
        three_buckets(),
        "Redis answered: ERR hash value is not an integer",
    );
    fails_completely(
        &[&["HSET", hash, FIRST, "7", SECOND, "9223372036854775807"]],
        1000,
        three_buckets(),
        "Redis answered: ERR increment or decrement would overflow",
    );
}

#[test]
fn stores_nothing_when_a_key_has_another_type() {
    for limit in [1000, 0] {
        fails_completely(
            &[&["RPUSH", ":histogram:app_broken", "a"]],
            limit,
            three_buckets(),
            "Redis answered: ERR a key that must be a hash is a list",
        );
        fails_completely(
            &[&["SET", "histogram_METRIC_KEYS", "a"]],
            limit,
            three_buckets(),
            "Redis answered: ERR a key that must be a set is a string",
        );
        fails_completely(
            &[&["SET", "series:app_broken", "a"]],
            limit,
            three_buckets(),
            "Redis answered: ERR a key that must be a zset is a string",
        );
    }
}

#[test]
fn stores_nothing_when_a_new_total_is_not_a_number_redis_takes() {
    let mut redis = Redis::new();
    let broken = redis.metric(Kind::Histogram, "broken", &[], &[1.0]);
    let broken = Arc::new(broken);
    let entries = [
        entry(broken.clone(), &[], histogram(&[1, 1], f64::INFINITY)),
        entry(broken, &[], histogram(&[1, u64::MAX], 1.0)),
    ];
    let outcomes = redis.send(&entries).unwrap();
    assert!(matches!(
        outcomes[..],
        [Outcome::Failed(_), Outcome::Failed(_)]
    ));
    assert_eq!(redis.dump(), BTreeMap::new());
}

#[test]
fn compares_the_stored_definition() {
    let mut redis = Redis::new();
    let hash = redis.key(":counter:app_jobs_total");
    redis.run::<()>(&["HSET", &hash, "__meta", r#"{"labelNames":null}"#]);
    let plain = redis.metric(Kind::Counter, "jobs_total", &[], &[]);
    let labelled = redis.metric(Kind::Counter, "jobs_total", &["queue"], &[]);
    let entries = [
        entry(plain, &[], Totals::Counter(1.0)),
        entry(labelled, &["a"], Totals::Counter(1.0)),
    ];
    assert_eq!(
        redis.send(&entries).unwrap(),
        [Outcome::Stored, Outcome::Differs]
    );
    assert_eq!(redis.run::<u64>(&["HLEN", &hash]), 2);

    let hash = redis.key(":histogram:app_seconds");
    let meta = r#"{"labelNames":[],"buckets":[1.0,2.5]}"#;
    redis.run::<()>(&["HSET", &hash, "__meta", meta]);
    let entries = [&[1.0, 2.5], &[1.0, 2.0]].map(|buckets| {
        let metric = redis.metric(Kind::Histogram, "seconds", &[], buckets);
        entry(metric, &[], histogram(&[1, 0, 0], 1.0))
    });
    assert_eq!(
        redis.send(&entries).unwrap(),
        [Outcome::Stored, Outcome::Differs]
    );
    assert_eq!(redis.run::<u64>(&["HLEN", &hash]), 3);
}

#[test]
fn refuses_a_store_with_another_layout() {
    let mut redis = Redis::new();
    let layout = redis.key("layout");
    let metric = Arc::new(redis.metric(Kind::Counter, "jobs_total", &[], &[]));
    let entries = [1.0, 2.0, 3.0].map(|value| entry(metric.clone(), &[], Totals::Counter(value)));

    redis.run::<()>(&["SET", &layout, "2"]);
    let before = redis.dump();
    let expected = "the store has layout version [2], which this version of vennacor-metrics does \
        not support";
    let refused = || Outcome::Layout(expected.to_owned());
    assert_eq!(
        redis.send(&entries).unwrap(),
        [refused(), refused(), refused()]
    );
    assert_eq!(redis.dump(), before);

    redis.run::<()>(&["DEL", &layout]);
    redis.run::<()>(&["HSET", &layout, "a", "b"]);
    let before = redis.dump();
    let expected = "could not read the layout version: Redis answered: WRONGTYPE";
    let refused = || Outcome::Layout(expected.to_owned());
    assert_eq!(
        redis.send(&entries).unwrap(),
        [refused(), refused(), refused()]
    );
    assert_eq!(redis.dump(), before);

    redis.run::<()>(&["DEL", &layout]);
    assert_eq!(redis.send(&entries[..1]).unwrap(), [Outcome::Stored]);
}

fn send_restricted(redis: &mut Redis, rules: &[&str]) -> Result<Vec<Outcome>, String> {
    let random = |n: u8| format!("{:016x}", RandomState::new().hash_one(n));
    let (name, password) = (random(0), random(1));
    let info = client(&redis_url()).unwrap().get_connection_info().clone();
    let settings = info.redis_settings().clone();
    let settings = settings.set_username(&name).set_password(&password);
    let client = Client::open(info.set_redis_settings(settings)).unwrap();
    let metric = redis.metric(Kind::Histogram, "seconds", &[], &[1.0]);
    let entries = [entry(metric, &[], histogram(&[1, 0], 1.0))];

    let add = format!(">{password}");
    let user = ["ACL", "SETUSER", &name, "on", &add, "~*", "+@all"];
    redis.run::<()>(&[&user, rules].concat());
    let result = send(&mut Sender::new(client, TIMEOUT), &entries);
    redis.run::<()>(&["ACL", "DELUSER", &name]);

    let text = format!("{result:?}");
    assert!(!text.contains(&name), "{text}");
    assert!(!text.contains(&password), "{text}");
    result
}

const REFUSED: &str = "Redis answered: the user has no permission for a command or key";

#[test]
fn reports_a_refused_command_without_the_user_name() {
    for command in ["-hincrbyfloat", "-hincrby", "-type", "-zcard", "-evalsha"] {
        let mut redis = Redis::new();
        let failed = Outcome::Failed(REFUSED.to_owned());
        assert_eq!(send_restricted(&mut redis, &[command]), Ok(vec![failed]));
        assert_eq!(redis.dump(), BTreeMap::new());
    }
}

#[test]
fn reports_a_refused_key_without_the_user_name() {
    let mut redis = Redis::new();
    let keys = format!("~{}", redis.key(":*"));
    let result = send_restricted(&mut redis, &["resetkeys", &keys]);
    assert!(format!("{result:?}").contains(REFUSED), "{result:?}");
    assert_eq!(redis.dump(), BTreeMap::new());
}

#[test]
fn reports_a_refused_layout_or_script_without_the_user_name() {
    let mut redis = Redis::new();
    assert_eq!(
        send_restricted(&mut redis, &["-get"]),
        Ok(vec![Outcome::Layout(format!(
            "could not read the layout version: {REFUSED}"
        ))])
    );
    assert_eq!(redis.dump(), BTreeMap::new());
    assert_eq!(
        send_restricted(&mut redis, &["-script"]),
        Err(REFUSED.to_owned())
    );
}

type Command = Vec<String>;

fn read_command(reader: &mut impl BufRead) -> Option<Command> {
    let number = |reader: &mut dyn BufRead| {
        let mut line = String::new();
        reader.read_line(&mut line).ok()?;
        line.get(1..)?.trim_end().parse::<usize>().ok()
    };
    let parts = number(reader)?;
    (0..parts)
        .map(|_| {
            let mut part = vec![0; number(reader)? + 2];
            reader.read_exact(&mut part).ok()?;
            part.truncate(part.len() - 2);
            String::from_utf8(part).ok()
        })
        .collect()
}

fn stub(
    answer: impl Fn(usize, &Command) -> Option<&'static str> + Send + 'static,
) -> (String, JoinHandle<Vec<Command>>) {
    let listener = TcpListener::bind("127.0.0.1:0").unwrap();
    let url = format!("redis://user:secret@{}", listener.local_addr().unwrap());
    let server = thread::spawn(move || {
        let (stream, _) = listener.accept().unwrap();
        serve(&stream, usize::MAX, answer)
    });
    (url, server)
}

fn serve(
    mut stream: &TcpStream,
    count: usize,
    answer: impl Fn(usize, &Command) -> Option<&'static str>,
) -> Vec<Command> {
    let mut reader = BufReader::new(stream);
    let mut commands = Vec::new();
    while commands.len() < count
        && let Some(command) = read_command(&mut reader)
    {
        if let Some(answer) = answer(commands.len(), &command) {
            stream.write_all(answer.as_bytes()).unwrap();
        }
        commands.push(command);
    }
    commands
}

fn stub_each(answers: Vec<usize>) -> (String, JoinHandle<Vec<Vec<Command>>>) {
    let listener = TcpListener::bind("127.0.0.1:0").unwrap();
    let url = format!("redis://user:secret@{}", listener.local_addr().unwrap());
    let server = thread::spawn(move || {
        let connection = |count| {
            let (stream, _) = listener.accept().unwrap();
            serve(&stream, usize::MAX, |index, command| {
                (index < count)
                    .then(|| is_answered(index, command))
                    .flatten()
            })
        };
        answers.into_iter().map(connection).collect()
    });
    (url, server)
}

fn some_entries(count: usize) -> Vec<Entry> {
    let definition = Definition::new(Kind::Counter, "", "a", "", &[], &[], vec![]).unwrap();
    let metric = Arc::new(SharedMetric::new(&definition, "", 0));
    (0..count)
        .map(|_| entry(metric.clone(), &[], Totals::Counter(1.0)))
        .collect()
}

#[test]
fn sends_each_entry_once_when_the_script_is_missing() {
    let (url, server) = stub(|index, _| {
        Some(match index {
            0 => "+OK\r\n",
            1 => "$1\r\na\r\n",
            3 => "-NOSCRIPT No matching script.\r\n",
            5 => "-ERR unknown command 'EVALSHA', with args beginning with: 'a' 'secret'\r\n",
            _ => ":1\r\n",
        })
    });
    let mut sender = Sender::new(client(&url).unwrap(), TIMEOUT);
    let outcomes = send(&mut sender, &some_entries(4)).unwrap();
    assert_eq!(
        outcomes,
        [
            Outcome::Stored,
            Outcome::Failed("Redis answered: NOSCRIPT".to_owned()),
            Outcome::Stored,
            Outcome::Failed("Redis answered: ERR unknown command 'EVALSHA'".to_owned())
        ]
    );
    drop(sender);
    let sent = server.join().unwrap();
    let names: Vec<_> = sent.iter().map(|command| command[0].as_str()).collect();
    assert_eq!(names[..2], ["AUTH", "SCRIPT"]);
    assert_eq!(names[2..], ["EVALSHA"; 4]);
}

#[test]
fn gives_up_when_the_script_cannot_be_loaded() {
    let (url, server) = stub(|index, _| {
        Some(match index {
            0 => "+OK\r\n",
            1 => "-OOM command not allowed\r\n",
            _ => ":1\r\n",
        })
    });
    let mut sender = Sender::new(client(&url).unwrap(), TIMEOUT);
    let message = send(&mut sender, &some_entries(1)).unwrap_err();
    assert_eq!(message, "Redis answered: OOM");
    server.join().unwrap();
}

#[test]
fn gives_up_when_the_server_stops_answering() {
    for answers in [1, 2, 10] {
        let (url, server) = stub(move |index, _| {
            let answer = match index {
                0 => "+OK\r\n",
                1 => "$1\r\na\r\n",
                _ => ":1\r\n",
            };
            (index < answers).then_some(answer)
        });
        let timeout = Duration::from_millis(500);
        let mut sender = Sender::new(client(&url).unwrap(), timeout);
        let start = Instant::now();
        let message = send(&mut sender, &some_entries(200)).unwrap_err();
        assert!(start.elapsed() < 2 * timeout, "{:?}", start.elapsed());
        assert_eq!(message, "lost the connection to Redis: timed out");
        server.join().unwrap();
    }
}

#[test]
fn connects_again_when_an_idle_connection_was_lost() {
    for silent in [false, true] {
        let listener = TcpListener::bind("127.0.0.1:0").unwrap();
        let url = format!("redis://user:secret@{}", listener.local_addr().unwrap());
        let (closed, wait) = mpsc::channel();
        let server = thread::spawn(move || {
            let (first, _) = listener.accept().unwrap();
            let mut commands = serve(&first, 3, |index, _| stored(index));
            let first = silent.then_some(first);
            closed.send(()).unwrap();
            let (second, _) = listener.accept().unwrap();
            commands.extend(serve(&second, usize::MAX, |index, _| stored(index)));
            drop(first);
            commands
        });
        let mut sender = Sender::new(client(&url).unwrap(), Duration::from_millis(500));
        assert_eq!(
            send(&mut sender, &some_entries(1)),
            Ok(vec![Outcome::Stored])
        );
        wait.recv().unwrap();
        let outcomes = send(&mut sender, &some_entries(2)).unwrap();
        assert_eq!(outcomes, [Outcome::Stored, Outcome::Stored]);
        drop(sender);
        let sent = server.join().unwrap();
        let names: Vec<_> = sent.iter().map(|command| command[0].as_str()).collect();
        let expected = "AUTH SCRIPT EVALSHA AUTH SCRIPT EVALSHA EVALSHA";
        assert_eq!(names.join(" "), expected);
    }
}

#[test]
fn gives_up_after_an_unexpected_answer() {
    let (url, server) = stub(|index, _| {
        if index == 2 {
            Some(":7\r\n")
        } else {
            stored(index)
        }
    });
    let mut sender = Sender::new(client(&url).unwrap(), TIMEOUT);
    let message = send(&mut sender, &some_entries(2)).unwrap_err();
    assert_eq!(message, "Redis sent an unexpected answer");
    assert_eq!(server.join().unwrap().len(), 4);
}

#[test]
fn never_repeats_the_address() {
    let client_at = |address: &str| client(&format!("redis://user:secret@{address}")).unwrap();
    let address = client(&redis_url()).unwrap();
    let ConnectionAddr::Tcp(host, port) = address.get_connection_info().addr() else {
        panic!("REDIS_URL must have a host");
    };
    let listener = TcpListener::bind("127.0.0.1:0").unwrap();
    let silent = listener.local_addr().unwrap().to_string();
    let closed = {
        let listener = TcpListener::bind("127.0.0.1:0").unwrap();
        listener.local_addr().unwrap().to_string()
    };
    let (repeating, server) = stub(|_, _| {
        Some("-ERR unknown command `AUTH`, with args beginning with: `user` `secret`\r\n")
    });

    for (client, timeout, expected) in [
        (
            client_at(&format!("{host}:{port}")),
            TIMEOUT,
            "authentication failed (WRONGPASS)",
        ),
        (client_at(&closed), TIMEOUT, "connection refused"),
        (client_at(&silent), Duration::from_millis(200), "timed out"),
        (
            client(&repeating).unwrap(),
            TIMEOUT,
            "authentication failed (ERR)",
        ),
    ] {
        let message = send(&mut Sender::new(client, timeout), &some_entries(1)).unwrap_err();
        assert_eq!(message, format!("could not connect to Redis: {expected}"));
    }
    server.join().unwrap();
}

#[track_caller]
fn within(limit: Duration, mut done: impl FnMut() -> bool) {
    let start = Instant::now();
    while !done() {
        assert!(start.elapsed() < limit, "not done within {limit:?}");
        thread::sleep(Duration::from_millis(5));
    }
}

#[track_caller]
fn takes_at_most(limit: Duration, run: impl FnOnce()) {
    let start = Instant::now();
    run();
    assert!(start.elapsed() < limit, "took {:?}", start.elapsed());
}

const LONGEST_WAIT: Duration = Duration::from_millis(1500);

fn reports(metrics: &Metrics) -> Vec<String> {
    let seen = &metrics.guard().0.reporter.seen;
    let mut messages: Vec<_> = seen.lock().unwrap().keys().cloned().collect();
    messages.sort();
    messages
}

fn held(metrics: &Metrics) -> usize {
    metrics.guard().0.state().metrics[0].series.len()
}

fn waiting(buffer: &Buffer, member: &str) -> Option<f64> {
    match buffer.state().metrics[0].series.get(member)?.totals {
        Some(Totals::Counter(total)) => Some(total),
        _ => None,
    }
}

fn is_sending(metrics: &Metrics, member: &str) -> bool {
    let state = metrics.guard().0.state();
    let series = state.metrics[0].series.get(member);
    series.is_some_and(|series| series.sending)
}

fn accepted(metrics: &Metrics) -> Vec<String> {
    let state = metrics.guard().0.state();
    let series = state.metrics[0].series.iter();
    let mut members: Vec<_> = series
        .filter(|(_, series)| series.accepted.is_some())
        .map(|(member, _)| member.clone())
        .collect();
    members.sort();
    members
}

struct Proxy {
    url: String,
    down: Arc<AtomicBool>,
    blocked: Arc<AtomicBool>,
    connections: Arc<AtomicUsize>,
    calls: Arc<AtomicUsize>,
    accepted: Arc<Mutex<Option<TcpStream>>>,
}

fn read_reply(reader: &mut impl BufRead) -> Option<Vec<u8>> {
    let mut reply = Vec::new();
    reader.read_until(b'\n', &mut reply).ok()?;
    let kind = *reply.first()?;
    let count = std::str::from_utf8(&reply[1..]).unwrap().trim_end();
    if kind == b'$' && count != "-1" {
        let mut text = vec![0; count.parse::<usize>().unwrap() + 2];
        reader.read_exact(&mut text).ok()?;
        reply.extend(text);
    } else if kind == b'*' {
        for _ in 0..count.parse::<usize>().unwrap() {
            reply.extend(read_reply(reader)?);
        }
    }
    Some(reply)
}

fn proxy(swallow_first: bool) -> Proxy {
    let info = client(&redis_url()).unwrap().get_connection_info().clone();
    let ConnectionAddr::Tcp(host, port) = info.addr().clone() else {
        panic!("REDIS_URL must have a host");
    };
    let listener = TcpListener::bind("127.0.0.1:0").unwrap();
    let address = listener.local_addr().unwrap();
    let proxy = Proxy {
        url: format!("redis://{address}/{}", info.redis_settings().db()),
        down: Arc::default(),
        blocked: Arc::default(),
        connections: Arc::default(),
        calls: Arc::default(),
        accepted: Arc::default(),
    };
    let (down, connections) = (proxy.down.clone(), proxy.connections.clone());
    let (calls, accepted) = (proxy.calls.clone(), proxy.accepted.clone());
    let blocked = proxy.blocked.clone();
    thread::spawn(move || {
        for stream in listener.incoming() {
            let mut stream = stream.unwrap();
            *accepted.lock().unwrap() = Some(stream.try_clone().unwrap());
            connections.fetch_add(1, Ordering::SeqCst);
            let mut redis = TcpStream::connect((host.as_str(), port)).unwrap();
            let mut commands = BufReader::new(stream.try_clone().unwrap());
            let mut replies = BufReader::new(redis.try_clone().unwrap());
            while let Some(command) = read_command(&mut commands) {
                if blocked.load(Ordering::SeqCst) {
                    while blocked.load(Ordering::SeqCst) {
                        thread::sleep(Duration::from_millis(5));
                    }
                    break;
                }
                if down.load(Ordering::SeqCst) {
                    break;
                }
                let mut packed = format!("*{}\r\n", command.len());
                for part in &command {
                    packed += &format!("${}\r\n{part}\r\n", part.len());
                }
                redis.write_all(packed.as_bytes()).unwrap();
                let reply = read_reply(&mut replies).unwrap();
                if command[0] == "EVALSHA"
                    && calls.fetch_add(1, Ordering::SeqCst) == 0
                    && swallow_first
                {
                    continue;
                }
                if stream.write_all(&reply).is_err() {
                    break;
                }
            }
            accepted.lock().unwrap().take();
        }
    });
    proxy
}

fn sent(command: &Command) -> Option<(String, String)> {
    (command[0] == "EVALSHA").then(|| (command[9].clone(), command[12].clone()))
}

fn stored(index: usize) -> Option<&'static str> {
    Some(match index {
        0 => "+OK\r\n",
        1 => "$1\r\na\r\n",
        _ => ":1\r\n",
    })
}

fn is_answered(index: usize, command: &Command) -> Option<&'static str> {
    if command[0] == "SCRIPT" {
        stored(1)
    } else {
        stored(index)
    }
}

#[test]
fn stores_exactly_what_many_threads_record() {
    let mut redis = Redis::new();
    let metrics = redis.metrics(&redis_url(), |shared| shared);
    let jobs = metrics.shared_counter("jobs_total", "Jobs", ["queue"]);
    let seconds = metrics.shared_histogram("seconds", "Seconds", [], &[1.0, 2.0]);
    thread::scope(|scope| {
        for _ in 0..8 {
            scope.spawn(|| {
                for _ in 0..1000 {
                    jobs.inc(["a"]);
                    seconds.observe([], 0.5);
                    seconds.observe([], 2.0);
                    seconds.observe([], 3.0);
                }
            });
        }
    });
    metrics.flush();
    assert_eq!(redis.total(r#"["a"]"#).unwrap(), "8000");
    let hash = redis.key(":histogram:app_seconds");
    let mut fields: BTreeMap<String, String> = redis.run(&["HGETALL", &hash]);
    fields.remove("__meta").unwrap();
    let expected = [
        (FIRST, "8000"),
        (SECOND, "8000"),
        (r#"{"b":"+Inf","labelValues":[]}"#, "8000"),
        (SUM, "44000"),
    ];
    let expected = expected.map(|(name, value)| (name.to_owned(), value.to_owned()));
    assert_eq!(fields, BTreeMap::from(expected));

    jobs.inc(["a"]);
    within(Duration::from_secs(3), || {
        redis.total(r#"["a"]"#).unwrap() == "8001"
    });
    assert_eq!(reports(&metrics), [""; 0]);
    assert!(metrics.render().unwrap().is_empty());
}

fn histogram_fields(redis: &mut Redis) -> BTreeMap<String, String> {
    let hash = redis.key(":histogram:app_seconds");
    let mut fields: BTreeMap<String, String> = redis.run(&["HGETALL", &hash]);
    fields.remove("__meta").unwrap();
    fields
}

#[test]
fn sends_values_once_when_their_answer_is_lost() {
    let mut redis = Redis::new();
    let proxy = proxy(true);
    let metrics = redis.metrics(&proxy.url, |mut shared| {
        shared.timeout = Duration::from_millis(500);
        shared
    });
    let jobs = metrics.shared_counter("jobs_total", "Jobs", []);
    let seconds = metrics.shared_histogram("seconds", "Seconds", [], &[1.0, 2.0]);
    let record = |count: f64, value| {
        jobs.inc_by([], count);
        seconds.observe([], value);
    };
    record(1.0, 0.5);
    within(TIMEOUT, || is_sending(&metrics, "[]"));
    record(10.0, 2.0);
    metrics.flush();
    metrics.flush();
    assert_eq!(redis.total("[]").unwrap(), "11");
    let lost = "dropped shared metrics: lost the connection to Redis: timed out";
    assert_eq!(reports(&metrics), [lost]);
    drop((jobs, seconds, metrics));
    let fields = histogram_fields(&mut redis);
    assert_eq!(fields[FIRST], "1");
    assert_eq!(fields[SECOND], "1");
    assert_eq!(fields[SUM], "2.5");
    assert_eq!(proxy.calls.load(Ordering::SeqCst), 4);
}

#[test]
fn keeps_what_is_recorded_while_the_connection_is_checked() {
    let mut redis = Redis::new();
    let proxy = proxy(false);
    let metrics = redis.metrics(&proxy.url, |shared| shared);
    let jobs = metrics.shared_counter("jobs_total", "Jobs", []);
    let seconds = metrics.shared_histogram("seconds", "Seconds", [], &[1.0, 2.0]);
    proxy.blocked.store(true, Ordering::SeqCst);
    jobs.inc([]);
    seconds.observe([], 0.5);
    within(TIMEOUT, || proxy.connections.load(Ordering::SeqCst) == 1);
    jobs.inc_by([], 10.0);
    seconds.observe([], 2.0);
    seconds.observe([], 3.0);
    assert!(!is_sending(&metrics, "[]"));
    proxy.down.store(true, Ordering::SeqCst);
    proxy.blocked.store(false, Ordering::SeqCst);
    metrics.flush();
    let kept = "could not store shared metrics yet: lost the connection to Redis: the connection \
        broke";
    assert_eq!(reports(&metrics), [kept]);
    assert_eq!(redis.total("[]"), None);

    jobs.inc_by([], 100.0);
    seconds.observe([], 0.5);
    proxy.down.store(false, Ordering::SeqCst);
    metrics.flush();
    assert_eq!(redis.total("[]").unwrap(), "111");
    let expected = [
        (FIRST, "2"),
        (SECOND, "1"),
        (r#"{"b":"+Inf","labelValues":[]}"#, "1"),
        (SUM, "6"),
    ];
    let expected = expected.map(|(name, value)| (name.to_owned(), value.to_owned()));
    assert_eq!(histogram_fields(&mut redis), BTreeMap::from(expected));
    assert_eq!(proxy.calls.load(Ordering::SeqCst), 2);
}

#[test]
fn stores_what_was_kept_once_redis_answers_again() {
    let mut redis = Redis::new();
    let proxy = proxy(false);
    let metrics = redis.metrics(&proxy.url, |shared| shared);
    let jobs = metrics.shared_counter("jobs_total", "Jobs", []);
    jobs.inc([]);
    metrics.flush();
    proxy.down.store(true, Ordering::SeqCst);
    for _ in 0..3 {
        jobs.inc_by([], 10.0);
        metrics.flush();
    }
    assert_eq!(redis.total("[]").unwrap(), "1");
    assert_eq!(reports(&metrics).len(), 1);

    proxy.down.store(false, Ordering::SeqCst);
    within(Duration::from_secs(3), || {
        redis.total("[]").unwrap() == "31"
    });
    assert_eq!(proxy.calls.load(Ordering::SeqCst), 2);
}

#[test]
fn keeps_values_while_the_script_is_refused_and_drops_refused_writes() {
    let mut redis = Redis::new();
    let random = |n: u8| format!("{:016x}", RandomState::new().hash_one(n));
    let (name, password) = (random(0), random(1));
    let info = client(&redis_url()).unwrap().get_connection_info().clone();
    let db = info.redis_settings().db();
    let url = format!("redis://{name}:{password}@{}/{db}", info.addr());
    let add = format!(">{password}");
    let user = [
        "ACL", "SETUSER", &name, "on", &add, "~*", "+@all", "-script",
    ];
    redis.run::<()>(&user);
    let metrics = redis.metrics(&url, |shared| shared);
    let jobs = metrics.shared_counter("jobs_total", "Jobs", []);
    jobs.inc([]);
    metrics.flush();
    let kept = format!("could not store shared metrics yet: {REFUSED}");
    assert_eq!(reports(&metrics), [kept]);
    metrics.guard().0.reporter.seen.lock().unwrap().clear();
    redis.run::<()>(&["ACL", "SETUSER", &name, "+script", "-evalsha"]);
    jobs.inc([]);
    metrics.flush();
    let dropped = format!("dropped values of metric [app_jobs_total]: {REFUSED}");
    assert_eq!(reports(&metrics), [dropped]);
    redis.run::<()>(&["ACL", "SETUSER", &name, "+evalsha"]);
    jobs.inc([]);
    metrics.flush();
    redis.run::<()>(&["ACL", "DELUSER", &name]);
    assert_eq!(redis.total("[]").unwrap(), "1");
}

#[test]
fn loses_nothing_when_an_idle_connection_closes() {
    let mut redis = Redis::new();
    let proxy = proxy(false);
    let metrics = redis.metrics(&proxy.url, |shared| shared);
    let jobs = metrics.shared_counter("jobs_total", "Jobs", []);
    jobs.inc([]);
    metrics.flush();
    let idle = proxy.accepted.lock().unwrap().take().unwrap();
    idle.shutdown(Shutdown::Both).unwrap();
    jobs.inc_by([], 10.0);
    metrics.flush();
    assert_eq!(redis.total("[]").unwrap(), "11");
    assert_eq!(proxy.connections.load(Ordering::SeqCst), 2);
    assert_eq!(reports(&metrics), [""; 0]);
}

#[test]
fn keeps_no_stored_series_in_memory_without_a_limit() {
    let mut redis = Redis::new();
    let metrics = redis.metrics(&redis_url(), |shared| shared.max_series(0));
    let jobs = metrics.shared_counter("jobs_total", "Jobs", ["queue"]);
    jobs.inc(["a"]);
    jobs.inc(["b"]);
    metrics.flush();
    assert_eq!(redis.total(r#"["b"]"#).unwrap(), "1");
    assert_eq!(held(&metrics), 0);
}

#[test]
fn recording_is_quick_while_nothing_listens() {
    let address = {
        let listener = TcpListener::bind("127.0.0.1:0").unwrap();
        listener.local_addr().unwrap()
    };
    let shared = Shared::new(&format!("redis://{address}")).namespace("app");
    let builder = Metrics::builder("").strict(false);
    let metrics = builder.shared(shared).build().unwrap();
    takes_at_most(Duration::from_millis(100), || metrics.flush());

    let jobs = metrics.shared_counter("jobs_total", "Jobs", ["queue"]);
    takes_at_most(Duration::from_secs(1), || {
        for _ in 0..10_000 {
            jobs.inc(["a"]);
        }
    });
    takes_at_most(LONGEST_WAIT, || metrics.flush());
    let refused =
        "could not store shared metrics yet: could not connect to Redis: connection refused";
    assert!(reports(&metrics).contains(&refused.to_owned()));
    jobs.inc(["a"]);
    takes_at_most(LONGEST_WAIT, || metrics.flush());
    assert_eq!(reports(&metrics), [refused]);
    assert_eq!(waiting(&metrics.guard().0, r#"["a"]"#), Some(10_001.0));
}

#[test]
fn flush_and_drop_do_not_wait_long_for_a_silent_server() {
    let listener = TcpListener::bind("127.0.0.1:0").unwrap();
    let url = format!("redis://{}", listener.local_addr().unwrap());
    for timeout in [Duration::from_millis(100), Duration::from_secs(10)] {
        let mut shared = Shared::new(&url).namespace("app");
        shared.timeout = timeout;
        let builder = Metrics::builder("").strict(false);
        let metrics = builder.shared(shared).build().unwrap();
        let jobs = metrics.shared_counter("jobs_total", "Jobs", []);
        jobs.inc([]);
        takes_at_most(LONGEST_WAIT, || metrics.flush());
        drop(metrics);
        jobs.inc([]);
        takes_at_most(LONGEST_WAIT, || drop(jobs));
    }
}

#[test]
fn accepted_series_keep_counting_while_redis_is_down() {
    let mut redis = Redis::new();
    let proxy = proxy(false);
    let metrics = redis.metrics(&proxy.url, |shared| shared.max_series(2));
    let jobs = metrics.shared_counter("jobs_total", "Jobs", ["queue"]);
    jobs.inc(["a"]);
    jobs.inc(["b"]);
    metrics.flush();
    jobs.inc(["a"]);
    metrics.flush();
    let both = [r#"["a"]"#, r#"["b"]"#];
    assert_eq!(accepted(&metrics), both);
    assert_eq!(reports(&metrics), [""; 0]);

    proxy.down.store(true, Ordering::SeqCst);
    for n in 0..1000 {
        jobs.inc([&n.to_string()]);
        assert!(held(&metrics) <= 4);
    }
    let full =
        "dropped a new series of metric [app_jobs_total]: it has reached its limit of 2 series";
    assert!(reports(&metrics).contains(&full.to_owned()));
    for _ in 0..1000 {
        jobs.inc(["a"]);
        jobs.inc_by(["b"], 2.0);
    }
    metrics.flush();
    assert_eq!(accepted(&metrics), both);
    assert_eq!(held(&metrics), 4);

    proxy.down.store(false, Ordering::SeqCst);
    metrics.flush();
    assert_eq!(redis.total(both[0]).unwrap(), "1002");
    assert_eq!(redis.total(both[1]).unwrap(), "2001");
    assert_eq!(redis.total(r#"["0"]"#), None);
    assert_eq!(accepted(&metrics), both);
    assert_eq!(held(&metrics), 2);
}

#[test]
fn forgets_the_series_stored_longest_ago_after_a_prune() {
    let mut redis = Redis::new();
    let metrics = redis.metrics(&redis_url(), |shared| shared.max_series(2));
    let jobs = metrics.shared_counter("jobs_total", "Jobs", ["queue"]);
    for queue in ["b", "a"] {
        jobs.inc([queue]);
        metrics.flush();
    }
    let (a, b, c) = (r#"["a"]"#, r#"["b"]"#, r#"["c"]"#);
    let (series, hash) = (
        redis.key("series:app_jobs_total"),
        redis.key(":counter:app_jobs_total"),
    );
    redis.run::<()>(&["ZREM", &series, b]);
    redis.run::<()>(&["HDEL", &hash, b]);

    jobs.inc(["c"]);
    metrics.flush();
    assert_eq!(redis.total(c).unwrap(), "1");
    assert_eq!(accepted(&metrics), [a, c]);
    assert_eq!(held(&metrics), 2);
    for n in 0..1000 {
        jobs.inc([&n.to_string()]);
        jobs.inc(["a"]);
        assert!(held(&metrics) <= 4);
    }
    metrics.flush();
    assert_eq!(accepted(&metrics), [a, c]);
    assert_eq!(redis.total(a).unwrap(), "1001");
    assert_eq!(redis.total(b), None);
}

#[test]
fn keeps_what_is_recorded_while_a_batch_is_sent() {
    let redis = Redis::new();
    let (release, wait) = mpsc::channel();
    let (url, server) = stub(move |index, command| {
        if index == 2 {
            wait.recv().unwrap();
        }
        is_answered(index, command)
    });
    let metrics = redis.metrics(&url, |mut shared| {
        shared.timeout = Duration::from_secs(20);
        shared.max_series(2)
    });
    let jobs = metrics.shared_counter("jobs_total", "Jobs", ["queue"]);
    jobs.inc(["a"]);
    jobs.inc(["b"]);
    let a = r#"["a"]"#;
    within(Duration::from_secs(5), || is_sending(&metrics, a));
    jobs.inc_by(["a"], 5.0);
    jobs.inc(["c"]);
    assert_eq!(waiting(&metrics.guard().0, a), Some(5.0));
    assert_eq!(held(&metrics), 2);
    let full =
        "dropped a new series of metric [app_jobs_total]: it has reached its limit of 2 series";
    assert_eq!(reports(&metrics), [full]);

    release.send(()).unwrap();
    metrics.flush();
    drop((jobs, metrics));
    let mut calls: Vec<_> = server.join().unwrap().iter().filter_map(sent).collect();
    calls[..2].sort();
    let expected = [(a, "1"), (r#"["b"]"#, "1"), (a, "5")];
    assert_eq!(calls, expected.map(|(a, b)| (a.to_owned(), b.to_owned())));
}

#[test]
fn flush_and_drop_wait_for_a_slow_batch() {
    let redis = Redis::new();
    let arrived: Arc<Mutex<Vec<String>>> = Arc::default();
    let log = arrived.clone();
    let (url, server) = stub(move |index, command| {
        if let Some((member, _)) = sent(command) {
            if index == 2 {
                thread::sleep(Duration::from_millis(300));
            }
            log.lock().unwrap().push(member);
        }
        is_answered(index, command)
    });
    let metrics = redis.metrics(&url, |shared| shared);
    let jobs = metrics.shared_counter("jobs_total", "Jobs", ["queue"]);
    let has = |queue: &str| arrived.lock().unwrap().contains(&format!(r#"["{queue}"]"#));
    jobs.inc(["first"]);
    within(Duration::from_secs(5), || {
        is_sending(&metrics, r#"["first"]"#)
    });
    jobs.inc(["second"]);
    thread::scope(|scope| {
        for _ in 0..2 {
            let metrics = metrics.clone();
            scope.spawn(move || {
                takes_at_most(LONGEST_WAIT, || metrics.flush());
                assert!(has("first") && has("second"));
                takes_at_most(LONGEST_WAIT, || drop(metrics));
            });
        }
        jobs.inc(["third"]);
        takes_at_most(LONGEST_WAIT, || drop((jobs, metrics)));
    });
    assert!(has("third"));
    assert_eq!(arrived.lock().unwrap().len(), 3);
    server.join().unwrap();
}

#[test]
fn keeps_the_groups_after_a_failure() {
    let dropped = "dropped shared metrics: lost the connection to Redis: timed out";
    let kept = "could not store shared metrics yet: lost the connection to Redis: timed out";
    let silent = "could not store shared metrics yet: could not connect to Redis: timed out";
    for (answers, sent_first, expected) in [
        (vec![203, usize::MAX], 400, vec![kept, dropped]),
        (vec![202, 0, usize::MAX], 200, vec![silent]),
    ] {
        let redis = Redis::new();
        let (url, server) = stub_each(answers);
        let metrics = redis.metrics(&url, |mut shared| {
            shared.timeout = Duration::from_millis(300);
            shared
        });
        let jobs = metrics.shared_counter("jobs_total", "Jobs", ["queue"]);
        {
            let mut state = metrics.guard().0.state();
            for n in 0..450 {
                let series = Series {
                    totals: Some(Totals::Counter(1.0)),
                    ..Series::default()
                };
                let member = format!(r#"["{n}"]"#);
                state.metrics[0].series.insert(member, series);
            }
        }
        jobs.inc(["0"]);
        metrics.flush();
        assert_eq!(accepted(&metrics).len(), 200);
        assert_eq!(held(&metrics), 650 - sent_first);
        assert_eq!(reports(&metrics), expected);

        metrics.flush();
        let stored = 650 - sent_first;
        assert_eq!(accepted(&metrics).len(), stored);
        assert_eq!(held(&metrics), stored);
        assert_eq!(reports(&metrics), expected);
        drop((jobs, metrics));
        let connections = server.join().unwrap().into_iter();
        let calls: Vec<Vec<_>> = connections
            .map(|commands| commands.iter().filter_map(sent).collect())
            .collect();
        assert_eq!(calls[0].len(), sent_first);
        assert_eq!(calls.last().unwrap().len(), 450 - sent_first);
        let mut calls = calls.concat();
        calls.sort();
        calls.dedup_by_key(|(member, _)| member.clone());
        assert_eq!(calls.len(), 450);
    }
}

#[test]
fn drops_values_while_the_layout_is_refused() {
    let mut redis = Redis::new();
    let metrics = redis.metrics(&redis_url(), |shared| shared);
    let layout = redis.key("layout");
    redis.run::<()>(&["SET", &layout, "2"]);
    let jobs = metrics.shared_counter("jobs_total", "Jobs", []);
    let runs = metrics.shared_counter("runs_total", "Runs", []);
    jobs.inc_by([], 1000.0);
    runs.inc([]);
    metrics.flush();
    let version = "dropped shared metrics: the store has layout version [2], which this version \
        of vennacor-metrics does not support";
    assert_eq!(reports(&metrics), [version]);

    redis.run::<()>(&["SET", &layout, "1"]);
    jobs.inc([]);
    metrics.flush();
    assert_eq!(redis.total("[]").unwrap(), "1");
    assert_eq!(reports(&metrics), [version]);
}

#[test]
fn a_total_never_becomes_infinite() {
    let mut redis = Redis::new();
    let metrics = redis.metrics(&redis_url(), |shared| shared);
    let jobs = metrics.shared_counter("jobs_total", "Jobs", []);
    let seconds = metrics.shared_histogram("seconds", "Seconds", [], &[1.0]);
    for _ in 0..2 {
        jobs.inc_by([], f64::MAX);
        seconds.observe([], f64::MAX);
    }
    assert_eq!(
        reports(&metrics),
        [
            "metric [jobs_total] cannot add a value this large",
            "metric [seconds] cannot add a value this large"
        ]
    );
    metrics.flush();
    assert_eq!(redis.total("[]").unwrap().parse(), Ok(f64::MAX));
    let hash = redis.key(":histogram:app_seconds");
    let mut fields: BTreeMap<String, String> = redis.run(&["HGETALL", &hash]);
    assert_eq!(fields.remove(SUM).unwrap().parse(), Ok(f64::MAX));
    fields.remove("__meta").unwrap();
    let count = (
        r#"{"b":"+Inf","labelValues":[]}"#.to_owned(),
        "1".to_owned(),
    );
    assert_eq!(fields, BTreeMap::from([count]));
    assert_eq!(reports(&metrics).len(), 2);
}

#[test]
fn the_last_handle_ends_the_thread() {
    let mut redis = Redis::new();
    let metrics = redis.metrics(&redis_url(), |shared| shared);
    let jobs = metrics.shared_counter("jobs_total", "Jobs", []);
    let buffer = Arc::downgrade(&metrics.guard().0);
    jobs.inc([]);
    metrics.flush();
    drop(metrics);
    jobs.inc([]);
    within(Duration::from_secs(3), || redis.total("[]").unwrap() == "2");
    jobs.inc([]);
    drop(jobs);
    assert_eq!(redis.total("[]").unwrap(), "3");
    within(TIMEOUT, || buffer.upgrade().is_none());
}

#[test]
fn the_thread_ends_when_the_last_handle_is_dropped_during_a_check() {
    for returns in [true, false] {
        let mut redis = Redis::new();
        let proxy = proxy(false);
        let metrics = redis.metrics(&proxy.url, |shared| shared);
        let jobs = metrics.shared_counter("jobs_total", "Jobs", []);
        let buffer = Arc::downgrade(&metrics.guard().0);
        let reporter = metrics.guard().0.reporter.clone();
        proxy.blocked.store(true, Ordering::SeqCst);
        jobs.inc([]);
        within(TIMEOUT, || proxy.connections.load(Ordering::SeqCst) == 1);
        jobs.inc([]);
        takes_at_most(LONGEST_WAIT, || drop((jobs, metrics)));
        assert!(buffer.upgrade().is_some());

        proxy.down.store(!returns, Ordering::SeqCst);
        proxy.blocked.store(false, Ordering::SeqCst);
        within(TIMEOUT, || buffer.upgrade().is_none());
        assert_eq!(redis.total("[]"), returns.then(|| "2".to_owned()));
        let lost = "dropped shared metrics: lost the connection to Redis: the connection broke";
        assert_eq!(reporter.seen.lock().unwrap().contains_key(lost), !returns);
    }
}

#[test]
fn the_thread_ends_while_redis_stays_silent() {
    let mut redis = Redis::new();
    let proxy = proxy(false);
    let metrics = redis.metrics(&proxy.url, |mut shared| {
        shared.timeout = Shared::new("").timeout;
        shared
    });
    let jobs = metrics.shared_counter("jobs_total", "Jobs", []);
    jobs.inc([]);
    metrics.flush();
    assert_eq!(redis.total("[]").unwrap(), "1");
    let buffer = Arc::downgrade(&metrics.guard().0);
    let reporter = metrics.guard().0.reporter.clone();
    proxy.blocked.store(true, Ordering::SeqCst);
    jobs.inc([]);
    takes_at_most(LONGEST_WAIT, || drop((jobs, metrics)));
    assert!(buffer.upgrade().is_some());
    within(Duration::from_secs(10), || buffer.upgrade().is_none());
    let seen: Vec<_> = reporter.seen.lock().unwrap().keys().cloned().collect();
    let lost = "dropped shared metrics: lost the connection to Redis: timed out";
    assert_eq!(seen, [lost]);
    proxy.blocked.store(false, Ordering::SeqCst);
}

#[test]
fn uses_the_shared_limits_and_default_labels() {
    let mut redis = Redis::new();
    let shared = Shared::new(&redis_url())
        .prefix(&redis.prefix)
        .namespace("app")
        .default_label("environment", "test")
        .max_series(2)
        .max_series_for("jobs_total", 1);
    let builder = Metrics::builder("local").default_label("host", "secret");
    let metrics = builder.strict(false).shared(shared).build().unwrap();
    let jobs = metrics.shared_counter("jobs_total", "Jobs", ["queue"]);
    let runs = metrics.shared_counter("runs_total", "Runs", ["queue"]);
    for queue in ["a", "b"] {
        jobs.inc([queue]);
        runs.inc([queue]);
        metrics.flush();
    }
    let hash = redis.key(":counter:app_jobs_total");
    let mut fields: BTreeMap<String, String> = redis.run(&["HGETALL", &hash]);
    let meta: Value = serde_json::from_str(&fields.remove("__meta").unwrap()).unwrap();
    assert_eq!(meta["labelNames"], json!(["queue", "environment"]));
    let expected = (r#"["a","test"]"#.to_owned(), "1".to_owned());
    assert_eq!(fields, BTreeMap::from([expected]));
    let hash = redis.key(":counter:app_runs_total");
    assert_eq!(redis.run::<u64>(&["HLEN", &hash]), 3);
    let full =
        "dropped a new series of metric [app_jobs_total]: it has reached its limit of 1 series";
    assert_eq!(reports(&metrics), [full]);
}

fn with_floats(value: Value) -> Value {
    match value {
        Value::Number(number) => json!(number.as_f64().unwrap()),
        Value::Array(list) => list.into_iter().map(with_floats).collect(),
        Value::Object(map) => map
            .into_iter()
            .map(|(name, value)| (name, with_floats(value)))
            .collect(),
        other => other,
    }
}

fn database(connection: &mut Connection) -> Value {
    let mut run = |command: &[&str]| -> redis::Value {
        let mut cmd = redis::cmd(command[0]);
        cmd.arg(&command[1..]).query(connection).unwrap()
    };
    let keys: Vec<String> = redis::from_redis_value(run(&["KEYS", "*"])).unwrap();
    let mut contents = serde_json::Map::new();
    for key in keys {
        let kind: String = redis::from_redis_value(run(&["TYPE", &key])).unwrap();
        let content = match kind.as_str() {
            "string" => {
                json!(redis::from_redis_value::<String>(run(&["GET", &key])).unwrap())
            }
            "set" => {
                let members = run(&["SMEMBERS", &key]);
                let mut members: Vec<String> = redis::from_redis_value(members).unwrap();
                members.sort();
                json!(members)
            }
            "zset" => {
                let scores = run(&["ZRANGE", &key, "0", "-1", "WITHSCORES"]);
                json!(redis::from_redis_value::<HashMap<String, f64>>(scores).unwrap())
            }
            "hash" => {
                let fields = run(&["HGETALL", &key]);
                let fields: HashMap<String, String> = redis::from_redis_value(fields).unwrap();
                let mut fields = json!(fields);
                if let Some(meta) = fields.get_mut("__meta") {
                    *meta = serde_json::from_str(meta.as_str().unwrap()).unwrap();
                }
                fields
            }
            other => panic!("unexpected type {other}"),
        };
        contents.insert(key, content);
    }
    with_floats(contents.into())
}

fn play<const N: usize>(
    metrics: &Metrics,
    definition: &Value,
    step: &Value,
    labels: [&str; N],
    values: [&str; N],
) {
    let text = |name: &str| definition[name].as_str().unwrap();
    let (name, help) = (text("name"), text("help"));
    let value = step["value"].as_f64();
    if text("op") == "counter" {
        let counter = metrics.shared_counter(name, help, labels);
        if let Some(value) = value {
            assert_eq!(step["op"], "inc");
            counter.inc_by(values, value);
        }
    } else {
        assert_eq!(text("op"), "histogram");
        let buckets = definition["buckets"].as_array().unwrap().iter();
        let buckets: Vec<_> = buckets.map(|bound| bound.as_f64().unwrap()).collect();
        let histogram = metrics.shared_histogram(name, help, labels, &buckets);
        if let Some(value) = value {
            assert_eq!(step["op"], "observe");
            histogram.observe(values, value);
        }
    }
}

fn on_database_15(url: &str) -> String {
    let start = url.find("://").unwrap() + 3;
    let end = url[start..].find(['/', '?', '#']);
    format!("{}/15", &url[..end.map_or(url.len(), |end| start + end)])
}

#[test]
fn the_layout_cases_never_use_another_database() {
    for rest in [
        "",
        "/",
        "/3",
        "?protocol=resp3",
        "#local",
        "/3?protocol=resp3",
    ] {
        let url = on_database_15(&format!("redis://user:secret@localhost:6379{rest}"));
        assert_eq!(url, "redis://user:secret@localhost:6379/15");
        let client = client(&url).unwrap();
        assert_eq!(client.get_connection_info().redis_settings().db(), 15);
    }
}

#[test]
fn writes_what_the_layout_cases_say() {
    let refusals: HashMap<(&str, usize), &str> = HashMap::from([
        (("conflict_in_process", 1), "is already defined differently"),
        (
            ("conflict_across_writers", 3),
            "differs from the stored definition",
        ),
        (
            ("conflict_across_writers", 7),
            "differs from the stored definition",
        ),
        (("series_limit", 3), "has reached its limit of 2 series"),
        (("unknown_layout", 1), "the store has layout version [2]"),
    ]);
    let cases = include_str!("../../tests/fixtures/layout/writes.json");
    let cases: Vec<Value> = serde_json::from_str(cases).unwrap();
    let _alone = Redis::new();
    let url = on_database_15(&redis_url());
    let client = client(&url).unwrap();
    assert_eq!(client.get_connection_info().redis_settings().db(), 15);
    let mut connection = client.get_connection_with_timeout(TIMEOUT).unwrap();
    let mut played = 0;
    let mut refused = 0;

    for case in &cases {
        let name = case["name"].as_str().unwrap();
        redis::cmd("FLUSHDB").exec(&mut connection).unwrap();
        for command in case["before"].as_array().unwrap() {
            let parts = command.as_array().unwrap().iter();
            let parts: Vec<_> = parts.map(|part| part.as_str().unwrap()).collect();
            let mut command = redis::cmd(parts[0]);
            command.arg(&parts[1..]).exec(&mut connection).unwrap();
        }

        let build = || {
            let settings = &case["settings"];
            let limit = settings["max_series"].as_u64().unwrap();
            let mut shared = Shared::new(&url)
                .namespace(settings["namespace"].as_str().unwrap())
                .prefix(settings["prefix"].as_str().unwrap())
                .max_series(limit.try_into().unwrap());
            for (name, value) in settings["default_labels"].as_object().unwrap() {
                shared = shared.default_label(name, value.as_str().unwrap());
            }
            shared.now = case["now"].as_u64();
            shared.timeout = TIMEOUT;
            let builder = Metrics::builder("local").strict(false);
            builder.shared(shared).build().unwrap()
        };
        let mut writers: HashMap<u64, Metrics> = HashMap::new();
        let mut definitions: HashMap<(u64, &str), &Value> = HashMap::new();

        for (index, step) in case["steps"].as_array().unwrap().iter().enumerate() {
            let writer = step["writer"].as_u64().unwrap();
            let metrics = writers.entry(writer).or_insert_with(build);
            let first = *definitions
                .entry((writer, step["name"].as_str().unwrap()))
                .or_insert(step);
            let definition = if step["value"].is_null() { step } else { first };
            let seen = &metrics.guard().0.reporter.seen;
            seen.lock().unwrap().clear();
            let before = database(&mut connection);

            let labels = definition["labels"].as_array().unwrap();
            match &labels[..] {
                [] => play(metrics, definition, step, [], []),
                [label] => {
                    let label = label.as_str().unwrap();
                    let value = step["labels"].get(label).and_then(Value::as_str);
                    play(metrics, definition, step, [label], [value.unwrap_or("")]);
                }
                _ => panic!("{name} has a metric with more than one label"),
            }
            metrics.flush();

            let reports = reports(metrics);
            if step["refused"] == true {
                let expected = refusals[&(name, index)];
                assert_eq!(reports.len(), 1, "{name} {index}: {reports:?}");
                assert!(reports[0].contains(expected), "{name} {index}: {reports:?}");
                assert_eq!(database(&mut connection), before, "{name} {index}");
                refused += 1;
            } else {
                assert_eq!(reports, [""; 0], "{name} {index}");
            }
        }

        let mut expected = case["store"].clone();
        for content in expected.as_object_mut().unwrap().values_mut() {
            if let Some(members) = content.as_array_mut() {
                members.sort_by_key(|member| member.as_str().unwrap().to_owned());
            }
        }
        assert_eq!(database(&mut connection), with_floats(expected), "{name}");
        played += 1;
    }
    assert_eq!(played, 12);
    assert_eq!(refused, refusals.len());
}

#[test]
fn a_refused_definition_records_nothing() {
    let metrics = Metrics::builder("app").strict(false).build().unwrap();
    metrics.shared_counter("jobs_total", "Jobs", []).inc([]);
    metrics.flush();
    assert_eq!(metrics.render().unwrap(), "");
}
