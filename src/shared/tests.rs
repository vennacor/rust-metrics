use std::collections::BTreeMap;
use std::hash::{BuildHasher, RandomState};
use std::io::{BufRead, BufReader, Write};
use std::net::TcpListener;
use std::sync::{Arc, Mutex, MutexGuard, PoisonError};
use std::thread::{self, JoinHandle};
use std::time::{Duration, Instant};

use redis::{Connection, ConnectionAddr, FromRedisValue};
use serde_json::{Value, json};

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
        self.sender.send(entries, NOW)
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
    let store = metrics.store().unwrap();
    assert_eq!(store.prefix, "metrics:");
    assert_eq!(store.limit, 1000);

    let shared = Shared::new("redis://127.0.0.1:7000/3")
        .namespace("jobs")
        .prefix("other:")
        .default_label("environment", &"é".repeat(201))
        .max_series(5)
        .max_series_for("runs_total", 0);
    let metrics = Metrics::builder("app").shared(shared).build().unwrap();
    let store = metrics.store().unwrap();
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
    assert_eq!(redis.send(&entries).unwrap_err(), expected);
    assert_eq!(redis.dump(), before);

    redis.run::<()>(&["DEL", &layout]);
    redis.run::<()>(&["HSET", &layout, "a", "b"]);
    let before = redis.dump();
    assert_eq!(
        redis.send(&entries).unwrap_err(),
        "could not read the layout version: Redis answered: WRONGTYPE"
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
    let result = Sender::new(client, TIMEOUT).send(&entries, NOW);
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
fn drops_the_batch_when_the_layout_or_script_is_refused() {
    let mut redis = Redis::new();
    assert_eq!(
        send_restricted(&mut redis, &["-get"]),
        Err(format!("could not read the layout version: {REFUSED}"))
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
        let (mut stream, _) = listener.accept().unwrap();
        let mut reader = BufReader::new(stream.try_clone().unwrap());
        let mut commands = Vec::new();
        while let Some(command) = read_command(&mut reader) {
            if let Some(answer) = answer(commands.len(), &command) {
                stream.write_all(answer.as_bytes()).unwrap();
            }
            commands.push(command);
        }
        commands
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
    let outcomes = sender.send(&some_entries(4), NOW).unwrap();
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
    let message = sender.send(&some_entries(1), NOW).unwrap_err();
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
        let message = sender.send(&some_entries(200), NOW).unwrap_err();
        assert!(start.elapsed() < 2 * timeout, "{:?}", start.elapsed());
        assert_eq!(message, "lost the connection to Redis: timed out");
        server.join().unwrap();
    }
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
        let message = Sender::new(client, timeout)
            .send(&some_entries(1), NOW)
            .unwrap_err();
        assert_eq!(message, format!("could not connect to Redis: {expected}"));
    }
    server.join().unwrap();
}
