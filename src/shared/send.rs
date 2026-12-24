use std::sync::Arc;
use std::time::Duration;

use redis::{Client, Connection, ErrorKind, Pipeline, RedisError, Script};
use redis::{ServerError, Value};

use super::{SharedMetric, text};
use crate::definition::cut;

const SCRIPT: &str = r"
local layout = redis.pcall('GET', KEYS[4])
if type(layout) == 'table' then return {-3, layout.err} end
if layout and layout ~= '1' then return {-2, layout} end

for i, expected in ipairs({'hash', 'set', 'zset'}) do
    local found = redis.call('TYPE', KEYS[i]).ok
    if found ~= 'none' and found ~= expected then
        return redis.error_reply('ERR a key that must be a ' .. expected .. ' is a ' .. found)
    end
end

local stored = redis.call('HGET', KEYS[1], '__meta')
if stored and stored ~= ARGV[4] then
    local ok, old = pcall(cjson.decode, stored)
    if not ok or type(old) ~= 'table' then return -1 end
    local new = cjson.decode(ARGV[4])
    for _, member in ipairs({'labelNames', 'buckets'}) do
        local a, b = type(old[member]) == 'table' and old[member] or {}, new[member] or {}
        if #a ~= #b then return -1 end
        for i = 1, #a do if a[i] ~= b[i] then return -1 end end
    end
end

local limit = tonumber(ARGV[1])
if limit > 0 and not redis.call('ZSCORE', KEYS[3], ARGV[3])
    and redis.call('ZCARD', KEYS[3]) >= limit then return 0 end

local fields, old = {}, {}
for i = 5, #ARGV, 2 do fields[#fields + 1] = ARGV[i] end
for i, field in ipairs(fields) do
    old[i] = redis.call('HGET', KEYS[1], field)
    local command = i == 1 and 'HINCRBYFLOAT' or 'HINCRBY'
    local reply = redis.pcall(command, KEYS[1], field, ARGV[4 + 2 * i])
    if type(reply) == 'table' and reply.err then
        for j = 1, i - 1 do
            if old[j] then
                redis.call('HSET', KEYS[1], fields[j], old[j])
            else
                redis.call('HDEL', KEYS[1], fields[j])
            end
        end
        return redis.error_reply(reply.err)
    end
end

redis.call('ZADD', KEYS[3], ARGV[2], ARGV[3])
redis.call('HSETNX', KEYS[1], '__meta', ARGV[4])
redis.call('SADD', KEYS[2], KEYS[1])
redis.call('SETNX', KEYS[4], '1')
return 1
";

pub(super) enum Totals {
    Counter(f64),
    Histogram { buckets: Vec<u64>, sum: f64 },
}

pub(super) struct Entry {
    pub(super) metric: Arc<SharedMetric>,
    pub(super) member: String,
    pub(super) totals: Totals,
}

#[derive(Debug, PartialEq)]
pub(super) enum Outcome {
    Stored,
    Limit,
    Differs,
    Layout(String),
    Failed(String),
}

pub(super) struct Sender {
    client: Client,
    timeout: Duration,
    script: Script,
    connection: Option<Connection>,
}

impl Sender {
    pub(super) fn new(client: Client, timeout: Duration) -> Self {
        Self {
            client,
            timeout,
            script: Script::new(SCRIPT),
            connection: None,
        }
    }

    pub(super) fn send(
        &mut self,
        mut connection: Connection,
        entries: &[Entry],
        unix: u64,
    ) -> Result<Vec<Outcome>, String> {
        let mut pipeline = Pipeline::with_capacity(entries.len());
        for entry in entries {
            self.add(&mut pipeline, entry, unix);
        }

        connection
            .send_packed_command(&pipeline.get_packed_pipeline())
            .map_err(lost)?;
        let outcomes = entries
            .iter()
            .map(|_| outcome(connection.recv_response().map_err(lost)?))
            .collect::<Result<_, _>>()?;
        self.connection = Some(connection);
        Ok(outcomes)
    }

    pub(super) fn ready(&mut self) -> Result<Connection, String> {
        // The server may have closed an idle connection, so it is tried before values are sent.
        let kept = self.connection.take().and_then(|mut connection| {
            let reply = self.load(&mut connection).ok()?;
            Some((connection, reply))
        });
        let (connection, reply) = match kept {
            Some(kept) => kept,
            None => {
                let mut connection = self
                    .connect()
                    .map_err(|error| format!("could not connect to Redis: {}", reason(&error)))?;
                let reply = self.load(&mut connection).map_err(lost)?;
                (connection, reply)
            }
        };
        match reply {
            Value::ServerError(error) => Err(refusal(&error)),
            _ => Ok(connection),
        }
    }

    fn load(&self, connection: &mut Connection) -> Result<Value, RedisError> {
        let mut pipeline = Pipeline::new();
        pipeline.load_script(&self.script);
        connection.send_packed_command(&pipeline.get_packed_pipeline())?;
        connection.recv_response()
    }

    fn connect(&self) -> Result<Connection, RedisError> {
        let connection = self.client.get_connection_with_timeout(self.timeout)?;
        connection.set_read_timeout(Some(self.timeout))?;
        connection.set_write_timeout(Some(self.timeout))?;
        Ok(connection)
    }

    fn add(&self, pipeline: &mut Pipeline, entry: &Entry, unix: u64) {
        let Entry {
            metric,
            member,
            totals,
        } = entry;
        let mut call = self.script.prepare_invoke();
        call.key(&metric.keys)
            .arg(metric.limit)
            .arg(unix)
            .arg(member)
            .arg(&metric.meta);
        match totals {
            Totals::Counter(value) => {
                call.arg(member).arg(text::number(*value));
            }
            Totals::Histogram { buckets, sum } => {
                call.arg(format!(r#"{{"b":"sum","labelValues":{member}}}"#))
                    .arg(text::number(*sum));
                for (start, count) in metric.buckets.iter().zip(buckets) {
                    if *count > 0 {
                        call.arg(format!("{start}{member}}}")).arg(*count);
                    }
                }
            }
        }
        pipeline.invoke_script(&call);
    }
}

fn outcome(reply: Value) -> Result<Outcome, String> {
    match reply {
        Value::Int(1) => Ok(Outcome::Stored),
        Value::Int(0) => Ok(Outcome::Limit),
        Value::Int(-1) => Ok(Outcome::Differs),
        Value::ServerError(error) => Ok(Outcome::Failed(refusal(&error))),
        Value::Array(parts) => match &parts[..] {
            [Value::Int(-2), Value::BulkString(found)] => Ok(Outcome::Layout(format!(
                "the store has layout version [{}], which this version of vennacor-metrics does \
                 not support",
                cut(&String::from_utf8_lossy(found))
            ))),
            [Value::Int(-3), Value::BulkString(error)] => Ok(Outcome::Layout(format!(
                "could not read the layout version: {}",
                answer(&String::from_utf8_lossy(error))
            ))),
            _ => Err("Redis sent an unexpected answer".to_owned()),
        },
        _ => Err("Redis sent an unexpected answer".to_owned()),
    }
}

fn refusal(error: &ServerError) -> String {
    answer(&format!(
        "{} {}",
        error.code(),
        error.details().unwrap_or_default()
    ))
}

fn answer(error: &str) -> String {
    // Redis names the user it refuses, and repeats the arguments of a command it does not know.
    let error = error.split(", with args").next().unwrap_or_default();
    let shown = if error.contains("permission") || error.contains("The user executing") {
        "the user has no permission for a command or key"
    } else if error.starts_with("ERR ") {
        error
    } else {
        error.split(' ').next().unwrap_or_default()
    };
    format!("Redis answered: {}", shown.trim_end())
}

fn lost(error: RedisError) -> String {
    format!("lost the connection to Redis: {}", reason(&error))
}

fn reason(error: &RedisError) -> String {
    if error.is_timeout() {
        "timed out".to_owned()
    } else if error.is_connection_refusal() {
        "connection refused".to_owned()
    } else if error.kind() == ErrorKind::Io {
        "the connection broke".to_owned()
    } else {
        match error.code() {
            Some(code) => format!("{} ({code})", error.category()),
            None => error.category().to_owned(),
        }
    }
}
