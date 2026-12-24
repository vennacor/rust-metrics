mod buffer;
mod send;
#[cfg(test)]
mod tests;
mod text;

use std::collections::HashMap;
use std::time::Duration;

use redis::{Client, IntoConnectionInfo};

pub(crate) use self::buffer::{Guard, SharedInstrument};
use self::text::{labels, number, string};
use crate::definition::{Definition, Kind, check_default_labels, cut, is_metric_name};

const INVALID_ADDRESS: &str = "the Redis address is not valid";

/// Settings for counters and histograms that several apps add up in one Redis store.
#[must_use]
pub struct Shared {
    url: String,
    prefix: String,
    namespace: Option<String>,
    defaults: Vec<(String, String)>,
    limit: usize,
    limits: HashMap<String, usize>,
    now: Option<u64>,
    timeout: Duration,
    pause: Duration,
}

impl Shared {
    /// Starts the settings for the unencrypted Redis at an address like `redis://127.0.0.1:6379`.
    pub fn new(url: &str) -> Self {
        Self {
            url: url.to_owned(),
            prefix: "metrics:".to_owned(),
            namespace: None,
            defaults: Vec::new(),
            limit: 1000,
            limits: HashMap::new(),
            now: None,
            timeout: Duration::from_millis(100),
            pause: Duration::from_secs(30),
        }
    }

    /// Sets the text that every Redis key starts with. The default is `metrics:`.
    pub fn prefix(mut self, prefix: &str) -> Self {
        prefix.clone_into(&mut self.prefix);
        self
    }

    /// Sets the namespace of every shared metric. It must be set, but may be empty.
    pub fn namespace(mut self, namespace: &str) -> Self {
        self.namespace = Some(namespace.to_owned());
        self
    }

    /// Adds a label that has the same value on every shared metric.
    pub fn default_label(mut self, name: &str, value: &str) -> Self {
        self.defaults.push((name.to_owned(), cut(value).to_owned()));
        self
    }

    /// Sets how many series each metric may have in the store. The default is 1000; 0 is no limit.
    pub fn max_series(mut self, limit: usize) -> Self {
        self.limit = limit;
        self
    }

    /// Sets the series limit of one metric, given by its name without the namespace.
    pub fn max_series_for(mut self, name: &str, limit: usize) -> Self {
        self.limits.insert(name.to_owned(), limit);
        self
    }

    pub(crate) fn check(self) -> Result<Store, String> {
        let namespace = self.namespace.ok_or("the shared namespace is not set")?;
        if !namespace.is_empty() && !is_metric_name(&namespace) {
            return Err(format!("invalid shared namespace [{namespace}]"));
        }
        check_default_labels(&self.defaults, "shared default label")?;
        Ok(Store {
            client: client(&self.url)?,
            prefix: self.prefix,
            namespace,
            defaults: self.defaults,
            limit: self.limit,
            limits: self.limits,
            now: self.now,
            timeout: self.timeout,
            pause: self.pause,
        })
    }
}

pub(crate) struct Store {
    client: Client,
    prefix: String,
    pub(crate) namespace: String,
    pub(crate) defaults: Vec<(String, String)>,
    limit: usize,
    limits: HashMap<String, usize>,
    now: Option<u64>,
    timeout: Duration,
    pause: Duration,
}

fn client(url: &str) -> Result<Client, String> {
    let url = redis::parse_redis_url(url).ok_or(INVALID_ADDRESS)?;
    if matches!(url.scheme(), "rediss" | "valkeys") {
        return Err("encrypted Redis connections (rediss://) are not supported".to_owned());
    }
    let info = url.into_connection_info().map_err(|_| INVALID_ADDRESS)?;
    // Connecting waits for every setup reply, even after one timed out, so ask only what is needed.
    let settings = info.redis_settings().clone().set_skip_set_lib_name();
    Client::open(info.set_redis_settings(settings)).map_err(|_| INVALID_ADDRESS.to_owned())
}

struct SharedMetric {
    name: String,
    keys: [String; 4],
    meta: String,
    limit: usize,
    buckets: Vec<String>,
}

impl SharedMetric {
    fn new(definition: &Definition, prefix: &str, limit: usize) -> Self {
        let kind = match definition.kind {
            Kind::Counter => "counter",
            Kind::Gauge => "gauge",
            Kind::Histogram => "histogram",
        };
        let name = &definition.name;
        let prefix = hash_tag(prefix);
        let help = definition.help.replace('\\', "\\\\").replace('\n', "\\n");
        let defaults = definition.defaults.iter().map(|(name, _)| name);
        let label_names = definition.labels.iter().chain(defaults);
        let mut bounds: Vec<_> = definition.buckets.iter().copied().map(number).collect();

        let mut meta = format!(
            r#"{{"name":{},"help":{},"type":"{kind}","labelNames":{}"#,
            string(name),
            string(&help),
            labels(label_names.map(String::as_str)),
        );
        if definition.kind == Kind::Histogram {
            meta.push_str(&format!(r#","buckets":[{}]"#, bounds.join(",")));
        }
        meta.push('}');

        bounds.push(r#""+Inf""#.to_owned());
        Self {
            name: name.clone(),
            keys: [
                format!("{prefix}:{kind}:{name}"),
                format!("{prefix}{kind}_METRIC_KEYS"),
                format!("{prefix}series:{name}"),
                format!("{prefix}layout"),
            ],
            meta,
            limit,
            buckets: bounds
                .iter()
                .map(|bound| format!(r#"{{"b":{bound},"labelValues":"#))
                .collect(),
        }
    }
}

fn hash_tag(prefix: &str) -> String {
    let name = prefix.replace(['{', '}'], "");
    let name = if name.is_empty() { "metrics" } else { &name };
    format!("{{{name}}}")
}
