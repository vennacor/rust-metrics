use std::collections::HashMap;
use std::error::Error;
use std::mem;
use std::sync::{Arc, Mutex};
use std::thread;
use std::time::{Duration, SystemTime};

use prometheus::{Gauge, HistogramVec, TEXT_FORMAT, TextEncoder};
use prometheus::{register_gauge, register_histogram_vec};
use redis::{Client, Connection, ConnectionLike, Pipeline};
use serde_json::json;
use tiny_http::{Header, Response, Server};

use crate::connect;

const ENVIRONMENT: &str = "demo";
const JOB_SECONDS_BUCKETS: [f64; 3] = [0.01, 0.1, 1.0];

#[derive(Default)]
pub struct Seconds {
    pub buckets: [u64; JOB_SECONDS_BUCKETS.len() + 1],
    pub sum: f64,
}

#[derive(Default)]
pub struct Totals {
    pub jobs: HashMap<(String, String), u64>,
    pub job_seconds: HashMap<String, Seconds>,
}

impl Totals {
    fn is_empty(&self) -> bool {
        self.jobs.is_empty() && self.job_seconds.is_empty()
    }

    fn pipeline(&self, unix: u64) -> Pipeline {
        let mut pipeline = redis::pipe();
        pipeline.atomic().set_nx("{metrics:}layout", 1);

        for ((queue, result), count) in &self.jobs {
            let labels = json!([queue, result, ENVIRONMENT]).to_string();
            let meta = json!({
                "name": "shop_jobs_total",
                "help": "Jobs",
                "type": "counter",
                "labelNames": ["queue", "result", "environment"],
            });
            let key = "{metrics:}:counter:shop_jobs_total";
            pipeline
                .hset_nx(key, "__meta", meta.to_string())
                .sadd("{metrics:}counter_METRIC_KEYS", key)
                .zadd("{metrics:}series:shop_jobs_total", &labels, unix)
                .hincr(key, &labels, *count);
        }

        for (queue, seconds) in &self.job_seconds {
            let labels = json!([queue, ENVIRONMENT]).to_string();
            let meta = json!({
                "name": "shop_job_seconds",
                "help": "Time to do a job",
                "type": "histogram",
                "labelNames": ["queue", "environment"],
                "buckets": JOB_SECONDS_BUCKETS,
            });
            let key = "{metrics:}:histogram:shop_job_seconds";
            let field = |bound: &str| format!(r#"{{"b":{bound},"labelValues":{labels}}}"#);
            pipeline
                .hset_nx(key, "__meta", meta.to_string())
                .sadd("{metrics:}histogram_METRIC_KEYS", key)
                .zadd("{metrics:}series:shop_job_seconds", &labels, unix)
                .hincr(key, field(r#""sum""#), seconds.sum);
            let bounds = JOB_SECONDS_BUCKETS.iter().map(f64::to_string);
            let bounds = bounds.chain([r#""+Inf""#.to_owned()]);
            for (bound, count) in bounds.zip(seconds.buckets) {
                if count > 0 {
                    pipeline.hincr(key, field(&bound), count);
                }
            }
        }
        pipeline
    }
}

pub struct WorkerMetrics {
    client: Client,
    connection: Mutex<Option<Connection>>,
    pub totals: Mutex<Totals>,
    pub busy: Gauge,
    pub mail_seconds: HistogramVec,
}

impl WorkerMetrics {
    pub fn new(client: Client) -> prometheus::Result<Self> {
        Ok(Self {
            client,
            connection: Mutex::default(),
            totals: Mutex::default(),
            busy: register_gauge!("worker_busy", "Whether a job is running")?,
            mail_seconds: register_histogram_vec!(
                "worker_mail_seconds",
                "Time to send a mail",
                &["provider"]
            )?,
        })
    }

    pub fn count_job(&self, queue: &str, result: &str) {
        let mut totals = self.totals.lock().unwrap();
        let labels = (queue.to_owned(), result.to_owned());
        *totals.jobs.entry(labels).or_default() += 1;
    }

    pub fn observe_job(&self, queue: &str, seconds: f64) {
        let bucket = JOB_SECONDS_BUCKETS.partition_point(|bound| *bound < seconds);
        let mut totals = self.totals.lock().unwrap();
        let series = totals.job_seconds.entry(queue.to_owned()).or_default();
        series.buckets[bucket] += 1;
        series.sum += seconds;
    }

    pub fn send_every_second(self: &Arc<Self>) {
        let metrics = self.clone();
        thread::spawn(move || {
            loop {
                thread::sleep(Duration::from_secs(1));
                metrics.flush();
            }
        });
    }

    pub fn flush(&self) {
        if let Err(error) = self.send() {
            eprintln!("could not send the shared metrics: {error}");
        }
    }

    fn send(&self) -> Result<(), Box<dyn Error + Send + Sync>> {
        let mut kept = self.connection.lock().unwrap();
        if self.totals.lock().unwrap().is_empty() {
            return Ok(());
        }
        let open = kept.take();
        let open = open.and_then(|mut open| open.check_connection().then_some(open));
        let mut connection = open.map_or_else(|| connect(&self.client), Ok)?;
        let unix = SystemTime::now().duration_since(SystemTime::UNIX_EPOCH)?;
        let totals = mem::take(&mut *self.totals.lock().unwrap());
        totals.pipeline(unix.as_secs()).exec(&mut connection)?;
        *kept = Some(connection);
        Ok(())
    }
}

pub fn serve(port: u16) -> Result<(), Box<dyn Error + Send + Sync>> {
    let server = Server::http(("0.0.0.0", port))?;
    let content_type =
        Header::from_bytes("Content-Type", TEXT_FORMAT).map_err(|()| "invalid content type")?;
    thread::spawn(move || {
        for request in server.incoming_requests() {
            let response = match TextEncoder::new().encode_to_string(&prometheus::gather()) {
                Ok(text) => Response::from_string(text).with_header(content_type.clone()),
                Err(error) => Response::from_string(error.to_string()).with_status_code(500),
            };
            if let Err(error) = request.respond(response) {
                eprintln!("could not answer a scrape: {error}");
            }
        }
    });
    Ok(())
}
