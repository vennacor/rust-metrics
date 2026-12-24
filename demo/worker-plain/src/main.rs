mod metrics;

use std::env;
use std::error::Error;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::mpsc;
use std::thread;
use std::time::{Duration, Instant};

use redis::{Client, Connection, RedisResult};
use serde_json::Value;
use signal_hook::consts::{SIGINT, SIGTERM};

use crate::metrics::WorkerMetrics;

struct Job {
    id: u64,
    fail: bool,
}

impl Job {
    fn parse(text: &str) -> Option<Job> {
        let value: Value = serde_json::from_str(text).ok()?;
        Some(Job {
            id: value["id"].as_u64()?,
            fail: value["fail"].as_bool()?,
        })
    }
}

fn handle(job: &Job, metrics: &WorkerMetrics) {
    let started = Instant::now();
    metrics.busy.set(1.0);

    let sending = Instant::now();
    thread::sleep(Duration::from_millis(5));
    let sent_in = sending.elapsed();
    let result = if job.fail {
        eprintln!("could not send the mail of order {}", job.id);
        "failed"
    } else {
        "done"
    };

    metrics.count_job("mail", result);
    metrics.observe_job("mail", started.elapsed().as_secs_f64());
    metrics
        .mail_seconds
        .with_label_values(&["ses"])
        .observe(sent_in.as_secs_f64());
    metrics.busy.set(0.0);
}

fn connect(client: &Client) -> Result<Connection, Box<dyn Error + Send + Sync>> {
    let timeout = Duration::from_secs(1);
    let client = client.clone();
    let (sender, receiver) = mpsc::channel();
    // The name lookup ignores the connection timeout and would hold up a shutdown.
    thread::spawn(move || drop(sender.send(client.get_connection_with_timeout(timeout))));
    let connection = receiver.recv_timeout(timeout)??;
    connection.set_read_timeout(Some(timeout))?;
    Ok(connection)
}

fn next_job(connection: &mut Connection) -> RedisResult<Option<String>> {
    let popped: Option<(String, String)> =
        redis::cmd("BLPOP").arg("jobs").arg(0.2).query(connection)?;
    Ok(popped.map(|(_, job)| job))
}

fn work(client: &Client, metrics: &WorkerMetrics, stop: &AtomicBool) {
    let mut connection = None;
    while !stop.load(Ordering::Relaxed) {
        let popped = match &mut connection {
            Some(open) => next_job(open).map_err(Into::into),
            None => connect(client).and_then(|open| Ok(next_job(connection.insert(open))?)),
        };
        match popped {
            Ok(Some(text)) => match Job::parse(&text) {
                Some(job) => handle(&job, metrics),
                None => eprintln!("skipped a job that is not valid"),
            },
            Ok(None) => {}
            Err(error) => {
                eprintln!("Redis failed, trying again: {error}");
                connection = None;
                thread::sleep(Duration::from_millis(500));
            }
        }
    }
}

fn main() -> Result<(), Box<dyn Error + Send + Sync>> {
    let url = env::var("REDIS_URL").unwrap_or_else(|_| "redis://127.0.0.1:6379/0".to_owned());
    let client = Client::open(url.as_str())?;
    let metrics = Arc::new(WorkerMetrics::new(client.clone())?);
    metrics.send_every_second();
    metrics.serve(9100)?;

    let stop = Arc::new(AtomicBool::new(false));
    signal_hook::flag::register(SIGTERM, stop.clone())?;
    signal_hook::flag::register(SIGINT, stop.clone())?;

    // A signal goes to the main thread, so it cannot interrupt a BLPOP reply and lose the job.
    thread::scope(|scope| {
        scope.spawn(|| work(&client, &metrics, &stop));
    });

    metrics.flush();
    Ok(())
}

#[cfg(test)]
mod tests {
    use std::collections::HashMap;

    use super::*;

    #[test]
    fn a_job_is_counted_by_its_result() {
        for (fail, result) in [(false, "done"), (true, "failed")] {
            let client = Client::open("redis://127.0.0.1/").unwrap();
            let metrics = WorkerMetrics::new(client).unwrap();

            handle(&Job { id: 1, fail }, &metrics);

            let totals = metrics.totals.lock().unwrap();
            let labels = ("mail".to_owned(), result.to_owned());
            assert_eq!(totals.jobs, HashMap::from([(labels, 1)]));
            assert_eq!(totals.job_seconds["mail"].buckets.iter().sum::<u64>(), 1);
            let mails = metrics.mail_seconds.with_label_values(&["ses"]);
            assert_eq!(mails.get_sample_count(), 1);
            assert_eq!(metrics.busy.get(), 0.0);
        }
    }
}
