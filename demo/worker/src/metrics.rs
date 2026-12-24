use std::error::Error;
use std::thread;

use tiny_http::{Header, Response, Server};
use vennacor_metrics::{CONTENT_TYPE, Counter, Gauge, Histogram, Metrics, Shared};

pub struct WorkerMetrics {
    metrics: Metrics,
    pub jobs: Counter<2>,
    pub job_seconds: Histogram<1>,
    pub busy: Gauge<0>,
    pub mail_seconds: Histogram<1>,
}

impl WorkerMetrics {
    pub fn new(redis_url: &str) -> Result<Self, vennacor_metrics::Error> {
        let metrics = Metrics::builder("")
            .process_metrics()
            .shared(
                Shared::new(redis_url)
                    .prefix("metrics:")
                    .namespace("shop")
                    .default_label("environment", "demo"),
            )
            .build()?;
        Ok(Self::define(metrics))
    }

    pub fn define(metrics: Metrics) -> Self {
        Self {
            jobs: metrics.shared_counter("jobs_total", "Jobs", ["queue", "result"]),
            job_seconds: metrics.shared_histogram(
                "job_seconds",
                "Time to do a job",
                ["queue"],
                &[0.01, 0.1, 1.0],
            ),
            busy: metrics.gauge("worker_busy", "Whether a job is running", []),
            mail_seconds: metrics.histogram(
                "worker_mail_seconds",
                "Time to send a mail",
                ["provider"],
                &[],
            ),
            metrics,
        }
    }

    pub fn serve(&self, port: u16) -> Result<(), Box<dyn Error + Send + Sync>> {
        let server = Server::http(("0.0.0.0", port))?;
        let metrics = self.metrics.clone();
        let content_type = Header::from_bytes("Content-Type", CONTENT_TYPE)
            .map_err(|()| "invalid content type")?;
        thread::spawn(move || {
            for request in server.incoming_requests() {
                let response = match metrics.render() {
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

    pub fn flush(&self) {
        self.metrics.flush();
    }
}
