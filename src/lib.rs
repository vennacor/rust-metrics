//! Prometheus metrics that never break the app that records them.
//!
//! The number of labels is part of a metric's type, so a call with the wrong number does not
//! compile:
//!
//! ```
//! use vennacor_metrics::Metrics;
//!
//! let metrics = Metrics::builder("mailer")
//!     .default_label("environment", "production")
//!     .build()?;
//!
//! let jobs = metrics.counter("jobs_total", "Jobs", ["queue"]);
//! jobs.inc(["mail"]);
//!
//! let seconds = metrics.histogram("send_seconds", "Time to send", ["provider"], &[0.1, 0.5, 1.0]);
//! let sent = seconds.time(["ses"], || "sent");
//!
//! let text = metrics.render()?;
//! assert!(text.contains("mailer_jobs_total{environment=\"production\",queue=\"mail\"} 1\n"));
//! # Ok::<(), vennacor_metrics::Error>(())
//! ```
//!
//! ```compile_fail
//! # let metrics = vennacor_metrics::Metrics::builder("mailer").build().unwrap();
//! let jobs = metrics.counter("jobs_total", "Jobs", ["queue"]);
//! jobs.inc(["mail", "done"]);
//! ```
//!
//! A mistake, such as a counter that goes down or a second definition that differs from the first,
//! panics when the library is built with debug assertions. Otherwise it is reported as a `tracing`
//! error with the target `vennacor_metrics`, at most once an hour, and the call does nothing.
//! [`Builder::strict`] overrides this.

#![forbid(unsafe_code)]

mod definition;
mod handles;
mod metrics;
mod report;

pub use handles::{Counter, Gauge, Histogram, Timer};
pub use metrics::{Builder, CONTENT_TYPE, Error, Metrics};
pub use prometheus;
