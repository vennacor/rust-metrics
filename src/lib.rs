#![doc = include_str!("../README.md")]
#![forbid(unsafe_code)]

mod definition;
mod fake;
mod handles;
mod metrics;
mod report;

pub use fake::Fake;
pub use handles::{Counter, Gauge, Histogram, Timer};
pub use metrics::{Builder, CONTENT_TYPE, Error, Metrics};
pub use prometheus;
