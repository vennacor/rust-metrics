#![doc = include_str!("../README.md")]
#![forbid(unsafe_code)]

mod definition;
mod fake;
mod handles;
mod metrics;
mod report;
#[cfg(feature = "redis")]
mod shared;

pub use fake::Fake;
pub use handles::{Counter, Gauge, Histogram, Timer};
pub use metrics::{Builder, CONTENT_TYPE, Error, Metrics};
pub use prometheus;
#[cfg(feature = "redis")]
pub use shared::Shared;
