use std::sync::{Arc, Mutex, MutexGuard, PoisonError};

use crate::definition::{Definition, cut};
use crate::metrics::Metrics;

#[derive(Clone, Copy, PartialEq, Eq)]
pub(crate) enum Op {
    Increment,
    Set,
    Observe,
}

pub(crate) struct Call {
    pub(crate) op: Op,
    pub(crate) name: String,
    pub(crate) labels: Vec<(String, String)>,
    pub(crate) value: f64,
}

impl Call {
    pub(crate) fn new(op: Op, definition: &Definition, labels: &[&str], value: f64) -> Call {
        let values = labels.iter().map(|value| cut(value).to_owned());
        Call {
            op,
            name: definition.key.clone(),
            labels: definition.labels.iter().cloned().zip(values).collect(),
            value,
        }
    }
}

#[derive(Default)]
pub(crate) struct Calls(Mutex<Vec<Call>>);

impl Calls {
    pub(crate) fn add(&self, call: Call) {
        self.all().push(call);
    }

    fn all(&self) -> MutexGuard<'_, Vec<Call>> {
        self.0.lock().unwrap_or_else(PoisonError::into_inner)
    }
}

/// Remembers what a test records, from [`Metrics::fake`]. Names are given without a namespace.
pub struct Fake {
    metrics: Metrics,
    calls: Arc<Calls>,
}

impl Fake {
    pub(crate) fn new(metrics: Metrics, calls: Arc<Calls>) -> Fake {
        Fake { metrics, calls }
    }

    /// The metrics to give to the code under test.
    pub fn metrics(&self) -> &Metrics {
        &self.metrics
    }

    /// Passes if a counter or gauge was increased by more than zero.
    #[track_caller]
    pub fn assert_incremented(&self, name: &str, labels: &[(&str, &str)]) {
        let increases = self.increases(name, labels);
        assert!(!increases.is_empty(), "metric [{name}] was not incremented");
    }

    /// Passes if the increases add up to `by`. Decreases are not subtracted.
    #[track_caller]
    pub fn assert_incremented_by(&self, name: &str, labels: &[(&str, &str)], by: f64) {
        let increases = self.increases(name, labels);
        assert!(!increases.is_empty(), "metric [{name}] was not incremented");
        assert!(
            close(increases.iter().sum(), by),
            "metric [{name}] was not incremented by the expected amount"
        );
    }

    /// Passes if the last `set` of a gauge was to `value`.
    #[track_caller]
    pub fn assert_set(&self, name: &str, labels: &[(&str, &str)], value: f64) {
        let Some(&last) = self.matching(Op::Set, name, labels).last() else {
            panic!("metric [{name}] was never set");
        };
        assert!(
            close(last, value),
            "metric [{name}] was not last set to the expected value"
        );
    }

    /// Passes if a histogram observed a value.
    #[track_caller]
    pub fn assert_observed(&self, name: &str, labels: &[(&str, &str)]) {
        let observed = self.matching(Op::Observe, name, labels);
        assert!(!observed.is_empty(), "metric [{name}] was never observed");
    }

    /// Passes if a histogram observed exactly `times` values.
    #[track_caller]
    pub fn assert_observed_times(&self, name: &str, labels: &[(&str, &str)], times: usize) {
        let observed = self.matching(Op::Observe, name, labels);
        assert!(
            observed.len() == times,
            "metric [{name}] was not observed {times} time(s)"
        );
    }

    /// Passes if nothing was recorded. Defining a metric records nothing.
    #[track_caller]
    pub fn assert_nothing_recorded(&self) {
        let first = self.calls.all().first().map(|call| call.name.clone());
        if let Some(name) = first {
            panic!("metric [{name}] was recorded");
        }
    }

    #[track_caller]
    fn increases(&self, name: &str, labels: &[(&str, &str)]) -> Vec<f64> {
        let mut values = self.matching(Op::Increment, name, labels);
        values.retain(|&value| value > 0.0);
        values
    }

    #[track_caller]
    fn matching(&self, op: Op, name: &str, labels: &[(&str, &str)]) -> Vec<f64> {
        let Some(known) = self.metrics.label_names(name) else {
            panic!("metric [{name}] is not defined");
        };
        for (label, _) in labels {
            assert!(
                known.iter().any(|known| known == label),
                "metric [{name}] has no label [{label}]"
            );
        }
        let has = |call: &Call, label: &str, value: &str| {
            let value = cut(value);
            call.labels.iter().any(|(l, v)| l == label && v == value)
        };
        self.calls
            .all()
            .iter()
            .filter(|call| call.op == op && call.name == name)
            .filter(|call| labels.iter().all(|&(l, v)| has(call, l, v)))
            .map(|call| call.value)
            .collect()
    }
}

fn close(found: f64, expected: f64) -> bool {
    (found - expected).abs() <= 1e-9
}
