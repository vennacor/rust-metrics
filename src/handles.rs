use std::collections::HashMap;
use std::fmt;
use std::sync::{Arc, PoisonError, RwLock};
use std::time::Instant;

use prometheus::HistogramOpts;
use prometheus::core::{Collector, Desc, Metric};
use prometheus::proto::{MetricFamily, MetricType};

use crate::definition::{Definition, Kind, cut};
use crate::fake::{Call, Calls, Op};
use crate::report::Reporter;
#[cfg(feature = "redis")]
use crate::shared::SharedInstrument;

pub(crate) trait Series: Metric + Clone + 'static {
    const KIND: Kind;
    const TYPE: MetricType;

    fn create(definition: &Definition, values: &[String]) -> prometheus::Result<Self>;
}

impl Series for prometheus::Counter {
    const KIND: Kind = Kind::Counter;
    const TYPE: MetricType = MetricType::COUNTER;

    fn create(definition: &Definition, values: &[String]) -> prometheus::Result<Self> {
        Self::with_opts(definition.options(values))
    }
}

impl Series for prometheus::Gauge {
    const KIND: Kind = Kind::Gauge;
    const TYPE: MetricType = MetricType::GAUGE;

    fn create(definition: &Definition, values: &[String]) -> prometheus::Result<Self> {
        Self::with_opts(definition.options(values))
    }
}

impl Series for prometheus::Histogram {
    const KIND: Kind = Kind::Histogram;
    const TYPE: MetricType = MetricType::HISTOGRAM;

    fn create(definition: &Definition, values: &[String]) -> prometheus::Result<Self> {
        let options = HistogramOpts::from(definition.options(values));
        Self::with_opts(options.buckets(definition.buckets.clone()))
    }
}

pub(crate) struct Instrument<S> {
    definition: Definition,
    desc: Desc,
    reporter: Arc<Reporter>,
    calls: Option<Arc<Calls>>,
    series: RwLock<HashMap<Vec<String>, S>>,
}

impl<S: Series> Instrument<S> {
    pub(crate) fn new(
        definition: Definition,
        reporter: Arc<Reporter>,
        calls: Option<Arc<Calls>>,
    ) -> prometheus::Result<Instrument<S>> {
        let defaults = definition.defaults.iter().map(|(name, _)| name);
        // All labels are variable here, so the registry refuses any other metric with this name.
        let desc = Desc::new(
            definition.name.clone(),
            definition.local_help().to_owned(),
            defaults.chain(&definition.labels).cloned().collect(),
            HashMap::new(),
        )?;
        let instrument = Instrument {
            definition,
            desc,
            reporter,
            calls,
            series: RwLock::default(),
        };
        if instrument.definition.labels.is_empty() {
            instrument.series(&[])?;
        }
        Ok(instrument)
    }

    #[track_caller]
    fn record(&self, op: Op, labels: &[&str], value: f64, apply: impl FnOnce(&S)) {
        if let Err(message) = self.definition.check(value) {
            return self.reporter.mistake(message);
        }
        match self.series(labels) {
            Ok(series) => {
                apply(&series);
                if let Some(calls) = &self.calls {
                    calls.add(Call::new(op, &self.definition, labels, value));
                }
            }
            Err(_) => self.reporter.mistake(format!(
                "metric [{}] could not add a series",
                self.definition.key
            )),
        }
    }

    fn series(&self, labels: &[&str]) -> prometheus::Result<S> {
        let values: Vec<String> = labels.iter().map(|value| cut(value).to_owned()).collect();
        let known = self
            .series
            .read()
            .unwrap_or_else(PoisonError::into_inner)
            .get(&values)
            .cloned();
        if let Some(series) = known {
            return Ok(series);
        }
        let created = S::create(&self.definition, &values)?;
        let mut all = self.series.write().unwrap_or_else(PoisonError::into_inner);
        Ok(all.entry(values).or_insert(created).clone())
    }
}

pub(crate) struct Exported<S>(pub(crate) Arc<Instrument<S>>);

impl<S: Series> Collector for Exported<S> {
    fn desc(&self) -> Vec<&Desc> {
        vec![&self.0.desc]
    }

    fn collect(&self) -> Vec<MetricFamily> {
        let series = self.0.series.read().unwrap_or_else(PoisonError::into_inner);
        let mut family = MetricFamily::default();
        family.set_name(self.0.definition.name.clone());
        family.set_help(self.0.definition.local_help().to_owned());
        family.set_field_type(S::TYPE);
        family.set_metric(series.values().map(Metric::metric).collect());
        vec![family]
    }
}

pub(crate) enum Target<S> {
    Local(Arc<Instrument<S>>),
    #[cfg(feature = "redis")]
    Shared(Arc<SharedInstrument>),
}

impl<S> Clone for Target<S> {
    fn clone(&self) -> Self {
        match self {
            Target::Local(instrument) => Target::Local(instrument.clone()),
            #[cfg(feature = "redis")]
            Target::Shared(instrument) => Target::Shared(instrument.clone()),
        }
    }
}

struct Handle<S> {
    name: Arc<str>,
    target: Option<Target<S>>,
}

impl<S: Series> Handle<S> {
    #[track_caller]
    fn record(&self, op: Op, labels: &[&str], value: f64, apply: impl FnOnce(&S)) {
        match &self.target {
            Some(Target::Local(instrument)) => instrument.record(op, labels, value, apply),
            #[cfg(feature = "redis")]
            Some(Target::Shared(instrument)) => instrument.record(op, labels, value),
            None => {}
        }
    }
}

impl<S> Clone for Handle<S> {
    fn clone(&self) -> Self {
        Handle {
            name: self.name.clone(),
            target: self.target.clone(),
        }
    }
}

macro_rules! handle {
    ($(#[$doc:meta])* $name:ident) => {
        $(#[$doc])*
        #[derive(Clone)]
        pub struct $name<const N: usize>(Handle<prometheus::$name>);

        impl<const N: usize> $name<N> {
            pub(crate) fn new(name: &str, target: Option<Target<prometheus::$name>>) -> Self {
                $name(Handle {
                    name: name.into(),
                    target,
                })
            }
        }

        impl<const N: usize> fmt::Debug for $name<N> {
            fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
                f.debug_tuple(stringify!($name)).field(&self.0.name).finish()
            }
        }
    };
}

handle! {
    /// A total that only goes up. Clones record to the same metric.
    Counter
}

handle! {
    /// A value that goes up and down. Clones record to the same metric.
    Gauge
}

handle! {
    /// Counts observations in buckets. Clones record to the same metric.
    Histogram
}

impl<const N: usize> Counter<N> {
    /// Adds one.
    #[track_caller]
    pub fn inc(&self, labels: [&str; N]) {
        self.inc_by(labels, 1.0);
    }

    /// Adds `by`, which must be finite and not negative.
    #[track_caller]
    pub fn inc_by(&self, labels: [&str; N], by: f64) {
        self.0
            .record(Op::Increment, &labels, by, |counter| counter.inc_by(by));
    }
}

impl<const N: usize> Gauge<N> {
    /// Adds one.
    #[track_caller]
    pub fn inc(&self, labels: [&str; N]) {
        self.inc_by(labels, 1.0);
    }

    /// Adds `by`, which must be finite.
    #[track_caller]
    pub fn inc_by(&self, labels: [&str; N], by: f64) {
        self.0
            .record(Op::Increment, &labels, by, |gauge| gauge.add(by));
    }

    /// Subtracts one.
    #[track_caller]
    pub fn dec(&self, labels: [&str; N]) {
        self.inc_by(labels, -1.0);
    }

    /// Subtracts `by`, which must be finite.
    #[track_caller]
    pub fn dec_by(&self, labels: [&str; N], by: f64) {
        self.inc_by(labels, -by);
    }

    /// Replaces the value with `value`, which must be finite.
    #[track_caller]
    pub fn set(&self, labels: [&str; N], value: f64) {
        self.0
            .record(Op::Set, &labels, value, |gauge| gauge.set(value));
    }
}

impl<const N: usize> Histogram<N> {
    /// Counts one observation of `value`, which must be finite.
    #[track_caller]
    pub fn observe(&self, labels: [&str; N], value: f64) {
        self.0.record(Op::Observe, &labels, value, |histogram| {
            histogram.observe(value)
        });
    }

    /// Runs `run`, observes how many seconds it took and returns its value. A closure that panics
    /// is observed too.
    pub fn time<T>(&self, labels: [&str; N], run: impl FnOnce() -> T) -> T {
        let _timer = self.start(labels);
        run()
    }

    /// Starts a timer that observes the seconds since this call when it is dropped.
    pub fn start(&self, labels: [&str; N]) -> Timer<N> {
        Timer {
            histogram: self.clone(),
            labels: labels.map(|value| cut(value).to_owned()),
            started: Instant::now(),
        }
    }
}

/// Observes the seconds since [`Histogram::start`] when it is dropped, so a cancelled or failed
/// task is timed too.
#[must_use = "a timer that is not kept is dropped, and observes, at once"]
pub struct Timer<const N: usize> {
    histogram: Histogram<N>,
    labels: [String; N],
    started: Instant,
}

impl<const N: usize> Drop for Timer<N> {
    fn drop(&mut self) {
        let seconds = self.started.elapsed().as_secs_f64();
        self.histogram
            .observe(self.labels.each_ref().map(String::as_str), seconds);
    }
}
