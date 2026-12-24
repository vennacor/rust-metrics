use std::any::Any;
use std::collections::HashMap;
use std::fmt;
use std::sync::{Arc, Mutex, MutexGuard, PoisonError};

use prometheus::proto::MetricType;
use prometheus::{Registry, TextEncoder};

use crate::definition::{Definition, are_buckets, check_default_labels, cut, is_metric_name};
use crate::fake::{Calls, Fake};
use crate::handles::{Counter, Exported, Gauge, Histogram, Instrument, Series};
use crate::report::Reporter;
#[cfg(feature = "redis")]
use crate::shared::{Shared, Store};

/// The content type of the text that [`Metrics::render`] returns.
pub const CONTENT_TYPE: &str = "text/plain; version=0.0.4";

const DEFAULT_BUCKETS: [f64; 14] = [
    0.005, 0.01, 0.025, 0.05, 0.075, 0.1, 0.25, 0.5, 0.75, 1.0, 2.5, 5.0, 7.5, 10.0,
];

/// Why [`Builder::build`] or [`Metrics::render`] failed.
#[derive(Debug)]
pub struct Error(String);

impl fmt::Display for Error {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(&self.0)
    }
}

impl std::error::Error for Error {}

/// Settings for a [`Metrics`], from [`Metrics::builder`].
#[must_use]
pub struct Builder {
    namespace: String,
    defaults: Vec<(String, String)>,
    buckets: Vec<f64>,
    process_metrics: bool,
    registry: Registry,
    strict: bool,
    calls: Option<Arc<Calls>>,
    #[cfg(feature = "redis")]
    shared: Option<Shared>,
}

impl Builder {
    /// Adds a label with a fixed value to every metric.
    pub fn default_label(mut self, name: &str, value: &str) -> Self {
        self.defaults.push((name.to_owned(), cut(value).to_owned()));
        self
    }

    /// Sets the buckets of histograms that are defined with an empty list. An empty list here
    /// keeps the built-in ones.
    pub fn default_buckets(mut self, buckets: &[f64]) -> Self {
        if !buckets.is_empty() {
            self.buckets = buckets.to_vec();
        }
        self
    }

    /// Adds the memory, CPU, thread and file descriptor metrics of this process, without the
    /// namespace. They exist only on Linux; elsewhere this does nothing.
    /// A registry that already has all of them keeps its own. If it has only some of the names,
    /// [`Builder::build`] fails, and the registry may refuse some of the others from then on.
    pub fn process_metrics(mut self) -> Self {
        self.process_metrics = true;
        self
    }

    /// Uses an existing registry, so the app's own `prometheus` metrics are rendered too.
    /// A collector of the app's own must use handles created earlier. Nothing may define a metric on
    /// its thread while it collects, such as a `tracing` subscriber that records metrics.
    pub fn registry(mut self, registry: Registry) -> Self {
        self.registry = registry;
        self
    }

    /// Sets whether a mistake panics. The default is to panic only when the library is built with
    /// debug assertions.
    pub fn strict(mut self, strict: bool) -> Self {
        self.strict = strict;
        self
    }

    /// Sets where shared metrics are stored and what they are called.
    #[cfg(feature = "redis")]
    pub fn shared(mut self, shared: Shared) -> Self {
        self.shared = Some(shared);
        self
    }

    /// Checks the settings and returns the [`Metrics`].
    pub fn build(self) -> Result<Metrics, Error> {
        if !self.namespace.is_empty() && !is_metric_name(&self.namespace) {
            return Err(Error(format!("invalid namespace [{}]", self.namespace)));
        }
        check_default_labels(&self.defaults, "default label").map_err(Error)?;
        if !are_buckets(&self.buckets) {
            return Err(Error(
                "the default buckets must be finite and ascending".to_owned(),
            ));
        }
        #[cfg(feature = "redis")]
        let shared = self.shared.map(Shared::check).transpose().map_err(Error)?;
        if self.process_metrics {
            add_process_metrics(&self.registry)?;
        }
        Ok(Metrics(Arc::new(Inner {
            namespace: self.namespace,
            defaults: self.defaults,
            buckets: self.buckets,
            registry: self.registry,
            reporter: Arc::new(Reporter::new(self.strict)),
            instruments: Mutex::default(),
            defining: Mutex::default(),
            calls: self.calls,
            #[cfg(feature = "redis")]
            shared,
        })))
    }
}

#[cfg(target_os = "linux")]
fn add_process_metrics(registry: &Registry) -> Result<(), Error> {
    use prometheus::Error::AlreadyReg;
    use prometheus::core::{Collector, Desc};
    use prometheus::process_collector::ProcessCollector;
    use prometheus::proto::MetricFamily;

    // A registry never accepts this. It answers `AlreadyReg` only if the name is taken.
    struct Twice(Desc);

    impl Collector for Twice {
        fn desc(&self) -> Vec<&Desc> {
            vec![&self.0, &self.0]
        }

        fn collect(&self) -> Vec<MetricFamily> {
            Vec::new()
        }
    }

    let is_taken = |desc: &Desc| {
        let answer = registry.register(Box::new(Twice(desc.clone())));
        matches!(answer, Err(AlreadyReg))
    };
    match registry.register(Box::new(ProcessCollector::for_self())) {
        Ok(()) => Ok(()),
        Err(AlreadyReg)
            if ProcessCollector::for_self()
                .desc()
                .into_iter()
                .all(is_taken) =>
        {
            Ok(())
        }
        Err(_) => Err(Error(
            "the registry has another metric with the name of a process metric".to_owned(),
        )),
    }
}

#[cfg(not(target_os = "linux"))]
fn add_process_metrics(_: &Registry) -> Result<(), Error> {
    Ok(())
}

struct Inner {
    namespace: String,
    defaults: Vec<(String, String)>,
    buckets: Vec<f64>,
    registry: Registry,
    reporter: Arc<Reporter>,
    instruments: Mutex<HashMap<String, Defined>>,
    defining: Mutex<()>,
    calls: Option<Arc<Calls>>,
    #[cfg(feature = "redis")]
    #[cfg_attr(not(test), expect(dead_code))]
    shared: Option<Store>,
}

struct Defined {
    definition: Definition,
    instrument: Arc<dyn Any + Send + Sync>,
}

/// Defines and renders metrics. Clones share the same metrics.
#[derive(Clone)]
pub struct Metrics(Arc<Inner>);

impl Metrics {
    /// Starts the settings. The namespace is put before every metric name with an underscore; an
    /// empty one leaves names as they are.
    pub fn builder(namespace: &str) -> Builder {
        Builder {
            namespace: namespace.to_owned(),
            defaults: Vec::new(),
            buckets: DEFAULT_BUCKETS.to_vec(),
            process_metrics: false,
            registry: Registry::new(),
            strict: cfg!(debug_assertions),
            calls: None,
            #[cfg(feature = "redis")]
            shared: None,
        }
    }

    /// Returns metrics for a test, which are always strict and have no namespace or default labels.
    pub fn fake() -> Fake {
        let calls = Arc::new(Calls::default());
        let mut builder = Metrics::builder("").strict(true);
        builder.calls = Some(calls.clone());
        let metrics = builder
            .build()
            .expect("a fake has no setting that can fail");
        Fake::new(metrics, calls)
    }

    /// Defines a counter, or returns the one already defined this way.
    #[track_caller]
    pub fn counter<const N: usize>(&self, name: &str, help: &str, labels: [&str; N]) -> Counter<N> {
        Counter::new(name, self.define(name, help, &labels, &[]))
    }

    /// Defines a gauge, or returns the one already defined this way.
    #[track_caller]
    pub fn gauge<const N: usize>(&self, name: &str, help: &str, labels: [&str; N]) -> Gauge<N> {
        Gauge::new(name, self.define(name, help, &labels, &[]))
    }

    /// Defines a histogram, or returns the one already defined this way. An empty list of buckets
    /// means the default buckets.
    #[track_caller]
    pub fn histogram<const N: usize>(
        &self,
        name: &str,
        help: &str,
        labels: [&str; N],
        buckets: &[f64],
    ) -> Histogram<N> {
        let buckets = if buckets.is_empty() {
            &self.0.buckets
        } else {
            buckets
        };
        Histogram::new(name, self.define(name, help, &labels, buckets))
    }

    /// Returns all metrics in the Prometheus text format. It fails only when the app's own registry
    /// holds a collector that returns something the format cannot express.
    pub fn render(&self) -> Result<String, Error> {
        let families = self.0.registry.gather();
        // The encoder panics on an untyped metric.
        let untyped = families
            .iter()
            .any(|family| family.get_field_type() == MetricType::UNTYPED);
        if untyped {
            return Err(Error("the registry holds an untyped metric".to_owned()));
        }
        // The encoder's own message holds label values.
        TextEncoder::new()
            .encode_to_string(&families)
            .map_err(|_| Error("the registry holds a metric without a name".to_owned()))
    }

    /// Does nothing yet: everything recorded so far is already in [`Metrics::render`].
    pub fn flush(&self) {}

    #[cfg(all(test, feature = "redis"))]
    pub(crate) fn store(&self) -> Option<&Store> {
        self.0.shared.as_ref()
    }

    pub(crate) fn label_names(&self, name: &str) -> Option<Vec<String>> {
        self.0
            .instruments()
            .get(name)
            .map(|defined| defined.definition.labels.clone())
    }

    #[track_caller]
    fn define<S: Series>(
        &self,
        name: &str,
        help: &str,
        labels: &[&str],
        buckets: &[f64],
    ) -> Option<Arc<Instrument<S>>> {
        match self.0.find_or_add(name, help, labels, buckets) {
            Ok(instrument) => Some(instrument),
            Err(message) => {
                self.0.reporter.mistake(message);
                None
            }
        }
    }
}

impl fmt::Debug for Metrics {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_tuple("Metrics").field(&self.0.namespace).finish()
    }
}

impl Inner {
    fn find_or_add<S: Series>(
        &self,
        name: &str,
        help: &str,
        labels: &[&str],
        buckets: &[f64],
    ) -> Result<Arc<Instrument<S>>, String> {
        let definition = Definition::new(
            S::KIND,
            &self.namespace,
            name,
            help,
            labels,
            &self.defaults,
            buckets.to_vec(),
        )?;
        if let Some(found) = self.find(name, &definition) {
            return found;
        }

        // `register` waits for a running scrape, which may need `instruments` to finish.
        let _defining = self.defining.lock().unwrap_or_else(PoisonError::into_inner);
        if let Some(found) = self.find(name, &definition) {
            return found;
        }
        let reporter = self.reporter.clone();
        let instrument = Instrument::new(definition.clone(), reporter, self.calls.clone())
            .map_err(|_| format!("metric [{name}] could not be created"))?;
        let instrument = Arc::new(instrument);
        self.registry
            .register(Box::new(Exported(instrument.clone())))
            .map_err(|_| format!("the registry already has a metric with the name of [{name}]"))?;
        self.instruments().insert(
            name.to_owned(),
            Defined {
                definition,
                instrument: instrument.clone(),
            },
        );
        Ok(instrument)
    }

    fn find<S: Series>(
        &self,
        name: &str,
        definition: &Definition,
    ) -> Option<Result<Arc<Instrument<S>>, String>> {
        let instruments = self.instruments();
        let defined = instruments.get(name)?;
        let same = defined.definition.matches(definition);
        let found = Arc::downcast(defined.instrument.clone())
            .ok()
            .filter(|_| same);
        Some(found.ok_or_else(|| format!("metric [{name}] is already defined differently")))
    }

    fn instruments(&self) -> MutexGuard<'_, HashMap<String, Defined>> {
        self.instruments
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
    }
}
