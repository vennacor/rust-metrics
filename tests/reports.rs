use std::cell::{Cell, RefCell};
use std::fmt::{Debug, Write};
use std::panic::{AssertUnwindSafe, catch_unwind};
use std::sync::{Mutex, Once, mpsc};
use std::thread;
use std::time::Duration;

use tracing::field::{Field, Visit};
use tracing::span::{Attributes, Id, Record};
use tracing::{Event, Level, Metadata, Subscriber};
use vennacor_metrics::prometheus::Registry;
use vennacor_metrics::prometheus::core::{Collector, Desc};
use vennacor_metrics::prometheus::proto::MetricFamily;
use vennacor_metrics::{Counter, Metrics};

thread_local! {
    static EVENTS: RefCell<Vec<(String, Level, String)>> = const { RefCell::new(Vec::new()) };
    static RECORDING: RefCell<Option<Metrics>> = const { RefCell::new(None) };
    static MISTAKES: Cell<usize> = const { Cell::new(0) };
    static PANICKING: Cell<bool> = const { Cell::new(false) };
}

struct Message(String);

impl Visit for Message {
    fn record_debug(&mut self, field: &Field, value: &dyn Debug) {
        if field.name() == "message" {
            write!(self.0, "{value:?}").unwrap();
        }
    }
}

struct Collect;

impl Subscriber for Collect {
    fn enabled(&self, _: &Metadata<'_>) -> bool {
        true
    }

    fn new_span(&self, _: &Attributes<'_>) -> Id {
        Id::from_u64(1)
    }

    fn record(&self, _: &Id, _: &Record<'_>) {}

    fn record_follows_from(&self, _: &Id, _: &Id) {}

    fn event(&self, event: &Event<'_>) {
        let mut message = Message(String::new());
        event.record(&mut message);
        let metadata = event.metadata();
        EVENTS.with_borrow_mut(|events| {
            events.push((metadata.target().to_owned(), *metadata.level(), message.0));
        });
        if PANICKING.replace(false) {
            panic!("the subscriber failed");
        }

        let recording = RECORDING.with_borrow(Clone::clone);
        if let Some(metrics) = recording {
            metrics.counter("events_total", "Events", []).inc([]);
            let number = MISTAKES.get() + 1;
            MISTAKES.set(number);
            metrics.counter(&format!("bad-{number}"), "Bad", []).inc([]);
        }
    }

    fn enter(&self, _: &Id) {}

    fn exit(&self, _: &Id) {}
}

// A scoped subscriber would not do: `tracing` itself drops events nested in one.
fn lenient() -> Metrics {
    static INSTALL: Once = Once::new();
    INSTALL.call_once(|| tracing::subscriber::set_global_default(Collect).unwrap());
    Metrics::builder("app").strict(false).build().unwrap()
}

fn events() -> Vec<(String, Level, String)> {
    EVENTS.take()
}

#[test]
fn a_mistake_is_one_error_event() {
    let metrics = lenient();
    let jobs = metrics.counter("jobs_total", "Jobs", ["queue"]);
    jobs.inc_by(["secret"], -7.25);

    let events = events();
    assert_eq!(events.len(), 1);
    let (target, level, message) = &events[0];
    assert_eq!(target, "vennacor_metrics");
    assert_eq!(*level, Level::ERROR);
    assert!(message.contains("jobs_total"), "{message}");
    assert!(!message.contains("secret"), "{message}");
    assert!(!message.contains("7.25"), "{message}");
}

#[test]
fn no_message_holds_a_value() {
    let metrics = lenient();
    let jobs = metrics.counter("jobs_total", "Jobs", ["queue"]);
    jobs.inc_by(["secret"], f64::NEG_INFINITY);
    metrics.histogram("seconds", "Seconds", [], &[7.25]);
    metrics.histogram("seconds", "Seconds", [], &[9.5]);

    let events = events();
    assert_eq!(events.len(), 2);
    for (_, _, message) in &events {
        for value in ["secret", "inf", "7.25", "9.5"] {
            assert!(!message.contains(value), "{message}");
        }
    }
}

#[test]
fn a_subscriber_that_panics_once_does_not_silence_later_reports() {
    let metrics = lenient();
    let jobs = metrics.counter("jobs_total", "Jobs", []);
    PANICKING.set(true);
    let refused = catch_unwind(AssertUnwindSafe(|| jobs.inc_by([], -1.0)));
    assert!(refused.is_err());
    events();

    jobs.inc_by([], f64::NAN);
    assert_eq!(events().len(), 1);
}

#[test]
fn the_same_mistake_is_reported_once() {
    let metrics = lenient();
    let jobs = metrics.counter("jobs_total", "Jobs", []);
    for _ in 0..100 {
        jobs.inc_by([], -1.0);
    }
    assert_eq!(events().len(), 1);
}

#[test]
fn different_mistakes_are_reported_separately() {
    let metrics = lenient();
    let jobs = metrics.counter("jobs_total", "Jobs", []);
    jobs.inc_by([], -1.0);
    jobs.inc_by([], f64::NAN);
    assert_eq!(events().len(), 2);
}

#[test]
fn a_subscriber_can_record_and_make_mistakes() {
    let metrics = lenient();
    let jobs = metrics.counter("jobs_total", "Jobs", []);
    RECORDING.set(Some(metrics.clone()));
    jobs.inc_by([], -1.0);
    jobs.inc_by([], f64::NAN);
    RECORDING.set(None);

    assert_eq!(events().len(), 2);
    assert_eq!(MISTAKES.get(), 2);
    let text = metrics.render().unwrap();
    assert!(text.contains("app_events_total 2\n"), "{text}");
}

struct Failing {
    metrics: Metrics,
    jobs: Counter<0>,
    defined: Mutex<mpsc::Sender<()>>,
}

impl Collector for Failing {
    fn desc(&self) -> Vec<&Desc> {
        Vec::new()
    }

    fn collect(&self) -> Vec<MetricFamily> {
        let metrics = self.metrics.clone();
        let defined = self.defined.lock().unwrap().clone();
        thread::spawn(move || {
            metrics.counter("new_total", "New", []).inc([]);
            defined.send(()).unwrap();
        });
        // Long enough for the definition to reach the registry, which waits for this scrape.
        thread::sleep(Duration::from_millis(200));
        self.jobs.inc_by([], -1.0);
        Vec::new()
    }
}

#[test]
fn a_subscriber_can_record_during_a_scrape_while_another_thread_defines() {
    lenient();
    let registry = Registry::new();
    let metrics = Metrics::builder("app")
        .strict(false)
        .registry(registry.clone())
        .build()
        .unwrap();
    metrics.counter("events_total", "Events", []);
    let (defined, wait_for_defined) = mpsc::channel();
    registry
        .register(Box::new(Failing {
            metrics: metrics.clone(),
            jobs: metrics.counter("jobs_total", "Jobs", []),
            defined: Mutex::new(defined),
        }))
        .unwrap();

    let (rendered, wait_for_rendered) = mpsc::channel();
    let scraped = metrics.clone();
    thread::spawn(move || {
        RECORDING.set(Some(scraped.clone()));
        scraped.render().unwrap();
        rendered.send(MISTAKES.get()).unwrap();
    });
    let limit = Duration::from_secs(10);
    assert_eq!(wait_for_rendered.recv_timeout(limit), Ok(1));
    assert_eq!(wait_for_defined.recv_timeout(limit), Ok(()));
}
