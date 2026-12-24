#![cfg(feature = "redis")]

use std::fmt::{Debug, Write};
use std::net::TcpListener;
use std::panic::{AssertUnwindSafe, catch_unwind};
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Mutex, mpsc};
use std::thread;
use std::time::Duration;

use tracing::field::{Field, Visit};
use tracing::span::{Attributes, Id, Record};
use tracing::{Event, Metadata, Subscriber};
use vennacor_metrics::{Metrics, Shared};

const NOT_DEFINED_ALIKE: &str = "metric [jobs_total] is already defined differently";

fn unreachable_metrics(strict: bool) -> Metrics {
    let address = {
        let listener = TcpListener::bind("127.0.0.1:0").unwrap();
        listener.local_addr().unwrap()
    };
    let shared = Shared::new(&format!("redis://{address}")).namespace("other");
    let builder = Metrics::builder("app").strict(strict);
    builder.shared(shared).build().unwrap()
}

#[track_caller]
fn fails(expected: &str, run: impl FnOnce()) {
    let payload = catch_unwind(AssertUnwindSafe(run)).unwrap_err();
    assert_eq!(*payload.downcast::<String>().unwrap(), expected);
}

#[test]
fn a_name_is_either_local_or_shared() {
    let metrics = unreachable_metrics(true);
    metrics.counter("jobs_total", "Jobs", []);
    fails(NOT_DEFINED_ALIKE, || {
        metrics.shared_counter("jobs_total", "Jobs", []);
    });

    let metrics = unreachable_metrics(true);
    metrics.shared_counter("jobs_total", "Jobs", []);
    fails(NOT_DEFINED_ALIKE, || {
        metrics.counter("jobs_total", "Jobs", []);
    });
    assert_eq!(metrics.render().unwrap(), "");
}

#[test]
fn a_shared_metric_has_one_definition() {
    let metrics = unreachable_metrics(true);
    metrics.shared_counter("jobs_total", "Jobs", ["queue"]);
    metrics.shared_counter("jobs_total", "Other help", ["queue"]);
    fails(NOT_DEFINED_ALIKE, || {
        metrics.shared_counter("jobs_total", "Jobs", ["job"]);
    });
    fails(NOT_DEFINED_ALIKE, || {
        metrics.shared_histogram("jobs_total", "Jobs", ["queue"], &[]);
    });
    metrics.shared_histogram("seconds", "Seconds", [], &[]);
    fails("metric [seconds] is already defined differently", || {
        metrics.shared_histogram("seconds", "Seconds", [], &[1.0]);
    });
}

#[test]
fn sharing_needs_settings() {
    let metrics = Metrics::builder("app").strict(true).build().unwrap();
    let expected = "metric [jobs_total] is shared, but the builder has no shared settings";
    fails(expected, || {
        metrics.shared_counter("jobs_total", "Jobs", []);
    });
}

#[test]
fn refuses_a_value_that_no_total_can_hold() {
    let metrics = unreachable_metrics(true);
    let jobs = metrics.shared_counter("jobs_total", "Jobs", []);
    fails("counter [jobs_total] cannot go down", || {
        jobs.inc_by([], -1.0)
    });
    let seconds = metrics.shared_histogram("seconds", "Seconds", [], &[]);
    fails("metric [seconds] only takes finite numbers", || {
        seconds.observe([], f64::NAN);
    });
}

static RECORDING: Mutex<Option<Metrics>> = Mutex::new(None);
static EVENTS: Mutex<Vec<String>> = Mutex::new(Vec::new());
static PANICKING: AtomicBool = AtomicBool::new(false);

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
        let recording = RECORDING.lock().unwrap().clone();
        if let Some(metrics) = recording {
            metrics.shared_counter("events_total", "Events", []).inc([]);
            metrics
                .shared_histogram("event_seconds", "Events", [], &[])
                .observe([], 0.1);
        }
        EVENTS.lock().unwrap().push(message.0);
        if PANICKING.swap(false, Ordering::SeqCst) {
            panic!("the subscriber failed");
        }
    }

    fn enter(&self, _: &Id) {}

    fn exit(&self, _: &Id) {}
}

#[test]
fn a_subscriber_may_record_shared_metrics_and_panic() {
    tracing::subscriber::set_global_default(Collect).unwrap();
    let metrics = unreachable_metrics(false);
    *RECORDING.lock().unwrap() = Some(metrics.clone());
    PANICKING.store(true, Ordering::SeqCst);
    let (done, finished) = mpsc::channel();
    thread::spawn(move || {
        let jobs = metrics.shared_counter("jobs_total", "Jobs", ["queue"]);
        for n in 0..1001 {
            if n == 1 {
                metrics.flush();
            }
            jobs.inc([&n.to_string()]);
        }
        jobs.inc_by(["a"], f64::NAN);
        metrics.flush();
        metrics.flush();
        *RECORDING.lock().unwrap() = None;
        drop((jobs, metrics));
        done.send(()).unwrap();
    });
    finished.recv_timeout(Duration::from_secs(20)).unwrap();
    let events = EVENTS.lock().unwrap();
    for expected in [
        "could not store shared metrics yet: could not connect to Redis: connection refused",
        "dropped shared metrics: could not connect to Redis: connection refused",
        "metric [jobs_total] only takes finite numbers",
    ] {
        let found = events.iter().filter(|event| event.contains(expected));
        assert_eq!(found.count(), 1, "{expected}: {events:?}");
    }
}
