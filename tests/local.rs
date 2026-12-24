use std::collections::HashMap;
use std::panic::{AssertUnwindSafe, catch_unwind};
use std::sync::Barrier;
use std::thread;

use vennacor_metrics::prometheus::core::{Collector, Desc};
use vennacor_metrics::prometheus::proto::{Metric, MetricFamily, MetricType};
use vennacor_metrics::prometheus::{self, Opts, Registry};
use vennacor_metrics::{CONTENT_TYPE, Counter, Error, Gauge, Histogram, Metrics};

fn strict() -> Metrics {
    Metrics::builder("app").strict(true).build().unwrap()
}

#[track_caller]
fn renders(metrics: &Metrics, line: &str) {
    let text = metrics.render().unwrap();
    assert!(text.lines().any(|found| found == line), "{line}\n\n{text}");
}

fn panic_message(run: impl FnOnce()) -> Option<String> {
    let payload = catch_unwind(AssertUnwindSafe(run)).err()?;
    Some(match payload.downcast::<String>() {
        Ok(message) => *message,
        Err(payload) => (*payload.downcast::<&str>().unwrap()).to_owned(),
    })
}

#[test]
fn counts() {
    let metrics = Metrics::builder("app")
        .default_label("environment", "test")
        .strict(true)
        .build()
        .unwrap();
    let jobs = metrics.counter("jobs_total", "Jobs", ["queue"]);
    jobs.inc(["mail"]);
    jobs.inc_by(["mail"], 2.5);

    let text = metrics.render().unwrap();
    assert!(text.contains("# HELP app_jobs_total Jobs\n# TYPE app_jobs_total counter\n"));
    assert!(text.contains("app_jobs_total{environment=\"test\",queue=\"mail\"} 3.5\n"));
    metrics.flush();
    assert_eq!(metrics.render().unwrap(), text);
    assert_eq!(CONTENT_TYPE, "text/plain; version=0.0.4");
}

#[test]
fn gauges_go_up_and_down() {
    let metrics = strict();
    let open = metrics.gauge("open", "Open", ["pool"]);

    open.inc(["a"]);
    renders(&metrics, "app_open{pool=\"a\"} 1");
    open.inc_by(["a"], 4.5);
    renders(&metrics, "app_open{pool=\"a\"} 5.5");
    open.dec(["a"]);
    renders(&metrics, "app_open{pool=\"a\"} 4.5");
    open.dec_by(["a"], 6.0);
    renders(&metrics, "app_open{pool=\"a\"} -1.5");
    open.set(["a"], 7.0);
    renders(&metrics, "app_open{pool=\"a\"} 7");
    renders(&metrics, "# TYPE app_open gauge");
}

#[test]
fn histograms_count_into_buckets() {
    let metrics = strict();
    let seconds = metrics.histogram("seconds", "Seconds", ["provider"], &[0.5, 1.0]);
    for value in [0.25, 0.5, 0.75, 3.0] {
        seconds.observe(["ses"], value);
    }

    renders(&metrics, "# TYPE app_seconds histogram");
    renders(
        &metrics,
        "app_seconds_bucket{provider=\"ses\",le=\"0.5\"} 2",
    );
    renders(&metrics, "app_seconds_bucket{provider=\"ses\",le=\"1\"} 3");
    renders(
        &metrics,
        "app_seconds_bucket{provider=\"ses\",le=\"+Inf\"} 4",
    );
    renders(&metrics, "app_seconds_sum{provider=\"ses\"} 4.5");
    renders(&metrics, "app_seconds_count{provider=\"ses\"} 4");
}

fn bounds(metrics: &Metrics) -> Vec<String> {
    metrics.histogram("seconds", "Seconds", [], &[]);
    let text = metrics.render().unwrap();
    text.lines()
        .filter_map(|line| {
            line.strip_prefix("app_seconds_bucket{le=\"")?
                .split('"')
                .next()
        })
        .map(str::to_owned)
        .collect()
}

#[test]
fn an_empty_bucket_list_means_the_default_buckets() {
    let built_in = [
        "0.005", "0.01", "0.025", "0.05", "0.075", "0.1", "0.25", "0.5", "0.75", "1", "2.5", "5",
        "7.5", "10", "+Inf",
    ];
    let with_default = |buckets: &[f64]| {
        Metrics::builder("app")
            .default_buckets(buckets)
            .strict(true)
            .build()
            .unwrap()
    };

    assert_eq!(bounds(&strict()), built_in);
    assert_eq!(bounds(&with_default(&[])), built_in);
    assert_eq!(bounds(&with_default(&[2.0, 3.0])), ["2", "3", "+Inf"]);
}

#[test]
fn time_observes_whatever_the_closure_does() {
    let metrics = strict();
    let seconds = metrics.histogram("seconds", "Seconds", ["job"], &[]);

    assert_eq!(seconds.time(["value"], || 42), 42);
    let failed: Result<(), &str> = seconds.time(["error"], || Err("failed"));
    assert_eq!(failed, Err("failed"));
    let message = panic_message(|| seconds.time(["panic"], || panic!("boom")));
    assert_eq!(message.as_deref(), Some("boom"));

    for job in ["value", "error", "panic"] {
        renders(&metrics, &format!("app_seconds_count{{job=\"{job}\"}} 1"));
    }
}

#[test]
fn a_dropped_timer_observes_once() {
    let metrics = strict();
    let seconds = metrics.histogram("seconds", "Seconds", ["job"], &[]);
    let timer = seconds.start(["a"]);
    assert!(!metrics.render().unwrap().contains("app_seconds_count"));

    thread::sleep(std::time::Duration::from_millis(20));
    drop(timer);
    renders(&metrics, "app_seconds_count{job=\"a\"} 1");
    renders(&metrics, "app_seconds_bucket{job=\"a\",le=\"0.01\"} 0");
}

#[test]
fn the_same_definition_twice_is_one_metric() {
    let metrics = strict();
    metrics.counter("jobs_total", "Jobs", ["queue"]).inc(["a"]);
    metrics
        .counter("jobs_total", "Other help", ["queue"])
        .inc(["a"]);
    metrics
        .clone()
        .counter("jobs_total", "Jobs", ["queue"])
        .inc(["a"]);
    renders(&metrics, "app_jobs_total{queue=\"a\"} 3");
}

#[test]
fn values_are_cut_to_200_characters() {
    let metrics = Metrics::builder("app")
        .default_label("environment", &"é".repeat(201))
        .strict(true)
        .build()
        .unwrap();
    let jobs = metrics.counter("jobs_total", "Jobs", ["queue"]);
    let longest = "x".repeat(200);
    jobs.inc([&format!("{longest}a")]);
    jobs.inc([&format!("{longest}b")]);

    let environment = "é".repeat(200);
    renders(
        &metrics,
        &format!("app_jobs_total{{environment=\"{environment}\",queue=\"{longest}\"}} 2"),
    );
}

#[test]
fn values_that_join_to_the_same_text_are_two_series() {
    let metrics = strict();
    let jobs = metrics.counter("jobs_total", "Jobs", ["a", "b"]);
    let open = metrics.gauge("open", "Open", ["a", "b"]);
    let seconds = metrics.histogram("seconds", "Seconds", ["a", "b"], &[]);
    for labels in [["ab", "c"], ["a", "bc"]] {
        jobs.inc(labels);
        open.inc(labels);
        seconds.observe(labels, 1.0);
    }

    for name in ["app_jobs_total", "app_open", "app_seconds_count"] {
        renders(&metrics, &format!("{name}{{a=\"ab\",b=\"c\"}} 1"));
        renders(&metrics, &format!("{name}{{a=\"a\",b=\"bc\"}} 1"));
    }
}

#[test]
fn an_empty_help_text_becomes_the_name() {
    let metrics = strict();
    metrics.counter("jobs_total", "", []).inc([]);
    renders(&metrics, "# HELP app_jobs_total app_jobs_total");
    renders(&metrics, "app_jobs_total 1");
}

#[test]
fn only_a_metric_without_labels_starts_at_zero() {
    let metrics = strict();
    metrics.gauge("open", "Open", []);
    metrics.counter("jobs_total", "Jobs", ["queue"]);
    renders(&metrics, "app_open 0");
    assert!(!metrics.render().unwrap().contains("jobs_total"));
}

#[test]
fn renders_what_the_app_put_in_its_registry() {
    let registry = Registry::new();
    let own = prometheus::Counter::new("own_total", "Own").unwrap();
    registry.register(Box::new(own.clone())).unwrap();
    own.inc();
    let metrics = Metrics::builder("app")
        .registry(registry)
        .strict(true)
        .build()
        .unwrap();
    metrics.counter("jobs_total", "Jobs", []).inc([]);

    renders(&metrics, "own_total 1");
    renders(&metrics, "app_jobs_total 1");
}

#[test]
fn a_name_the_app_registered_itself_is_a_mistake() {
    let plain = Opts::new("app_jobs_total", "Jobs");
    let labelled = plain.clone().const_label("environment", "secret");
    for own in [plain, labelled] {
        for strict in [true, false] {
            let registry = Registry::new();
            let counter = prometheus::Counter::with_opts(own.clone()).unwrap();
            registry.register(Box::new(counter)).unwrap();
            let metrics = Metrics::builder("app")
                .default_label("environment", "test")
                .registry(registry)
                .strict(strict)
                .build()
                .unwrap();
            let before = metrics.render().unwrap();

            let message = panic_message(|| metrics.counter("jobs_total", "Jobs", []).inc([]));
            assert_eq!(message.is_some(), strict);
            if let Some(message) = message {
                assert!(message.contains("[jobs_total]"), "{message}");
                assert!(!message.contains("secret"), "{message}");
            }
            assert_eq!(metrics.render().unwrap(), before);
        }
    }
}

struct Broken {
    desc: Desc,
    family: MetricFamily,
}

impl Collector for Broken {
    fn desc(&self) -> Vec<&Desc> {
        vec![&self.desc]
    }

    fn collect(&self) -> Vec<MetricFamily> {
        vec![self.family.clone()]
    }
}

#[test]
fn a_broken_collector_makes_render_fail() {
    for (name, kind) in [("", MetricType::COUNTER), ("broken", MetricType::UNTYPED)] {
        let mut family = MetricFamily::default();
        family.set_name(name.to_owned());
        family.set_field_type(kind);
        family.set_metric(vec![Metric::default()]);
        let desc = Desc::new("broken".into(), "Broken".into(), vec![], HashMap::new()).unwrap();
        let registry = Registry::new();
        registry
            .register(Box::new(Broken { desc, family }))
            .unwrap();

        let metrics = Metrics::builder("app").registry(registry).build().unwrap();
        assert!(metrics.render().is_err());
    }
}

#[test]
fn threads_lose_nothing() {
    const THREADS: usize = 8;
    const TIMES: usize = 2000;
    let metrics = strict();
    let barrier = Barrier::new(THREADS);
    thread::scope(|scope| {
        for _ in 0..THREADS {
            scope.spawn(|| {
                barrier.wait();
                for number in 0..TIMES {
                    let jobs = metrics.counter("jobs_total", "Jobs", ["queue"]);
                    jobs.inc(["same"]);
                    jobs.inc([&number.to_string()]);
                }
            });
        }
    });

    renders(
        &metrics,
        &format!("app_jobs_total{{queue=\"same\"}} {}", THREADS * TIMES),
    );
    for number in [0, TIMES - 1] {
        renders(
            &metrics,
            &format!("app_jobs_total{{queue=\"{number}\"}} {THREADS}"),
        );
    }
}

struct Handles {
    metrics: Metrics,
    jobs: Counter<1>,
    open: Gauge<1>,
    seconds: Histogram<1>,
}

fn used(strict: bool) -> Handles {
    let metrics = Metrics::builder("app").strict(strict).build().unwrap();
    let jobs = metrics.counter("jobs_total", "Jobs", ["queue"]);
    let open = metrics.gauge("open", "Open", ["queue"]);
    let seconds = metrics.histogram("seconds", "Seconds", ["queue"], &[1.0]);
    jobs.inc(["secret"]);
    open.set(["secret"], 3.0);
    seconds.observe(["secret"], 0.5);
    Handles {
        metrics,
        jobs,
        open,
        seconds,
    }
}

#[track_caller]
fn assert_mistake(expected: &str, run: impl Fn(&Handles)) {
    for strict in [true, false] {
        let handles = used(strict);
        let before = handles.metrics.render().unwrap();
        let message = panic_message(|| run(&handles));

        assert_eq!(message.is_some(), strict, "{message:?}");
        if let Some(message) = message {
            assert!(message.contains(expected), "{message}");
            for value in ["secret", "7.25", "NaN", "inf"] {
                assert!(!message.contains(value), "{message}");
            }
        }
        assert_eq!(handles.metrics.render().unwrap(), before);

        handles.jobs.inc(["secret"]);
        renders(&handles.metrics, "app_jobs_total{queue=\"secret\"} 2");
    }
}

#[test]
fn a_counter_cannot_go_down() {
    assert_mistake("[jobs_total]", |on| on.jobs.inc_by(["secret"], -7.25));
    assert_mistake("[jobs_total]", |on| on.jobs.inc_by(["new"], -7.25));
}

#[test]
fn values_must_be_finite() {
    for value in [f64::NAN, f64::INFINITY, f64::NEG_INFINITY] {
        assert_mistake("[jobs_total]", |on| on.jobs.inc_by(["secret"], value));
        assert_mistake("[open]", |on| on.open.inc_by(["secret"], value));
        assert_mistake("[open]", |on| on.open.dec_by(["secret"], value));
        assert_mistake("[open]", |on| on.open.set(["secret"], value));
        assert_mistake("[seconds]", |on| on.seconds.observe(["secret"], value));
    }
}

#[test]
fn a_different_definition_is_a_mistake() {
    assert_mistake("[jobs_total]", |on| {
        on.metrics
            .counter("jobs_total", "Jobs", ["other"])
            .inc(["secret"]);
    });
    assert_mistake("[jobs_total]", |on| {
        on.metrics
            .counter("jobs_total", "Jobs", ["queue", "b"])
            .inc(["secret", "b"]);
    });
    assert_mistake("[jobs_total]", |on| {
        on.metrics
            .gauge("jobs_total", "Jobs", ["queue"])
            .set(["secret"], 9.0);
    });
    assert_mistake("[seconds]", |on| {
        let other = on
            .metrics
            .histogram("seconds", "Seconds", ["queue"], &[2.0]);
        other.observe(["secret"], 0.5);
        other.time(["secret"], || ());
    });
}

#[test]
fn an_invalid_definition_is_a_mistake() {
    assert_mistake("invalid metric name [a-b]", |on| {
        on.metrics.counter("a-b", "Bad", []).inc([]);
    });
}

#[test]
fn build_refuses_settings_that_cannot_work() {
    let error = |builder: vennacor_metrics::Builder| -> Error { builder.build().unwrap_err() };
    let app = || Metrics::builder("app");

    let namespace = error(Metrics::builder("a-b"));
    assert!(namespace.to_string().contains("[a-b]"), "{namespace}");
    let label = error(app().default_label("__x", "secret"));
    assert!(label.to_string().contains("[__x]"), "{label}");
    assert!(!label.to_string().contains("secret"), "{label}");
    let twice = error(app().default_label("a", "1").default_label("a", "2"));
    assert!(twice.to_string().contains("[a]"), "{twice}");
    let buckets = error(app().default_buckets(&[2.0, 1.0]));
    assert!(buckets.to_string().contains("ascending"), "{buckets}");
}

#[test]
fn strict_follows_debug_assertions() {
    let metrics = Metrics::builder("app").build().unwrap();
    let jobs = metrics.counter("jobs_total", "Jobs", []);
    let message = panic_message(|| jobs.inc_by([], -1.0));
    assert_eq!(message.is_some(), cfg!(debug_assertions));
}

#[test]
fn debug_shows_only_names() {
    fn shared<T: Clone + Send + Sync>(_: &T) {}
    let on = used(true);
    shared(&on.metrics);
    shared(&on.jobs);
    shared(&on.open);
    shared(&on.seconds);

    assert_eq!(format!("{:?}", on.metrics), "Metrics(\"app\")");
    assert_eq!(format!("{:?}", on.jobs), "Counter(\"jobs_total\")");
    assert_eq!(format!("{:?}", on.open), "Gauge(\"open\")");
    assert_eq!(format!("{:?}", on.seconds), "Histogram(\"seconds\")");
}
