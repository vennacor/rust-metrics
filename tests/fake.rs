use std::panic::{AssertUnwindSafe, catch_unwind};
use std::thread;

use vennacor_metrics::{Fake, Metrics};

fn handle_job(metrics: &Metrics) {
    let jobs = metrics.counter("jobs_total", "Jobs", ["queue"]);
    jobs.inc(["mail"]);
}

fn recorded() -> Fake {
    let fake = Metrics::fake();
    let metrics = fake.metrics();
    let jobs = metrics.counter("jobs_total", "Jobs", ["queue", "result"]);
    jobs.inc_by(["mail", "done"], 2.0);
    jobs.inc(["mail", "failed"]);
    jobs.inc(["sms", "done"]);
    let open = metrics.gauge("open", "Open", ["pool"]);
    open.set(["a"], 3.0);
    open.set(["a"], 7.0);
    open.set(["b"], 1.0);
    open.inc(["a"]);
    let seconds = metrics.histogram("seconds", "Seconds", ["provider"], &[]);
    seconds.observe(["ses"], 0.2);
    seconds.observe(["ses"], 0.0);
    seconds.time(["smtp"], || ());
    fake
}

#[track_caller]
fn fails(expected: &str, run: impl FnOnce()) {
    let payload = catch_unwind(AssertUnwindSafe(run)).expect_err("it should panic");
    let message = match payload.downcast::<String>() {
        Ok(message) => *message,
        Err(payload) => (*payload.downcast::<&str>().unwrap()).to_owned(),
    };
    assert_eq!(message, expected);
}

#[test]
fn the_design_example() {
    let fake = Metrics::fake();
    handle_job(fake.metrics());
    fake.assert_incremented_by("jobs_total", &[("queue", "mail")], 1.0);
}

#[test]
fn incremented() {
    let fake = recorded();
    fake.assert_incremented("jobs_total", &[]);
    fake.assert_incremented("jobs_total", &[("queue", "mail")]);
    fake.assert_incremented("jobs_total", &[("result", "done"), ("queue", "sms")]);
    fake.assert_incremented("open", &[("pool", "a")]);

    fails("metric [jobs_total] was not incremented", || {
        fake.assert_incremented("jobs_total", &[("queue", "push")]);
    });
    fails("metric [seconds] was not incremented", || {
        fake.assert_incremented("seconds", &[]);
    });
    fails("metric [open] was not incremented", || {
        fake.assert_incremented("open", &[("pool", "b")]);
    });
}

#[test]
fn incremented_by() {
    let fake = recorded();
    fake.assert_incremented_by("jobs_total", &[], 4.0);
    fake.assert_incremented_by("jobs_total", &[("queue", "mail")], 3.0);
    fake.assert_incremented_by("jobs_total", &[("result", "done")], 3.0);

    let sends = fake.metrics().counter("sends_total", "Sends", []);
    sends.inc_by([], 0.1);
    sends.inc_by([], 0.2);
    fake.assert_incremented_by("sends_total", &[], 0.3);

    let other = "metric [jobs_total] was not incremented by the expected amount";
    for by in [2.0, 3.000_001, f64::NAN] {
        fails(other, || {
            fake.assert_incremented_by("jobs_total", &[("queue", "mail")], by);
        });
    }
    fails("metric [jobs_total] was not incremented", || {
        fake.assert_incremented_by("jobs_total", &[("queue", "push")], 0.0);
    });
}

#[test]
fn decreases_and_zero_are_not_increments() {
    let fake = Metrics::fake();
    let open = fake.metrics().gauge("open", "Open", []);
    open.dec([]);
    open.inc_by([], 0.0);
    open.dec_by([], -0.0);
    fails("metric [open] was not incremented", || {
        fake.assert_incremented("open", &[]);
    });

    open.inc_by([], 2.0);
    open.dec_by([], 5.0);
    fake.assert_incremented_by("open", &[], 2.0);
}

#[test]
fn the_last_set_wins() {
    let fake = recorded();
    fake.assert_set("open", &[("pool", "a")], 7.0);
    fake.assert_set("open", &[("pool", "b")], 1.0);
    fake.assert_set("open", &[], 1.0);

    fails(
        "metric [open] was not last set to the expected value",
        || {
            fake.assert_set("open", &[("pool", "a")], 3.0);
        },
    );
    fails("metric [jobs_total] was never set", || {
        fake.assert_set("jobs_total", &[], 1.0);
    });
}

#[test]
fn observed() {
    let fake = recorded();
    fake.assert_observed("seconds", &[]);
    fake.assert_observed("seconds", &[("provider", "smtp")]);
    fake.assert_observed_times("seconds", &[], 3);
    fake.assert_observed_times("seconds", &[("provider", "ses")], 2);
    fake.assert_observed_times("seconds", &[("provider", "push")], 0);

    fails("metric [seconds] was never observed", || {
        fake.assert_observed("seconds", &[("provider", "push")]);
    });
    fails("metric [seconds] was not observed 1 time(s)", || {
        fake.assert_observed_times("seconds", &[("provider", "ses")], 1);
    });
    fails("metric [seconds] was not observed 0 time(s)", || {
        fake.assert_observed_times("seconds", &[], 0);
    });
}

#[test]
fn nothing_recorded() {
    let fake = Metrics::fake();
    fake.assert_nothing_recorded();
    fake.metrics().counter("jobs_total", "Jobs", []);
    fake.metrics().histogram("seconds", "Seconds", ["a"], &[]);
    fake.assert_nothing_recorded();

    fake.metrics().gauge("open", "Open", []).dec([]);
    fails("metric [open] was recorded", || {
        fake.assert_nothing_recorded();
    });
}

#[test]
fn an_assertion_about_an_undefined_metric_fails() {
    let fake = recorded();
    let assertions: [&dyn Fn(); 5] = [
        &|| fake.assert_incremented("nope", &[]),
        &|| fake.assert_incremented_by("nope", &[], 1.0),
        &|| fake.assert_set("nope", &[], 1.0),
        &|| fake.assert_observed("nope", &[]),
        &|| fake.assert_observed_times("nope", &[], 0),
    ];
    for assertion in assertions {
        fails("metric [nope] is not defined", assertion);
    }
}

#[test]
fn an_assertion_about_a_label_the_metric_does_not_have_fails() {
    let fake = recorded();
    let labels = [("queue", "mail"), ("colour", "red")];
    let assertions: [&dyn Fn(); 5] = [
        &|| fake.assert_incremented("jobs_total", &labels),
        &|| fake.assert_incremented_by("jobs_total", &labels, 1.0),
        &|| fake.assert_set("jobs_total", &labels, 1.0),
        &|| fake.assert_observed("jobs_total", &labels),
        &|| fake.assert_observed_times("jobs_total", &labels, 0),
    ];
    for assertion in assertions {
        fails("metric [jobs_total] has no label [colour]", assertion);
    }
}

#[test]
fn a_failed_assertion_leaves_the_fake_usable() {
    let fake = Metrics::fake();
    handle_job(fake.metrics());
    fails("metric [jobs_total] was never set", || {
        fake.assert_set("jobs_total", &[], 1.0);
    });
    handle_job(fake.metrics());
    fake.assert_incremented_by("jobs_total", &[], 2.0);
}

#[test]
fn long_values_are_cut_on_both_sides() {
    let fake = Metrics::fake();
    let jobs = fake.metrics().counter("jobs_total", "Jobs", ["queue"]);
    let long = "é".repeat(300);
    jobs.inc([&long]);
    fake.assert_incremented("jobs_total", &[("queue", &long)]);
    fake.assert_incremented("jobs_total", &[("queue", &"é".repeat(200))]);
}

#[test]
fn a_mistake_panics_even_in_a_release_build() {
    let fake = Metrics::fake();
    let jobs = fake.metrics().counter("jobs_total", "Jobs", []);
    fails("counter [jobs_total] cannot go down", || {
        jobs.inc_by([], -1.0);
    });
    fails("metric [jobs_total] is already defined differently", || {
        fake.metrics().gauge("jobs_total", "Jobs", []);
    });
}

#[test]
fn a_refused_recording_is_not_kept() {
    let fake = Metrics::fake();
    let jobs = fake.metrics().counter("jobs_total", "Jobs", []);
    let open = fake.metrics().gauge("open", "Open", []);
    fails("counter [jobs_total] cannot go down", || {
        jobs.inc_by([], -1.0);
    });
    fails("metric [jobs_total] only takes finite numbers", || {
        jobs.inc_by([], f64::NAN);
    });
    fails("metric [open] only takes finite numbers", || {
        open.set([], f64::INFINITY);
    });
    fake.assert_nothing_recorded();
}

#[test]
fn has_no_namespace_and_renders_local_metrics() {
    let fake = Metrics::fake();
    handle_job(fake.metrics());
    let text = fake.metrics().render().unwrap();
    assert!(text.contains("jobs_total{queue=\"mail\"} 1\n"), "{text}");
    assert!(text.starts_with("# HELP jobs_total "), "{text}");
}

#[test]
fn keeps_what_clones_record_on_other_threads() {
    let fake = Metrics::fake();
    thread::scope(|scope| {
        for _ in 0..8 {
            let metrics = fake.metrics().clone();
            scope.spawn(move || handle_job(&metrics));
        }
    });
    fake.assert_incremented_by("jobs_total", &[], 8.0);
}

#[cfg(feature = "redis")]
#[test]
fn keeps_what_shared_metrics_record() {
    let fake = Metrics::fake();
    let metrics = fake.metrics();
    let jobs = metrics.shared_counter("jobs_total", "Jobs", ["queue"]);
    let seconds = metrics.shared_histogram("seconds", "Seconds", [], &[]);
    fake.assert_nothing_recorded();
    jobs.inc_by(["mail"], 2.0);
    seconds.observe([], 0.5);
    seconds.time([], || ());
    metrics.flush();
    fake.assert_incremented_by("jobs_total", &[("queue", "mail")], 2.0);
    fake.assert_observed_times("seconds", &[], 2);
    assert_eq!(metrics.render().unwrap(), "");
    fails("counter [jobs_total] cannot go down", || {
        jobs.inc_by(["mail"], -1.0);
    });
}

#[cfg(feature = "redis")]
#[test]
fn a_name_is_either_local_or_shared() {
    let fake = Metrics::fake();
    let metrics = fake.metrics();
    metrics.counter("jobs_total", "Jobs", []);
    fails("metric [jobs_total] is already defined differently", || {
        metrics.shared_counter("jobs_total", "Jobs", []);
    });
    metrics.shared_histogram("seconds", "Seconds", [], &[]);
    fails("metric [seconds] is already defined differently", || {
        metrics.histogram("seconds", "Seconds", [], &[]);
    });
}
