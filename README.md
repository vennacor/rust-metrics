# rust-metrics

Prometheus metrics that never break the app that records them. It builds on the
[`prometheus`](https://crates.io/crates/prometheus) crate, follows
[metrics-spec](https://github.com/vennacor/metrics-spec) and has a fake for tests.

## Install

It is not on crates.io yet, so add it from git:

```toml
[dependencies]
vennacor-metrics = { git = "https://github.com/vennacor/rust-metrics" }
```

It needs Rust 1.88 or newer. [Shared metrics](#shared-metrics) also need the `redis` feature:

```toml
vennacor-metrics = { git = "https://github.com/vennacor/rust-metrics", features = ["redis"] }
```

## Local metrics

Local metrics live in your process. Build one `Metrics` with your namespace, then define metrics on
it and record through the handles. Handles and `Metrics` are cheap to clone and work from any thread.

```rust
use vennacor_metrics::Metrics;

let metrics = Metrics::builder("mailer")
    .default_label("environment", "production")
    .build()
    .expect("valid metrics settings");

let jobs = metrics.counter("jobs_total", "Jobs", ["queue"]);
jobs.inc(["mail"]);
jobs.inc_by(["mail"], 2.0);

let open = metrics.gauge("open_connections", "Open connections", []);
open.inc([]);
open.dec([]);
open.set([], 3.0);

let seconds = metrics.histogram("send_seconds", "Time to send", ["provider"], &[0.1, 0.5, 1.0]);
seconds.observe(["ses"], 0.2);
let sent = seconds.time(["ses"], || "sent");
{
    let _timer = seconds.start(["ses"]); // observes when dropped, so it works in async code
}

let text = metrics.render().expect("metrics render");
assert!(text.contains("mailer_jobs_total{environment=\"production\",queue=\"mail\"} 3\n"));
```

An empty list of buckets means the default buckets. `default_buckets` changes them.

The number of labels is part of a metric's type, so a call with the wrong number does not compile:

```rust,compile_fail
# let metrics = vennacor_metrics::Metrics::builder("mailer").build().unwrap();
let jobs = metrics.counter("jobs_total", "Jobs", ["queue"]);
jobs.inc(["mail", "done"]);
```

Keep label values few. A user id or a full URL makes a new series each time, and local metrics have
no series limit. Label values are cut to 200 characters.

## Serving the metrics

There is no HTTP server here. Return `render()` from a route of your app, with `CONTENT_TYPE` as its
content type:

```rust
use vennacor_metrics::{CONTENT_TYPE, Error, Metrics};

fn metrics_route(metrics: &Metrics) -> Result<(&'static str, String), Error> {
    Ok((CONTENT_TYPE, metrics.render()?))
}
```

## Shared metrics

Shared counters and histograms add up in Redis or Valkey, together with those of other processes and
of apps that use another library of the standard. They need the `redis` feature.

```rust,no_run
use vennacor_metrics::{Metrics, Shared};

let metrics = Metrics::builder("mailer")
    .shared(
        Shared::new("redis://127.0.0.1:6379/0")
            .prefix("metrics:")
            .namespace("shop")
            .default_label("environment", "production")
            .max_series(1000),
    )
    .build()
    .expect("valid metrics settings");

let orders = metrics.shared_counter("orders_total", "Orders", ["status"]);
orders.inc(["paid"]);

let seconds = metrics.shared_histogram("order_seconds", "Time to order", ["status"], &[0.1, 1.0]);
seconds.observe(["paid"], 0.2);
```

Shared metrics use the namespace and default labels of `Shared`, not those of the builder. To add up
with another app, these must be the same in both:

- the Redis server and database number
- the prefix and the namespace
- the metric's name, type and label names, with the labels in the same order
- the names of the default labels, in the same order
- the buckets of a histogram
- the series limit: `max_series`, or `max_series_for` for one metric

A definition that differs from the stored one is reported, and its values are dropped. So are values
for new series once a metric has reached its limit.

`render()` does not contain shared metrics. Serving the shared totals is the job of the other app.

### When Redis is down

Recording never waits for Redis. It adds to totals in memory, and one background thread sends them
every second. While Redis cannot be reached, or refuses the login, the totals stay in memory and are
sent once it answers again.

Some values can still be lost:

- If the connection breaks while a group of up to 200 series is being sent, or the answer takes
  longer than a second, that group may have arrived. It is dropped and not sent again, so an outage
  can make the totals too low, never too high.
- Values that Redis refuses are dropped, for example when it is out of memory.
- What is still in memory when the process ends is lost.

`max_series` also limits what is kept in memory during an outage: new series over the limit are
dropped. With `max_series(0)` nothing limits it.

Reports say whether values were kept or dropped. They are `tracing` errors, as described under
[Mistakes and strict mode](#mistakes-and-strict-mode), and never a panic.

### Shutdown

`flush()` sends what was recorded so far and waits for that at most one second. If Redis is slow or
silent, it can return before the values are sent, and a process that exits then loses them. Dropping
the last `Metrics` and shared handle does the same as `flush()`, but a signal or
`std::process::exit` drops nothing. So call `flush()` at the end of `main` and before any other
exit, here on a signal with the `signal-hook` crate:

```rust,no_run
use signal_hook::{consts::SIGTERM, iterator::Signals};
use vennacor_metrics::{Metrics, Shared};

let metrics = Metrics::builder("mailer")
    .shared(Shared::new("redis://127.0.0.1:6379").namespace("shop"))
    .build()
    .expect("valid metrics settings");

let mut signals = Signals::new([SIGTERM]).expect("signal handler");
let on_signal = metrics.clone();
std::thread::spawn(move || {
    if signals.forever().next().is_some() {
        on_signal.flush();
        std::process::exit(0);
    }
});

// The app's work goes here.

metrics.flush();
```

`flush()` blocks its thread. In async code, run it where blocking is allowed, for example with
`tokio::task::spawn_blocking(move || metrics.flush()).await`. The same goes for dropping the last
handle.

### Not supported

- shared gauges
- Redis Cluster and Sentinel
- encrypted connections (`rediss://`)
- reading, pruning or wiping the shared totals

## Mistakes and strict mode

A mistake is, for example, a counter that goes down, a value that is not finite, or a second
definition of a name that differs from the first.

- With debug assertions, so by default in `cargo run` and `cargo test`, a mistake panics.
- Otherwise it is reported as a `tracing` error with the target `vennacor_metrics`, and the call does
  nothing. Each message is reported at most once an hour.

`strict(true)` or `strict(false)` on the builder overrides this. `build()` returns an error for an
invalid namespace, default label or default buckets, or if your registry already has some but not
all of the process metrics' names.

Your app needs a `tracing` subscriber, such as `tracing-subscriber`, or you will not see any report. An
app that uses `log` can turn on the `log` feature of `tracing` instead.

## Process metrics

`process_metrics()` adds the memory, CPU, thread and file descriptor metrics of the process. Their
names do not get your namespace. They exist only on Linux.

```rust
use vennacor_metrics::Metrics;

let metrics = Metrics::builder("mailer")
    .process_metrics()
    .build()
    .expect("valid metrics settings");
```

## An existing registry

If your app already has `prometheus` metrics, pass their registry, so one scrape has both. The
`prometheus` crate is re-exported as `vennacor_metrics::prometheus`.

```rust
use vennacor_metrics::{Metrics, prometheus::Registry};

let registry = Registry::new();
let metrics = Metrics::builder("mailer")
    .registry(registry.clone())
    .build()
    .expect("valid metrics settings");
```

A collector of your own in that registry must use handles created earlier. Nothing may define a new
metric on its thread while it collects, or the scrape hangs. That includes a `tracing` subscriber
that records metrics: define its metrics before the first scrape.

## Testing

`Metrics::fake()` remembers what was recorded. It is always strict, and has no namespace and no
default labels. Shared metrics work on it without settings and without Redis.

```rust
use vennacor_metrics::Metrics;

fn handle_job(metrics: &Metrics) {
    let jobs = metrics.counter("jobs_total", "Jobs", ["queue"]);
    jobs.inc(["mail"]);
}

let fake = Metrics::fake();
handle_job(fake.metrics());
fake.assert_incremented_by("jobs_total", &[("queue", "mail")], 1.0);
```

| Assertion | Passes when |
| --- | --- |
| `assert_incremented(name, labels)` | A counter or gauge was increased |
| `assert_incremented_by(name, labels, by)` | The increases add up to `by` |
| `assert_set(name, labels, value)` | The last `set` was to `value` |
| `assert_observed(name, labels)` | A histogram observed a value |
| `assert_observed_times(name, labels, times)` | It observed exactly `times` values |
| `assert_nothing_recorded()` | Nothing was recorded |

Give names without the namespace. Give any of the metric's labels, or `&[]` to match every series. An
assertion about a metric or label that does not exist fails.

## Demo

[`demo/`](demo/README.md) is a Django shop and a Rust worker that add up one counter through Redis.

## License

MIT. See the `LICENSE` file.
