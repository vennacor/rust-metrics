# Changelog

## Unreleased

- Local counters, gauges and histograms, with the number of labels checked by the compiler.
- Default labels, default buckets and timers.
- `render()` returns the Prometheus text.
- Mistakes panic in debug builds and are reported through `tracing` in release builds.
- Process metrics on Linux.
- Use of an existing `prometheus` registry.
- `Metrics::fake()` with assertions for tests.
- Shared counters and histograms in Redis or Valkey, behind the `redis` feature, and `flush()`.
- Shared values stay in memory while Redis cannot be reached and are sent when it answers again.
