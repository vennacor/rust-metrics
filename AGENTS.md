# Working on rust-metrics

This library follows [metrics-spec](https://github.com/vennacor/metrics-spec),
the standard shared by Vennacor's metrics libraries. It is the Rust one.

- Before changing metric behavior or stored data, read its
  [AGENTS.md](https://github.com/vennacor/metrics-spec/blob/main/AGENTS.md),
  [interface.md](https://github.com/vennacor/metrics-spec/blob/main/interface.md) and
  [redis-layout.md](https://github.com/vennacor/metrics-spec/blob/main/redis-layout.md).
- Change the standard there first, then this library.
- The blocks marked `rust` in `README.md` are compiled and run by
  `cargo test --all-features`, those marked `no_run` only compiled.
