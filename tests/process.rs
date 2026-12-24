#![cfg(target_os = "linux")]

use vennacor_metrics::Metrics;
use vennacor_metrics::prometheus::process_collector::ProcessCollector;
use vennacor_metrics::prometheus::{Gauge, Registry};

fn samples(text: &str, name: &str) -> usize {
    text.lines()
        .filter(|line| line.split(' ').next() == Some(name))
        .count()
}

#[test]
fn renders_process_metrics_without_the_namespace() {
    let metrics = Metrics::builder("app").process_metrics().build().unwrap();
    let text = metrics.render().unwrap();

    assert_eq!(samples(&text, "process_resident_memory_bytes"), 1, "{text}");
    assert!(!text.contains("app_process"), "{text}");
}

#[test]
fn keeps_the_process_metrics_a_registry_already_has() {
    let registry = Registry::new();
    registry
        .register(Box::new(ProcessCollector::for_self()))
        .unwrap();
    let metrics = Metrics::builder("app")
        .registry(registry)
        .process_metrics()
        .build()
        .unwrap();
    let text = metrics.render().unwrap();

    assert_eq!(samples(&text, "process_cpu_seconds_total"), 1, "{text}");
}

#[test]
fn refuses_a_registry_with_another_metric_of_a_process_metrics_name() {
    let registry = Registry::new();
    let threads = Gauge::new("process_threads", "Threads").unwrap();
    registry.register(Box::new(threads)).unwrap();
    let refused = Metrics::builder("app")
        .registry(registry)
        .process_metrics()
        .build();

    assert!(refused.is_err());
}

#[test]
fn has_no_process_metrics_by_default() {
    let metrics = Metrics::builder("app").build().unwrap();
    assert_eq!(metrics.render().unwrap(), "");
}
