#![cfg(target_os = "linux")]

use vennacor_metrics::Metrics;
use vennacor_metrics::prometheus::core::{Collector, Desc};
use vennacor_metrics::prometheus::process_collector::ProcessCollector;
use vennacor_metrics::prometheus::proto::MetricFamily;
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
        .registry(registry.clone())
        .process_metrics()
        .build();

    assert!(refused.is_err());
    assert_eq!(registry.gather().len(), 1);
}

struct Own(Vec<Gauge>);

impl Collector for Own {
    fn desc(&self) -> Vec<&Desc> {
        self.0.iter().flat_map(Collector::desc).collect()
    }

    fn collect(&self) -> Vec<MetricFamily> {
        self.0.iter().flat_map(Collector::collect).collect()
    }
}

#[test]
fn keeps_the_apps_own_collector_of_all_process_metrics() {
    let process = ProcessCollector::for_self();
    let names = process.desc().into_iter().map(|desc| &desc.fq_name);
    let own = names.map(|name| Gauge::new(name, "Own").unwrap()).collect();
    let registry = Registry::new();
    registry.register(Box::new(Own(own))).unwrap();
    Metrics::builder("app")
        .registry(registry.clone())
        .process_metrics()
        .build()
        .unwrap();

    let families = registry.gather();
    assert_eq!(families.len(), 7);
    assert!(families.iter().all(|family| family.help() == "Own"));
}

#[test]
fn has_no_process_metrics_by_default() {
    let metrics = Metrics::builder("app").build().unwrap();
    assert_eq!(metrics.render().unwrap(), "");
}
