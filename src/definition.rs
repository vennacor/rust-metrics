use std::collections::HashMap;

use prometheus::Opts;

const LONGEST_VALUE: usize = 200;

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum Kind {
    Counter,
    Gauge,
    Histogram,
}

#[derive(Clone, Debug)]
pub(crate) struct Definition {
    pub(crate) kind: Kind,
    pub(crate) key: String,
    pub(crate) name: String,
    pub(crate) help: String,
    pub(crate) labels: Vec<String>,
    pub(crate) defaults: Vec<(String, String)>,
    pub(crate) buckets: Vec<f64>,
}

impl Definition {
    pub(crate) fn new(
        kind: Kind,
        namespace: &str,
        name: &str,
        help: &str,
        labels: &[&str],
        defaults: &[(String, String)],
        buckets: Vec<f64>,
    ) -> Result<Definition, String> {
        let full_name = if namespace.is_empty() {
            name.to_owned()
        } else {
            format!("{namespace}_{name}")
        };
        if !is_metric_name(name) || !is_metric_name(&full_name) {
            return Err(format!("invalid metric name [{name}]"));
        }

        for (index, label) in labels.iter().enumerate() {
            if !is_label_name(label) {
                return Err(format!("metric [{name}]: invalid label name [{label}]"));
            }
            if labels[..index].contains(label) {
                return Err(format!("metric [{name}]: label [{label}] is listed twice"));
            }
            if defaults.iter().any(|(default, _)| default == label) {
                return Err(format!(
                    "metric [{name}]: label [{label}] is also a default label"
                ));
            }
        }

        if kind == Kind::Histogram {
            let mut names = defaults.iter().map(|(name, _)| name.as_str());
            if labels.contains(&"le") || names.any(|name| name == "le") {
                return Err(format!("histogram [{name}] cannot use the label [le]"));
            }
            if !are_buckets(&buckets) {
                return Err(format!(
                    "histogram [{name}]: buckets must be finite and ascending"
                ));
            }
        }

        Ok(Definition {
            kind,
            key: name.to_owned(),
            name: full_name,
            help: help.to_owned(),
            labels: labels.iter().map(|&label| label.to_owned()).collect(),
            defaults: defaults.to_vec(),
            buckets,
        })
    }

    pub(crate) fn matches(&self, other: &Definition) -> bool {
        self.kind == other.kind && self.labels == other.labels && self.buckets == other.buckets
    }

    pub(crate) fn check(&self, value: f64) -> Result<(), String> {
        let key = &self.key;
        if !value.is_finite() {
            return Err(format!("metric [{key}] only takes finite numbers"));
        }
        if self.kind == Kind::Counter && value < 0.0 {
            return Err(format!("counter [{key}] cannot go down"));
        }
        Ok(())
    }

    pub(crate) fn local_help(&self) -> &str {
        if self.help.is_empty() {
            &self.name
        } else {
            &self.help
        }
    }

    pub(crate) fn options(&self, values: &[String]) -> Opts {
        let own = self.labels.iter().cloned().zip(values.iter().cloned());
        let labels: HashMap<_, _> = self.defaults.iter().cloned().chain(own).collect();
        Opts::new(&self.name, self.local_help()).const_labels(labels)
    }
}

pub(crate) fn is_metric_name(name: &str) -> bool {
    !name.starts_with(|first: char| first.is_ascii_digit())
        && !name.is_empty()
        && name
            .chars()
            .all(|c| c.is_ascii_alphanumeric() || c == '_' || c == ':')
}

pub(crate) fn is_label_name(name: &str) -> bool {
    is_metric_name(name) && !name.contains(':') && !name.starts_with("__")
}

pub(crate) fn check_default_labels(labels: &[(String, String)], what: &str) -> Result<(), String> {
    for (index, (name, _)) in labels.iter().enumerate() {
        if !is_label_name(name) {
            return Err(format!("invalid {what} name [{name}]"));
        }
        if labels[..index].iter().any(|(other, _)| other == name) {
            return Err(format!("{what} [{name}] is set twice"));
        }
    }
    Ok(())
}

pub(crate) fn are_buckets(buckets: &[f64]) -> bool {
    buckets.iter().all(|bound| bound.is_finite()) && buckets.is_sorted_by(|a, b| a < b)
}

pub(crate) fn cut(value: &str) -> &str {
    match value.char_indices().nth(LONGEST_VALUE) {
        Some((end, _)) => &value[..end],
        None => value,
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn define(
        kind: Kind,
        namespace: &str,
        name: &str,
        labels: &[&str],
        defaults: &[&str],
        buckets: &[f64],
    ) -> Result<Definition, String> {
        let defaults: Vec<_> = defaults
            .iter()
            .map(|name| (name.to_string(), "test".to_owned()))
            .collect();
        Definition::new(
            kind,
            namespace,
            name,
            "Help",
            labels,
            &defaults,
            buckets.to_vec(),
        )
    }

    #[track_caller]
    fn refused(result: Result<Definition, String>, expected: &str) {
        let message = result.expect_err("the definition should be refused");
        assert!(message.contains(expected), "{message}");
    }

    #[test]
    fn accepts_valid_names() {
        let named = |namespace, name| {
            let definition = define(Kind::Counter, namespace, name, &[], &[], &[]).unwrap();
            (definition.key, definition.name)
        };
        let pair = |key: &str, name: &str| (key.to_owned(), name.to_owned());

        assert_eq!(
            named("app", "jobs_total"),
            pair("jobs_total", "app_jobs_total")
        );
        assert_eq!(named("app", "a:b"), pair("a:b", "app_a:b"));
        assert_eq!(named("", "jobs_total"), pair("jobs_total", "jobs_total"));
    }

    #[test]
    fn refuses_invalid_names() {
        for name in ["", "1a", "a-b", "é"] {
            for namespace in ["", "app"] {
                refused(
                    define(Kind::Counter, namespace, name, &[], &[], &[]),
                    "invalid metric name",
                );
            }
        }
        refused(
            define(Kind::Counter, "1x", "jobs", &[], &[], &[]),
            "invalid metric name",
        );
    }

    #[test]
    fn refuses_invalid_labels() {
        for label in ["", "1a", "a-b", "a:b", "__a"] {
            refused(
                define(Kind::Counter, "app", "jobs", &[label], &[], &[]),
                "invalid label name",
            );
        }
        refused(
            define(Kind::Counter, "app", "jobs", &["queue", "queue"], &[], &[]),
            "label [queue] is listed twice",
        );
        refused(
            define(
                Kind::Counter,
                "app",
                "jobs",
                &["environment"],
                &["environment"],
                &[],
            ),
            "label [environment] is also a default label",
        );
    }

    #[test]
    fn refuses_le_only_on_a_histogram() {
        for (labels, defaults) in [(&["le"][..], &[][..]), (&[], &["le"])] {
            refused(
                define(Kind::Histogram, "app", "seconds", labels, defaults, &[1.0]),
                "cannot use the label [le]",
            );
            for kind in [Kind::Counter, Kind::Gauge] {
                define(kind, "app", "jobs", labels, defaults, &[]).unwrap();
            }
        }
    }

    #[test]
    fn refuses_buckets_that_do_not_ascend() {
        for buckets in [[1.0, 1.0], [2.0, 1.0], [1.0, f64::INFINITY]] {
            refused(
                define(Kind::Histogram, "app", "seconds", &[], &[], &buckets),
                "buckets must be finite and ascending",
            );
        }
        refused(
            define(Kind::Histogram, "app", "seconds", &[], &[], &[f64::NAN]),
            "buckets must be finite and ascending",
        );
    }

    #[test]
    fn cuts_by_character() {
        let longest = "😀".repeat(200);
        assert_eq!(cut(&longest), longest);
        assert_eq!(cut(&format!("{longest}😀")), longest);
        assert_eq!(cut("mail"), "mail");
    }
}
