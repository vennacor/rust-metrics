use std::cell::Cell;
use std::collections::HashMap;
use std::sync::{Mutex, PoisonError};
use std::time::{Duration, Instant};

const INTERVAL: Duration = Duration::from_secs(60 * 60);
const MOST_MESSAGES: usize = 1000;

thread_local! {
    static REPORTING: Cell<bool> = const { Cell::new(false) };
}

struct Reporting;

impl Drop for Reporting {
    fn drop(&mut self) {
        REPORTING.set(false);
    }
}

pub(crate) struct Reporter {
    strict: bool,
    pub(crate) seen: Mutex<HashMap<String, Instant>>,
}

impl Reporter {
    pub(crate) fn new(strict: bool) -> Reporter {
        Reporter {
            strict,
            seen: Mutex::default(),
        }
    }

    #[track_caller]
    pub(crate) fn mistake(&self, message: String) {
        if self.strict {
            panic!("{message}");
        }
        self.report(message);
    }

    pub(crate) fn report(&self, message: String) {
        // A subscriber that makes a new mistake on every event would never return.
        if REPORTING.replace(true) {
            return;
        }
        let _reporting = Reporting;
        if self.due(&message, Instant::now()) {
            tracing::error!(target: "vennacor_metrics", "{message}");
        }
    }

    fn due(&self, message: &str, now: Instant) -> bool {
        let recent = |last: &Instant| now.saturating_duration_since(*last) < INTERVAL;
        let mut seen = self.seen.lock().unwrap_or_else(PoisonError::into_inner);
        if seen.get(message).is_some_and(recent) {
            return false;
        }
        if seen.len() >= MOST_MESSAGES {
            seen.retain(|_, last| recent(last));
            if seen.len() >= MOST_MESSAGES {
                return false;
            }
        }
        seen.insert(message.to_owned(), now);
        true
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    const MINUTE: Duration = Duration::from_secs(60);

    #[test]
    fn a_message_is_due_once_an_hour() {
        let reporter = Reporter::new(false);
        let start = Instant::now();

        assert!(reporter.due("a", start));
        assert!(!reporter.due("a", start + 59 * MINUTE));
        assert!(reporter.due("b", start + 59 * MINUTE));
        assert!(reporter.due("a", start + 60 * MINUTE));
        assert!(!reporter.due("a", start + 61 * MINUTE));
    }

    #[test]
    fn holds_a_limited_number_of_messages() {
        let reporter = Reporter::new(false);
        let start = Instant::now();
        let held = || reporter.seen.lock().unwrap().len();

        for number in 0..1500 {
            assert_eq!(reporter.due(&number.to_string(), start), number < 1000);
        }
        assert_eq!(held(), 1000);
        assert!(!reporter.due("0", start + MINUTE));

        assert!(reporter.due("new", start + 60 * MINUTE));
        assert_eq!(held(), 1);
    }
}
