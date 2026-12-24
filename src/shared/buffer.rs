use std::collections::{BTreeSet, HashMap};
use std::panic::{AssertUnwindSafe, catch_unwind};
use std::sync::{Arc, Condvar, Mutex, MutexGuard, PoisonError};
use std::thread;
use std::time::{Duration, SystemTime};

use super::send::{Entry, Outcome, Sender, Totals};
use super::{SharedMetric, Store, text};
use crate::definition::{Definition, Kind, cut};
use crate::fake::{Call, Calls, Op};
use crate::report::Reporter;

const SECOND: Duration = Duration::from_secs(1);
const GROUP: usize = 200;

pub(super) struct Buffer {
    pub(super) store: Store,
    pub(super) reporter: Arc<Reporter>,
    state: Mutex<State>,
    wake: Condvar,
    done: Condvar,
}

#[derive(Default)]
pub(super) struct State {
    pub(super) metrics: Vec<Held>,
    requested: u64,
    finished: u64,
    rounds: u64,
    started: bool,
    closed: bool,
}

pub(super) struct Held {
    metric: Arc<SharedMetric>,
    accepted: usize,
    pub(super) series: HashMap<String, Series>,
}

#[derive(Default)]
pub(super) struct Series {
    pub(super) accepted: Option<u64>,
    pub(super) sending: bool,
    pub(super) totals: Option<Totals>,
}

enum Refused {
    Full,
    TooLarge,
    NoThread,
}

struct Round {
    number: u64,
    requested: u64,
    last: bool,
    names: Vec<(usize, String)>,
}

impl Held {
    fn add(&mut self, member: String, value: f64, buckets: Option<&[f64]>) -> Result<(), Refused> {
        let limit = self.metric.limit;
        let others = self.series.len() - self.accepted;
        if limit > 0 && others >= limit && !self.series.contains_key(&member) {
            return Err(Refused::Full);
        }
        let series = self.series.entry(member).or_default();
        let totals = series.totals.get_or_insert_with(|| match buckets {
            Some(bounds) => Totals::Histogram {
                buckets: vec![0; bounds.len() + 1],
                sum: 0.0,
            },
            None => Totals::Counter(0.0),
        });
        let (Totals::Counter(total) | Totals::Histogram { sum: total, .. }) = totals;
        let sum = *total + value;
        if !sum.is_finite() {
            return Err(Refused::TooLarge);
        }
        *total = sum;
        if let (Totals::Histogram { buckets, .. }, Some(bounds)) = (totals, buckets) {
            buckets[bounds.partition_point(|bound| *bound < value)] += 1;
        }
        Ok(())
    }

    fn accept(&mut self, member: &str, number: Option<u64>) {
        if let Some(series) = self.series.get_mut(member) {
            self.accepted -= usize::from(series.accepted.is_some());
            self.accepted += usize::from(number.is_some());
            series.accepted = number;
        }
    }

    fn forget_pruned(&mut self) {
        let excess = self.accepted.saturating_sub(self.metric.limit);
        if excess == 0 {
            return;
        }
        let accepted = |(member, held): (&String, &Series)| Some((held.accepted?, member.clone()));
        let mut oldest: Vec<_> = self.series.iter().filter_map(accepted).collect();
        oldest.sort_unstable();
        for (_, member) in &oldest[..excess] {
            self.accept(member, None);
            self.remove_unused(member);
        }
    }

    fn remove_unused(&mut self, member: &str) {
        let unused = |series: &Series| {
            series.accepted.is_none() && !series.sending && series.totals.is_none()
        };
        if self.series.get(member).is_some_and(unused) {
            self.series.remove(member);
        }
    }
}

impl Buffer {
    pub(super) fn state(&self) -> MutexGuard<'_, State> {
        self.state.lock().unwrap_or_else(PoisonError::into_inner)
    }

    fn add(
        self: &Arc<Self>,
        metric: usize,
        member: String,
        value: f64,
        buckets: Option<&[f64]>,
    ) -> Result<(), Refused> {
        let mut state = self.state();
        if !state.started {
            let buffer = self.clone();
            thread::Builder::new()
                .name("vennacor-metrics".to_owned())
                .spawn(move || buffer.run())
                .map_err(|_| Refused::NoThread)?;
            state.started = true;
        }
        state.metrics[metric].add(member, value, buckets)
    }

    fn run(&self) {
        let mut sender = Sender::new(self.store.client.clone(), self.store.timeout);
        loop {
            let round = self.next();
            let kept = |reason: &str| {
                if round.last {
                    dropped(reason)
                } else {
                    format!("could not store shared metrics yet: {reason}")
                }
            };
            let mut messages = BTreeSet::new();
            let mut groups = round.names.chunks(GROUP);
            while let Some(names) = groups.next() {
                let connection = match sender.ready() {
                    Ok(connection) => connection,
                    Err(reason) => {
                        messages.insert(kept(&reason));
                        break;
                    }
                };
                let (metrics, entries) = self.take(names);
                let sent = sender.send(connection, &entries, self.unix());
                let failure = sent.as_ref().err().cloned();
                messages.extend(self.settle(round.number, &entries, &metrics, sent.ok()));
                if let Some(reason) = failure {
                    messages.insert(dropped(&reason));
                    if groups.len() > 0 {
                        messages.insert(kept(&reason));
                    }
                    break;
                }
            }

            for message in messages {
                // A subscriber that panics must not end this thread.
                let _ = catch_unwind(AssertUnwindSafe(|| self.reporter.report(message)));
            }
            self.state().finished = round.requested;
            self.done.notify_all();
            if round.last {
                return;
            }
        }
    }

    fn unix(&self) -> u64 {
        let now = || SystemTime::now().duration_since(SystemTime::UNIX_EPOCH);
        let system = || now().unwrap_or_default().as_secs();
        self.store.now.unwrap_or_else(system)
    }

    fn next(&self) -> Round {
        let (mut state, _) = self
            .wake
            .wait_timeout_while(self.state(), SECOND, |state| {
                state.requested == state.finished && !state.closed
            })
            .unwrap_or_else(PoisonError::into_inner);
        state.rounds += 1;
        let names = state.metrics.iter().enumerate().flat_map(|(index, held)| {
            let waiting = held.series.iter().filter(|(_, held)| held.totals.is_some());
            waiting.map(move |(member, _)| (index, member.clone()))
        });
        Round {
            number: state.rounds,
            requested: state.requested,
            last: state.closed,
            names: names.collect(),
        }
    }

    fn take(&self, names: &[(usize, String)]) -> (Vec<usize>, Vec<Entry>) {
        let mut state = self.state();
        let take = |(index, member): &(usize, String)| {
            let held = &mut state.metrics[*index];
            let series = held.series.get_mut(member)?;
            let totals = series.totals.take()?;
            series.sending = true;
            let entry = Entry {
                metric: held.metric.clone(),
                member: member.clone(),
                totals,
            };
            Some((*index, entry))
        };
        names.iter().filter_map(take).unzip()
    }

    fn settle(
        &self,
        number: u64,
        entries: &[Entry],
        metrics: &[usize],
        outcomes: Option<Vec<Outcome>>,
    ) -> Vec<String> {
        let mut messages = Vec::new();
        let mut state = self.state();
        for (index, outcome) in outcomes.into_iter().flatten().enumerate() {
            let entry = &entries[index];
            let name = &entry.metric.name;
            let problem = match outcome {
                Outcome::Stored => None,
                Outcome::Limit => Some(full(&entry.metric)),
                Outcome::Differs => Some(format!(
                    "dropped values of metric [{name}]: it differs from the stored definition"
                )),
                Outcome::Layout(reason) => Some(dropped(&reason)),
                Outcome::Failed(reason) => {
                    Some(format!("dropped values of metric [{name}]: {reason}"))
                }
            };
            let counted = problem.is_none() && entry.metric.limit > 0;
            state.metrics[metrics[index]].accept(&entry.member, counted.then_some(number));
            messages.extend(problem);
        }
        for (entry, metric) in entries.iter().zip(metrics) {
            let held = &mut state.metrics[*metric];
            if let Some(series) = held.series.get_mut(&entry.member) {
                series.sending = false;
            }
            held.remove_unused(&entry.member);
        }
        for metric in metrics {
            state.metrics[*metric].forget_pruned();
        }
        messages
    }

    fn finish(&self, mut state: MutexGuard<'_, State>) {
        if !state.started {
            return;
        }
        state.requested += 1;
        let wanted = state.requested;
        self.wake.notify_all();
        drop(
            self.done
                .wait_timeout_while(state, SECOND, |state| state.finished < wanted),
        );
    }
}

fn dropped(reason: &str) -> String {
    format!("dropped shared metrics: {reason}")
}

fn full(metric: &SharedMetric) -> String {
    format!(
        "dropped a new series of metric [{}]: it has reached its limit of {} series",
        metric.name, metric.limit
    )
}

pub(crate) struct Guard(pub(super) Arc<Buffer>);

impl Guard {
    pub(crate) fn new(store: Store, reporter: Arc<Reporter>) -> Self {
        Self(Arc::new(Buffer {
            store,
            reporter,
            state: Mutex::default(),
            wake: Condvar::new(),
            done: Condvar::new(),
        }))
    }

    pub(crate) fn store(&self) -> &Store {
        &self.0.store
    }

    pub(crate) fn flush(&self) {
        self.0.finish(self.0.state());
    }
}

impl Drop for Guard {
    fn drop(&mut self) {
        let mut state = self.0.state();
        state.closed = true;
        self.0.finish(state);
    }
}

enum Target {
    Store {
        guard: Arc<Guard>,
        index: usize,
        metric: Arc<SharedMetric>,
    },
    Fake(Arc<Calls>),
}

pub(crate) struct SharedInstrument {
    definition: Definition,
    reporter: Arc<Reporter>,
    target: Target,
}

impl SharedInstrument {
    pub(crate) fn stored(definition: Definition, guard: &Arc<Guard>) -> Self {
        let store = guard.store();
        let limit = store.limits.get(&definition.key).unwrap_or(&store.limit);
        let metric = Arc::new(SharedMetric::new(&definition, &store.prefix, *limit));
        let mut state = guard.0.state();
        state.metrics.push(Held {
            metric: metric.clone(),
            accepted: 0,
            series: HashMap::new(),
        });
        Self {
            definition,
            reporter: guard.0.reporter.clone(),
            target: Target::Store {
                guard: guard.clone(),
                index: state.metrics.len() - 1,
                metric,
            },
        }
    }

    pub(crate) fn fake(definition: Definition, reporter: Arc<Reporter>, calls: Arc<Calls>) -> Self {
        Self {
            definition,
            reporter,
            target: Target::Fake(calls),
        }
    }

    #[track_caller]
    pub(crate) fn record(&self, op: Op, labels: &[&str], value: f64) {
        let definition = &self.definition;
        if let Err(message) = definition.check(value) {
            return self.reporter.mistake(message);
        }
        let (guard, index, metric) = match &self.target {
            Target::Fake(calls) => return calls.add(Call::new(op, definition, labels, value)),
            Target::Store {
                guard,
                index,
                metric,
            } => (guard, *index, metric),
        };
        let defaults = definition.defaults.iter().map(|(_, value)| value.as_str());
        let member = text::labels(labels.iter().map(|value| cut(value)).chain(defaults));
        let buckets = (definition.kind == Kind::Histogram).then_some(&definition.buckets[..]);
        match guard.0.add(index, member, value, buckets) {
            Ok(()) => {}
            Err(Refused::Full) => self.reporter.report(full(metric)),
            Err(Refused::TooLarge) => self.reporter.mistake(format!(
                "metric [{}] cannot add a value this large",
                definition.key
            )),
            Err(Refused::NoThread) => self
                .reporter
                .report(dropped("the thread that stores them could not start")),
        }
    }
}
