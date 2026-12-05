//! What the hot path writes, which is nothing, and what it counts, which is
//! cheap.
//!
//! v1 wrote one trace row per decision through a `calls` queue, in the same
//! transaction as the ack, and one meter event per admission. v2 has no ack and
//! no calls queue: the hot path writes one KV batch and one transaction, and
//! that is the entire budget. Everything here is either an `AtomicU64` or a
//! bounded in-process ring.
//!
//! Prod, 2026-08-21, one hour: v1 made ~275,000 "is there work?" calls
//! (`log_has_pending_v1` 138,656, `log_pop_specific_v1` 86,927, depth 39,505,
//! streams state 9,949) to move messages **963** times. 285 polls per relay.
//! Nothing was broken; that is what the observability of the old design cost
//! while idle, and idle is most of the time.

use std::collections::{HashMap, VecDeque};
use std::sync::atomic::{AtomicU64, Ordering};
use std::time::{Duration, Instant};

use parking_lot::RwLock;
use serde_json::{json, Value};

/// Per stage, lifetime, per replica.
///
/// `forwarded / commits` remains **the** number that explains a stage's
/// throughput: the destination partition takes one row lock per transaction
/// whoever holds it, so items-per-transaction is the multiplier on everything
/// the workers do in parallel. In v1 it sat near 1; here it should sit near the
/// batch.
#[derive(Debug, Default)]
pub struct StageCounters {
    pub observation: Option<std::sync::Arc<crate::observation::Observation>>,
    pub popped: AtomicU64,
    pub admitted: AtomicU64,
    /// Batches where a refusal cut the batch short and the tail was left
    /// unacked, in order, for the next claim.
    pub deferred: AtomicU64,
    /// In-handler sleeps: the budget said "not yet" and the wait was short
    /// enough to hold the lease through.
    pub parked: AtomicU64,
    /// Returns without an ack: the wait was long, so the lease was allowed to
    /// lapse and the batch to be redelivered. Queen charges no retry budget on
    /// lease expiry, so this costs nothing and cannot dead-letter waiting work.
    pub released: AtomicU64,
    pub forwarded: AtomicU64,
    pub commits: AtomicU64,
    /// Batches found already partly forwarded, and settled one item at a time
    /// instead. Should be zero; it is here because "should be" is not a
    /// measurement, and a recovery path nobody can see is one nobody knows ran.
    pub duplicates: AtomicU64,
    /// Times a Watch claim over several partitions was refused and cut in half,
    /// to get the partition responsible out of the others' way. Like
    /// `duplicates`, it should stay near zero.
    pub splits: AtomicU64,
    /// Messages on a shared interior queue that belong to another path: acked,
    /// never charged, never forwarded.
    pub foreign: AtomicU64,
    /// Items whose caller's `_gate.deadline` had passed: acked, never charged,
    /// never forwarded, because nobody was waiting for the reply.
    pub expired: AtomicU64,
    /// Items that could never be admitted (a declared cost above the node's
    /// ceiling), nacked with a reason so they reach the DLQ rather than parking
    /// the head of a partition for ever.
    pub deadlettered: AtomicU64,
    /// Cost units admitted, so the console can divide by `admitted` and get the
    /// measured weight of an item.
    pub cost: AtomicU64,
    /// Charges that MAY have been spent with nothing left that knows it: a kv
    /// call that failed after the broker had already committed it — a read
    /// timeout, a dropped connection, a proxy 502.
    ///
    /// It cannot be compensated. A blind refund is unsound for the same reason
    /// `min: 0` was (see `budget::Budgets::refund`): `incr(-D)` cannot tell our
    /// own charge from another worker's traffic, so giving it back on a guess
    /// would hand out budget in the case where the call never landed. What is
    /// available is to COUNT it, so a broker that is dropping responses shows up
    /// as a number rather than as a limiter that quietly admits less than it
    /// should.
    pub leaked: AtomicU64,
    /// Times this stage was found WEDGED: the broker refusing the ack that
    /// would advance the cursor, at a claim head that never moves, so the same
    /// batch comes back for ever.
    ///
    /// It is here because the 2026-09-02 incident had no number of its own. A
    /// stage whose group had been seeded at the head of another path's twelve-
    /// day-old backlog could not ack a single frame — `log_txns` no longer held
    /// the hashes — and every figure the console could show said something else:
    /// `released` (which is ordinary pacing), `popped` (which was climbing), and
    /// worst of all `waitingForBudget`, which named a counter that was not the
    /// problem. Counted once per escalation, not once per refusal.
    pub wedged: AtomicU64,
}

impl StageCounters {
    pub fn observe(&self, items: u64, cost: u64) {
        if let Some(recorder) = &self.observation {
            recorder.record(crate::now_ms(), items, cost);
        }
    }
    /// Record admitted cost without wrapping or losing concurrent updates.
    pub fn add_cost(&self, cost: u64) {
        // A CAS loop keeps this compatible with the workspace's Rust 1.88 MSRV.
        let mut current = self.cost.load(Ordering::Relaxed);
        loop {
            match self.cost.compare_exchange_weak(
                current,
                current.saturating_add(cost),
                Ordering::Relaxed,
                Ordering::Relaxed,
            ) {
                Ok(_) => return,
                Err(value) => current = value,
            }
        }
    }

    pub fn view(&self) -> Value {
        let g = |a: &AtomicU64| a.load(Ordering::Relaxed);
        let forwarded = g(&self.forwarded);
        let commits = g(&self.commits);
        json!({
            "popped": g(&self.popped),
            "admitted": g(&self.admitted),
            "deferred": g(&self.deferred),
            "parked": g(&self.parked),
            "released": g(&self.released),
            "forwarded": forwarded,
            "commits": commits,
            "duplicates": g(&self.duplicates),
            "foreign": g(&self.foreign),
            "expired": g(&self.expired),
            "deadlettered": g(&self.deadlettered),
            "leaked": g(&self.leaked),
            "wedged": g(&self.wedged),
            "splits": g(&self.splits),
            "costAdmitted": g(&self.cost),
            // The ratio, computed here so nobody has to remember which two
            // numbers explain a stage's throughput.
            "itemsPerCommit": if commits == 0 { Value::Null } else { json!(forwarded as f64 / commits as f64) },
        })
    }

    pub fn bump(&self, f: impl Fn(&Self) -> &AtomicU64, n: u64) {
        f(self).fetch_add(n, Ordering::Relaxed);
    }
}

/// Consecutive live backlog samples for the overview's `saturating` state.
/// A growth observation is held across a few console polls so the state does
/// not flicker between the depth cache's refreshes.
const SATURATING_HOLD: Duration = Duration::from_secs(15);

#[derive(Debug)]
struct BacklogSample {
    depth: u64,
    /// Whether the PREVIOUS sample was already higher than the one before it.
    /// One reading above the last is queue jitter — a backlog that never sits
    /// at zero oscillates between polls — and latching on it holds a healthy
    /// graph in "needs attention" for ever. Two in a row is the shortest
    /// sequence that can distinguish a rise from a wobble.
    rising: bool,
    growing_until: Option<Instant>,
}

#[derive(Default)]
pub struct BacklogTrends {
    samples: RwLock<HashMap<String, BacklogSample>>,
}

impl BacklogTrends {
    pub fn sample(&self, graph: &str, depth: u64) -> bool {
        self.sample_at(graph, depth, Instant::now())
    }

    /// Forget the graphs that are gone. Nothing else removes an entry, and the
    /// key is a graph name, so without this a deployment that declares and
    /// deletes graphs grows this map for the life of the process.
    pub fn retain(&self, live: &std::collections::HashSet<String>) {
        let mut samples = self.samples.write();
        if samples.len() > live.len() {
            samples.retain(|graph, _| live.contains(graph));
        }
    }

    fn sample_at(&self, graph: &str, depth: u64, now: Instant) -> bool {
        let mut samples = self.samples.write();
        let Some(previous) = samples.get_mut(graph) else {
            samples.insert(
                graph.to_string(),
                BacklogSample {
                    depth,
                    rising: false,
                    growing_until: None,
                },
            );
            return false;
        };

        let up = depth > previous.depth;
        if up && previous.rising {
            previous.growing_until = Some(now + SATURATING_HOLD);
        } else if depth < previous.depth || depth == 0 {
            previous.growing_until = None;
        }
        previous.rising = up;
        previous.depth = depth;
        previous.growing_until.is_some_and(|until| until > now)
    }
}

/// One refusal, kept.
///
/// **Denials only.** An admission is counted and never traced: it is the common
/// case and the uninteresting one, and v1's own trace stream was refusals in
/// practice despite documenting sampling. What is lost against v1 is the
/// estimate-versus-actual cost comparison, which had no source once the ack
/// went away — recorded in the design's §16.5 rather than smuggled through.
#[derive(Debug, Clone)]
pub struct Trace {
    pub at: i64,
    pub application: String,
    pub graph: String,
    pub node: String,
    pub path: String,
    pub op: String,
    pub outcome: &'static str,
    pub budget_id: Option<String>,
}

impl Trace {
    pub fn view(&self) -> Value {
        json!({
            "at": self.at,
            "application": self.application,
            // The console's column is still called `target`; a node IS one.
            "target": format!("{}.{}", self.graph, self.node),
            "graph": self.graph,
            "node": self.node,
            "path": self.path,
            "op": self.op,
            "outcome": self.outcome,
            // Durable traces have always used the schema/API spelling. Keep the
            // former live-only camelCase alias for one compatibility window.
            "budget_id": self.budget_id,
            "budgetId": self.budget_id,
        })
    }
}

/// Bounded, drop-oldest. 500 is a page of console, not a log.
pub const TRACE_RING: usize = 500;

#[derive(Default)]
pub struct Traces {
    ring: RwLock<VecDeque<Trace>>,
}

impl Traces {
    pub fn push(&self, t: Trace) {
        let mut r = self.ring.write();
        if r.len() >= TRACE_RING {
            r.pop_front();
        }
        r.push_back(t);
    }

    pub fn recent(&self, outcome: Option<&str>, limit: usize) -> Vec<Trace> {
        self.ring
            .read()
            .iter()
            .rev()
            .filter(|t| outcome.is_none_or(|o| t.outcome == o))
            .take(limit)
            .cloned()
            .collect()
    }

    /// Take everything, for the periodic flush to history.
    pub fn drain(&self) -> Vec<Trace> {
        std::mem::take(&mut *self.ring.write())
            .into_iter()
            .collect()
    }

    /// Put a failed durable flush back before anything recorded while the write
    /// was in flight. The ring remains bounded and drops its oldest entries.
    pub fn restore(&self, rows: Vec<Trace>) {
        let mut ring = self.ring.write();
        for row in rows.into_iter().rev() {
            ring.push_front(row);
        }
        while ring.len() > TRACE_RING {
            ring.pop_front();
        }
    }

    pub fn len(&self) -> usize {
        self.ring.read().len()
    }

    pub fn is_empty(&self) -> bool {
        self.len() == 0
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn admitted_cost_saturates_instead_of_wrapping() {
        let counters = StageCounters::default();
        counters.add_cost(0);
        assert_eq!(counters.view()["costAdmitted"], 0);
        counters.add_cost(u64::MAX - 1);
        counters.add_cost(2);
        assert_eq!(counters.view()["costAdmitted"], u64::MAX);
        counters.add_cost(1);
        assert_eq!(counters.view()["costAdmitted"], u64::MAX);
    }

    #[test]
    fn concurrent_admissions_preserve_every_cost_update() {
        let counters = StageCounters::default();
        let start = std::sync::Barrier::new(8);
        std::thread::scope(|scope| {
            for cost in 1..=8 {
                let counters = &counters;
                let start = &start;
                scope.spawn(move || {
                    start.wait();
                    for _ in 0..1_000 {
                        counters.add_cost(cost);
                    }
                });
            }
        });
        assert_eq!(counters.view()["costAdmitted"], 36_000);
    }

    fn trace(at: i64) -> Trace {
        Trace {
            at,
            application: "a".into(),
            graph: "g".into(),
            node: "n".into(),
            path: "p".into(),
            op: String::new(),
            outcome: "denied",
            budget_id: Some("b".into()),
        }
    }

    #[test]
    fn a_failed_trace_flush_returns_before_newer_rows() {
        let traces = Traces::default();
        traces.push(trace(1));
        traces.push(trace(2));
        let failed = traces.drain();
        traces.push(trace(3));

        traces.restore(failed);
        let recent: Vec<i64> = traces.recent(None, 3).iter().map(|t| t.at).collect();
        assert_eq!(recent, vec![3, 2, 1]);
    }

    #[test]
    fn backlog_growth_is_held_but_drain_clears_it_immediately() {
        let trends = BacklogTrends::default();
        let now = Instant::now();

        assert!(!trends.sample_at("app/g", 3, now));
        assert!(!trends.sample_at("app/g", 5, now + Duration::from_secs(1)));
        assert!(trends.sample_at("app/g", 7, now + Duration::from_secs(2)));
        assert!(trends.sample_at("app/g", 7, now + Duration::from_secs(6)));
        assert!(!trends.sample_at("app/g", 4, now + Duration::from_secs(7)));
        assert!(!trends.sample_at("app/g", 0, now + Duration::from_secs(8)));
    }

    #[test]
    fn a_growth_latch_expires_without_another_increase() {
        let trends = BacklogTrends::default();
        let now = Instant::now();

        assert!(!trends.sample_at("app/g", 1, now));
        assert!(!trends.sample_at("app/g", 2, now + Duration::from_secs(1)));
        assert!(trends.sample_at("app/g", 3, now + Duration::from_secs(2)));
        assert!(!trends.sample_at("app/g", 3, now + Duration::from_secs(18)));
    }

    /// A busy graph's backlog is never zero and never still. One reading above
    /// the last is the normal shape of a queue that is being drained as fast as
    /// it fills, and it must not pin the graph in "needs attention".
    #[test]
    fn an_oscillating_backlog_is_not_saturating() {
        let trends = BacklogTrends::default();
        let now = Instant::now();

        let mut at = now;
        for (i, depth) in [100, 120, 100, 120, 100, 120, 100].into_iter().enumerate() {
            at = now + Duration::from_secs(i as u64);
            assert!(
                !trends.sample_at("app/g", depth, at),
                "sample {i} at depth {depth} latched on jitter"
            );
        }
        // A real rise still shows, on the second consecutive increase.
        assert!(!trends.sample_at("app/g", 130, at + Duration::from_secs(1)));
        assert!(trends.sample_at("app/g", 160, at + Duration::from_secs(2)));
    }

    #[test]
    fn a_graph_that_is_gone_is_forgotten() {
        let trends = BacklogTrends::default();
        trends.sample("app/kept", 1);
        trends.sample("app/gone", 1);

        trends.retain(&["app/kept".to_string()].into_iter().collect());
        assert_eq!(trends.samples.read().len(), 1);
        assert!(trends.samples.read().contains_key("app/kept"));
    }
}
