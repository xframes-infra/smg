//! A lease follows the job through admission, execution and cleanup.
use std::{
    sync::{
        atomic::{AtomicBool, AtomicU64, Ordering},
        Arc,
    },
    time::{Duration, Instant},
};

use parking_lot::Mutex;
use smg_worker::{health::circuit_breaker::CircuitState, identity::basic::Worker};

#[derive(Clone, Copy, PartialEq, Eq, Debug)]
pub(crate) enum Api {
    Genesis,
    OpenAi,
    Realtime,
}

pub(super) const PROBE_INTERVAL: Duration = Duration::from_millis(250);
pub(super) const RELEASE_TIMEOUT: Duration = Duration::from_secs(90);
pub(super) const RECONCILE_COOLDOWN: Duration = Duration::from_secs(15);
const UNAVAILABLE: u64 = 0;
const IDLE: u64 = 1;
const LEASED: u64 = 2;
const DRAINING: u64 = 3;
const WORKER_BUSY: u64 = 4;
const UNKNOWN_JOB: u64 = 5;
const WARMING: u64 = 6;
const FAILED: u64 = 7;
const UNKNOWN_JOB_FREE_ONCE: u64 = 8;
const MASK: u64 = 15;

#[derive(Clone, Copy, Eq, PartialEq)]
pub(super) enum Health {
    Free,
    Busy,
    Warming,
    Failed,
    Unavailable,
}

pub(super) struct Slot {
    pub worker: Arc<dyn Worker>,
    pub resolution: String,
    pub api: Api,
    // Generation prevents a delayed probe from undoing a later acquire/release cycle.
    state: AtomicU64,
    pub listed: AtomicBool,
    times: Mutex<(Instant, Instant)>,
}

impl Slot {
    pub fn new(worker: Arc<dyn Worker>, resolution: String, api: Api) -> Self {
        let now = Instant::now();
        Self {
            worker,
            resolution,
            api,
            listed: AtomicBool::new(true),
            state: AtomicU64::new(UNAVAILABLE),
            times: Mutex::new((now, now)),
        }
    }

    pub fn registered(&self) -> bool {
        self.listed.load(Ordering::Acquire)
    }
    pub fn snapshot(&self) -> u64 {
        self.state.load(Ordering::Acquire)
    }
    fn last_idle(&self) -> Instant {
        self.times.lock().0
    }
    pub fn eligible(&self) -> bool {
        self.worker.is_healthy() && self.worker.circuit_breaker_state() == CircuitState::Closed
    }
    pub fn held(&self) -> bool {
        matches!(
            self.snapshot() & MASK,
            LEASED | DRAINING | UNKNOWN_JOB | UNKNOWN_JOB_FREE_ONCE
        )
    }
    pub fn reconciling(snapshot: u64) -> bool {
        matches!(
            snapshot & MASK,
            DRAINING | UNKNOWN_JOB | UNKNOWN_JOB_FREE_ONCE
        )
    }
    pub fn occupies_group(&self) -> bool {
        matches!(
            self.snapshot() & MASK,
            LEASED | DRAINING | WORKER_BUSY | UNKNOWN_JOB | UNKNOWN_JOB_FREE_ONCE
        )
    }
    pub fn failed(&self) -> bool {
        self.snapshot() & MASK == FAILED
    }
    pub fn busy(&self) -> bool {
        self.eligible()
            && matches!(
                self.snapshot() & MASK,
                LEASED | DRAINING | WORKER_BUSY | IDLE
            )
    }
    pub fn warming(&self) -> bool {
        self.eligible() && self.snapshot() & MASK == WARMING
    }
    pub fn idle(&self) -> bool {
        self.snapshot() & MASK == IDLE && self.eligible()
    }
    pub fn needs_probe(&self, snapshot: u64) -> bool {
        match snapshot & MASK {
            LEASED => false,
            UNKNOWN_JOB => self.times.lock().1.elapsed() >= RECONCILE_COOLDOWN,
            _ => true,
        }
    }
    pub fn needs_job_inventory(snapshot: u64) -> bool {
        matches!(
            snapshot & MASK,
            UNAVAILABLE | WORKER_BUSY | DRAINING | UNKNOWN_JOB | UNKNOWN_JOB_FREE_ONCE
        )
    }

    fn transition(&self, snapshot: u64, next: u64) -> Option<u64> {
        let to = (snapshot & !MASK).wrapping_add(MASK + 1) | next;
        self.state
            .compare_exchange(snapshot, to, Ordering::AcqRel, Ordering::Acquire)
            .ok()
            .map(|_| to)
    }

    pub fn acquire(self: &Arc<Self>) -> Option<Lease> {
        let current = self.snapshot();
        if current & MASK != IDLE || !self.registered() || !self.eligible() {
            return None;
        }
        let generation = self.transition(current, LEASED)?;
        Some(Lease {
            slot: Arc::clone(self),
            generation,
        })
    }

    pub fn update_probe(&self, snapshot: u64, health: Health) -> bool {
        let state = snapshot & MASK;
        if state == LEASED {
            return false;
        }
        let mut times = self.times.lock();
        let next = match (state, health) {
            (UNKNOWN_JOB, _) if times.1.elapsed() < RECONCILE_COOLDOWN => return false,
            (UNKNOWN_JOB, Health::Free) => UNKNOWN_JOB_FREE_ONCE,
            (
                UNKNOWN_JOB | UNKNOWN_JOB_FREE_ONCE,
                Health::Unavailable | Health::Failed | Health::Warming,
            ) => UNKNOWN_JOB,
            (_, Health::Free) => IDLE,
            (DRAINING, _) if times.1.elapsed() < RELEASE_TIMEOUT => return false,
            (DRAINING, _) => UNAVAILABLE,
            (_, Health::Busy) => WORKER_BUSY,
            (_, Health::Failed) => FAILED,
            (_, Health::Warming) => WARMING,
            (_, Health::Unavailable) => UNAVAILABLE,
        };
        if next != state && self.transition(snapshot, next).is_some() {
            if next == IDLE {
                times.0 = Instant::now();
                if state == UNKNOWN_JOB_FREE_ONCE {
                    tracing::info!(worker=%self.worker.redacted_url(), "reconciled indeterminate video submission; worker is idle");
                }
            }
            if state == DRAINING && next == UNAVAILABLE {
                tracing::warn!(worker=%self.worker.redacted_url(), "video worker drain timed out");
            }
            return true;
        }
        false
    }
}

pub(super) struct Lease {
    pub slot: Arc<Slot>,
    generation: u64,
}
impl Lease {
    // Give a possibly delivered POST time to appear in the worker's admission
    // state or job list before the monitor can confirm the slot is free.
    pub fn unknown_submission(&self) {
        let mut times = self.slot.times.lock();
        if self.slot.transition(self.generation, UNKNOWN_JOB).is_some() {
            times.1 = Instant::now();
            tracing::error!(worker=%self.slot.worker.redacted_url(), "indeterminate video submission; worker requires reconciliation");
        }
    }
}
impl Drop for Lease {
    fn drop(&mut self) {
        let mut times = self.slot.times.lock();
        if self.slot.transition(self.generation, DRAINING).is_some() {
            times.1 = Instant::now();
        }
    }
}

pub(super) fn acquire(slots: &[Arc<Slot>]) -> Option<Lease> {
    let mut candidates: Vec<_> = slots
        .iter()
        .filter(|s| s.idle())
        .map(|s| (s.last_idle(), s))
        .collect();
    candidates.sort_unstable_by_key(|(time, _)| *time);
    candidates.into_iter().find_map(|(_, s)| s.acquire())
}

// A draining worker that cannot prove readiness must disappear from admission.
#[cfg(test)]
mod tests {
    use super::*;
    use smg_worker::{
        connection::engine::NoConnector, identity::builder::BasicWorkerBuilder,
        worker::WorkerStatus,
    };

    #[test]
    fn unknown_submission_requires_cooldown_and_consecutive_free_probes() {
        let w = BasicWorkerBuilder::<NoConnector>::new("http://worker.invalid").build();
        w.set_status(WorkerStatus::Ready);
        let slot = Arc::new(Slot::new(Arc::new(w), "720p".into(), Api::Genesis));
        slot.update_probe(slot.snapshot(), Health::Free);
        for observe_busy in [false, true] {
            let lease = slot.acquire().unwrap();
            lease.unknown_submission();
            drop(lease);
            let quarantined = slot.snapshot();
            assert!(slot.held() && !slot.needs_probe(quarantined));
            assert!(!slot.update_probe(quarantined, Health::Free));
            assert!(slot.acquire().is_none());
            slot.times.lock().1 = Instant::now() - RECONCILE_COOLDOWN;
            assert!(slot.needs_probe(quarantined) && Slot::needs_job_inventory(quarantined));
            if observe_busy {
                slot.update_probe(quarantined, Health::Busy);
                assert!(slot.busy() && slot.acquire().is_none());
                assert!(Slot::needs_job_inventory(slot.snapshot()));
            } else {
                slot.update_probe(quarantined, Health::Free);
                let once = slot.snapshot();
                assert!(slot.held() && Slot::needs_job_inventory(once));
                assert!(slot.acquire().is_none());
                for _ in 0..2 {
                    slot.update_probe(slot.snapshot(), Health::Unavailable);
                    assert!(slot.held() && !slot.idle());
                }
                slot.update_probe(once, Health::Free);
                slot.update_probe(slot.snapshot(), Health::Free);
                assert!(slot.acquire().is_none(), "failure breaks the free streak");
            }
            slot.update_probe(slot.snapshot(), Health::Free);
            assert!(slot.idle());
        }
    }

    #[test]
    fn timed_out_drain_requires_a_new_successful_probe() {
        let w = BasicWorkerBuilder::<NoConnector>::new("http://worker.invalid").build();
        w.set_status(WorkerStatus::Ready);
        let slot = Arc::new(Slot::new(Arc::new(w), "720p".into(), Api::Realtime));
        slot.update_probe(slot.snapshot(), Health::Free);
        drop(slot.acquire().unwrap());
        slot.times.lock().1 = Instant::now() - RELEASE_TIMEOUT;
        slot.update_probe(slot.snapshot(), Health::Unavailable);
        assert!(!slot.held() && !slot.idle());
        assert!(slot.acquire().is_none());
        slot.update_probe(slot.snapshot(), Health::Free);
        assert!(slot.acquire().is_some());
    }
}
