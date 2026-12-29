//! Volatile, lease-bound resource accounting. All checks, subscriptions and
//! debits are serialized together. Only the subscription survives an await.
#![forbid(unsafe_code)]
use serde::Deserialize;
use std::{
    collections::{BTreeMap, HashMap},
    sync::{Arc, Mutex, MutexGuard, OnceLock, Weak},
    time::Duration,
};
use takt_core::{FencingToken, ResourceDemand};
use tokio::{
    sync::{Notify, oneshot},
    time::{Instant, sleep_until},
};

#[derive(Clone, Debug, Deserialize)]
#[serde(deny_unknown_fields)]
#[non_exhaustive]
pub struct CircuitPolicy {
    pub failure_threshold: u32,
    pub initial_delay_ms: u64,
    pub max_delay_ms: u64,
}

#[derive(Clone, Debug, Deserialize, Default)]
#[serde(default, deny_unknown_fields)]
#[non_exhaustive]
pub struct ResourcePoolPolicy {
    pub affinity_group: String,
    pub concurrency: u32,
    pub per_second: u32,
    pub burst: u32,
    pub acquire_on_charge: bool,
    pub circuit: Option<CircuitPolicy>,
}

impl CircuitPolicy {
    /// Configure a failure threshold and bounded exponential backoff in milliseconds.
    pub fn new(failure_threshold: u32, initial_delay_ms: u64, max_delay_ms: u64) -> Self {
        Self {
            failure_threshold,
            initial_delay_ms,
            max_delay_ms,
        }
    }
}

impl ResourcePoolPolicy {
    /// Reserve permits at dispatch time.
    pub fn new(concurrency: u32) -> Self {
        Self {
            concurrency,
            ..Self::default()
        }
    }

    /// Acquire permits only when a handler charges this pool.
    pub fn scoped(concurrency: u32) -> Self {
        Self {
            acquire_on_charge: true,
            ..Self::new(concurrency)
        }
    }

    pub fn affinity_key<'a>(&'a self, name: &'a str) -> &'a str {
        if self.affinity_group.is_empty() {
            name
        } else {
            &self.affinity_group
        }
    }

    pub fn rate_limited(concurrency: u32, per_second: u32, burst: u32) -> Self {
        Self {
            concurrency,
            per_second,
            burst,
            ..Self::default()
        }
    }
}

#[derive(Clone, Debug)]
pub struct AcquireDemand {
    pub pool: String,
    pub tokens: u32,
    pub units: u32,
    pub scoped: bool,
}

impl AcquireDemand {
    pub fn scoped(pool: impl Into<String>, tokens: u32) -> Self {
        Self {
            pool: pool.into(),
            tokens,
            units: 1,
            scoped: true,
        }
    }

    /// Charge rate tokens against a concurrency slot reserved at dispatch time.
    /// Passing `tokens == 0` verifies that the live lease still holds the
    /// declared reservation without consuming tokens or issuing a call ticket.
    pub fn declared(pool: impl Into<String>, tokens: u32) -> Self {
        Self {
            pool: pool.into(),
            tokens,
            units: 0,
            scoped: false,
        }
    }
}

#[derive(Clone, Copy, PartialEq, Eq, Debug)]
pub enum CallOutcome {
    Healthy,
    ResourceFailure,
    Neutral,
}

#[derive(Clone, Copy, PartialEq, Eq, Debug)]
pub enum Cause {
    Capacity,
    Rate,
    Circuit,
}

#[derive(Clone, Copy, PartialEq, Eq, Debug)]
pub enum CircuitState {
    Closed,
    Open,
    HalfOpen,
}

#[derive(Clone, Copy, Debug, thiserror::Error, PartialEq, Eq)]
#[non_exhaustive]
pub enum Error {
    #[error("invalid resource request")]
    Invalid,
    #[error("inactive resource lease")]
    Fenced,
    #[error("resource unavailable")]
    Deferred(Cause, u64),
}

#[derive(Clone, Copy, PartialEq, Eq, Hash)]
pub struct LeaseKey {
    pub id: u64,
    pub token: FencingToken,
}

#[derive(Clone)]
pub struct Grant {
    pub pool: String,
    pub ticket: u64,
}

impl std::fmt::Debug for Grant {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("Grant").finish_non_exhaustive()
    }
}

impl std::fmt::Debug for LeaseKey {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("LeaseKey").finish_non_exhaustive()
    }
}

type Id = usize;
struct Reservation {
    units: u32,
    early: bool,
}

struct Ticket {
    pool: Id,
    units: u32,
    probe: bool,
}

struct Lease {
    serial: u64,
    key: LeaseKey,
    deadline: Instant,
    next: u64,
    held: HashMap<Id, Reservation>,
    calls: HashMap<u64, Ticket>,
    waiting: HashMap<u64, Id>,
}

struct Waiter {
    cause: Cause,
    timed: bool,
    debit: Debit,
    wake: oneshot::Sender<()>,
}

struct Pool {
    name: String,
    policy: ResourcePoolPolicy,
    used: u32,
    milli: u64,
    refill: Instant,
    failures: u32,
    open: Option<Instant>,
    probing: bool,
    counts: [u32; 3],
    waiters: BTreeMap<u64, Waiter>,
}

#[derive(Debug)]
pub struct Usage {
    pub name: String,
    pub used: u32,
    pub limit: u32,
    pub waiting: [u32; 3],
    pub state: CircuitState,
    pub failures: u32,
    pub retry_ms: u64,
}

fn millis(d: Duration) -> u64 {
    d.as_nanos().div_ceil(1_000_000).min(u128::from(u64::MAX)) as u64
}

impl Pool {
    fn available(&self, now: Instant) -> u64 {
        let added = now
            .saturating_duration_since(self.refill)
            .as_millis()
            .saturating_mul(self.policy.per_second.into());
        self.milli
            .saturating_add(added.min(u64::MAX.into()) as u64)
            .min(u64::from(self.policy.burst) * 1000)
    }

    fn blocks(&self, now: Instant, d: &Debit) -> Option<(Cause, Option<Instant>)> {
        if d.kind == DebitKind::Verify {
            return None;
        }
        if d.kind == DebitKind::Call
            && let Some(at) = self.open
        {
            if self.probing {
                return Some((Cause::Circuit, None));
            }
            if at > now {
                return Some((Cause::Circuit, Some(at)));
            }
        }
        if d.units > self.policy.concurrency.saturating_sub(self.used) {
            return Some((Cause::Capacity, None));
        }
        let missing = (u64::from(d.tokens) * 1000).saturating_sub(self.available(now));
        if self.policy.per_second != 0 && missing > 0 {
            let wait = missing.div_ceil(self.policy.per_second.into());
            return Some((Cause::Rate, Some(now + Duration::from_millis(wait))));
        }
        None
    }

    fn remove(&mut self, id: u64) -> Option<Waiter> {
        let w = self.waiters.remove(&id)?;
        if let Some(c) = self.counts.get_mut(w.cause as usize) {
            *c -= 1;
        }
        Some(w)
    }

    // A wake is permission to recheck the whole batch, never a debit.
    // A successful charge passes the wake along if there is still room.
    fn wake(&mut self) {
        while let Some((&id, waiter)) = self.waiters.first_key_value() {
            // Even the same cause can change from an event to a deadline.
            // A failed half-open probe starts a new circuit backoff.
            if let Some((cause, deadline)) = self.blocks(Instant::now(), &waiter.debit)
                && cause == waiter.cause
                && (deadline.is_none() || waiter.timed)
            {
                break;
            }
            if let Some(waiter) = self.remove(id)
                && waiter.wake.send(()).is_ok()
            {
                break;
            }
        }
    }

    fn finish(&mut self, t: Ticket, result: CallOutcome, now: Instant) {
        self.used = self.used.saturating_sub(t.units);
        if let Some(c) = &self.policy.circuit
            && (self.open.is_none() || t.probe)
        {
            self.probing = false;
            match result {
                CallOutcome::Healthy => {
                    self.failures = 0;
                    self.open = None;
                }
                CallOutcome::ResourceFailure => {
                    self.failures = self.failures.saturating_add(1);
                    if self.failures >= c.failure_threshold {
                        let delay = c
                            .initial_delay_ms
                            .saturating_mul(1u64 << (self.failures - c.failure_threshold).min(63))
                            .min(c.max_delay_ms);
                        self.open = Some(now + Duration::from_millis(delay));
                    }
                }
                CallOutcome::Neutral => (),
            }
        }
        if t.units > 0 || t.probe {
            self.wake();
        }
    }
}

#[derive(Default)]
struct State {
    deadlines: BTreeMap<(Instant, u64), LeaseKey>,
    pools: Vec<Pool>,
    names: HashMap<String, Id>,
    leases: HashMap<LeaseKey, Lease>,
    serial: u64,
    evaluations: u64,
}

#[derive(Clone, Default)]
pub struct Governor(Arc<Inner>);

#[derive(Default)]
struct Inner {
    state: Mutex<State>,
    changed: Arc<Notify>,
    timer: OnceLock<ExpiryDriver>,
}

enum ExpiryDriver {
    Supervised,
    Automatic(tokio::task::JoinHandle<()>),
}

impl Drop for Inner {
    fn drop(&mut self) {
        if let Some(ExpiryDriver::Automatic(timer)) = self.timer.take() {
            timer.abort();
        }
    }
}

impl Inner {
    fn lock(&self) -> MutexGuard<'_, State> {
        let mut state = self.state.lock().unwrap_or_else(|e| e.into_inner());
        // Synchronous users without a runtime observe the same deadlines.
        let now = Instant::now();
        while let Some((&(deadline, _), &key)) = state.deadlines.first_key_value()
            && deadline <= now
        {
            state.close(key);
        }
        state
    }

    async fn expire(owner: Weak<Self>, changed: Arc<Notify>) {
        loop {
            let deadline = {
                let Some(inner) = owner.upgrade() else { return };
                let state = inner.lock();
                state.deadlines.first_key_value().map(|(&(at, _), _)| at)
            };
            if let Some(at) = deadline {
                tokio::select! {
                    _ = sleep_until(at) => {}
                    _ = changed.notified() => {}
                }
            } else {
                changed.notified().await;
            }
        }
    }
}

#[derive(Clone, Copy, PartialEq, Eq)]
enum DebitKind {
    Reserve { early: bool },
    Call,
    Verify,
}

#[derive(Clone, Copy)]
struct Debit {
    pool: Id,
    tokens: u32,
    units: u32,
    kind: DebitKind,
}

enum Acquisition {
    Granted(Vec<Grant>),
    Waiting(Subscription),
}

#[must_use = "dropping a subscription cancels its wait"]
pub struct Subscription {
    gov: Governor,
    id: u64,
    pool: Id,
    lease: Option<LeaseKey>,
    rx: oneshot::Receiver<()>,
    at: Option<Instant>,
    pub reason: Error,
}

impl std::fmt::Debug for Governor {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("Governor").finish_non_exhaustive()
    }
}

impl std::fmt::Debug for Subscription {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("Subscription")
            .field("reason", &self.reason)
            .finish_non_exhaustive()
    }
}

impl Subscription {
    pub async fn wait(mut self) {
        self.gov.ensure_timer();
        if let Some(at) = self.at {
            tokio::select! {
                _ = sleep_until(at) => {}
                _ = &mut self.rx => {}
            }
        } else {
            let _ = (&mut self.rx).await;
        }
    }
}

impl Drop for Subscription {
    fn drop(&mut self) {
        let mut s = self.gov.lock();
        if let Some(p) = s.pools.get_mut(self.pool) {
            let first = p
                .waiters
                .first_key_value()
                .is_some_and(|(&id, _)| id == self.id);
            p.remove(self.id);
            // Cancellation can race a successful send. Hand its slot on.
            if first || self.rx.try_recv().is_ok() {
                p.wake();
            }
        }
        if let Some(l) = self.lease.and_then(|i| s.leases.get_mut(&i)) {
            l.waiting.remove(&self.id);
        }
    }
}

impl State {
    fn get(&self, key: LeaseKey, now: Instant) -> Result<&Lease, Error> {
        self.leases
            .get(&key)
            .filter(|l| l.key == key && l.deadline > now)
            .ok_or(Error::Fenced)
    }

    fn debit(&self, name: &str, tokens: u32, units: u32, kind: DebitKind) -> Result<Debit, Error> {
        let pool = *self.names.get(name).ok_or(Error::Invalid)?;
        let p = &self.pools.get(pool).ok_or(Error::Invalid)?.policy;
        let call = kind == DebitKind::Call;
        if units > p.concurrency
            || (p.per_second > 0 && tokens > p.burst)
            || (units > 0 && p.acquire_on_charge != call)
        {
            return Err(Error::Invalid);
        }
        Ok(Debit {
            pool,
            tokens,
            units,
            kind,
        })
    }

    fn initial(&self, resources: &[ResourceDemand]) -> Result<Vec<Debit>, Error> {
        if resources.len() > 16 {
            return Err(Error::Invalid);
        }
        resources
            .iter()
            .map(|r| {
                if r.units == 0 {
                    return Err(Error::Invalid);
                }
                self.debit(
                    &r.resource,
                    r.tokens,
                    r.units,
                    DebitKind::Reserve {
                        early: r.release_early,
                    },
                )
            })
            .collect()
    }

    fn check(
        &mut self,
        gov: &Governor,
        ds: &[Debit],
        lease: Option<LeaseKey>,
        now: Instant,
        wait: bool,
    ) -> Result<Option<Subscription>, Error> {
        self.evaluations = self.evaluations.saturating_add(1);
        let mut seen = [false; 256];
        for d in ds {
            let used = seen.get_mut(d.pool).ok_or(Error::Invalid)?;
            if *used {
                return Err(Error::Invalid);
            }
            *used = true;
        }
        for d in ds {
            let p = self.pools.get_mut(d.pool).ok_or(Error::Invalid)?;
            if let Some((cause, at)) = p.blocks(now, d) {
                let reason = Error::Deferred(
                    cause,
                    at.map_or(0, |t| millis(t.saturating_duration_since(now))),
                );
                if !wait {
                    return Err(reason);
                }
                self.serial = self.serial.checked_add(1).ok_or(Error::Invalid)?;
                let id = self.serial;
                let (wake, rx) = oneshot::channel();
                if let Some(n) = p.counts.get_mut(cause as usize) {
                    *n += 1;
                }
                p.waiters.insert(
                    id,
                    Waiter {
                        cause,
                        timed: at.is_some(),
                        debit: *d,
                        wake,
                    },
                );
                let mut until = at;
                if let Some(l) = lease.and_then(|i| self.leases.get_mut(&i)) {
                    l.waiting.insert(id, d.pool);
                    until = Some(at.map_or(l.deadline, |t| t.min(l.deadline)));
                }
                return Ok(Some(Subscription {
                    gov: gov.clone(),
                    id,
                    pool: d.pool,
                    lease,
                    rx,
                    at: until,
                    reason,
                }));
            }
        }
        Ok(None)
    }

    fn acquire(
        &mut self,
        governor: &Governor,
        key: LeaseKey,
        demands: &[AcquireDemand],
        wait: bool,
    ) -> Result<Acquisition, Error> {
        let now = Instant::now();
        let lease = self.get(key, now)?;
        let mut debits = Vec::with_capacity(demands.len());
        for demand in demands {
            if (demand.scoped && demand.tokens == 0) || demand.scoped != (demand.units > 0) {
                return Err(Error::Invalid);
            }
            let kind = if !demand.scoped && demand.tokens == 0 {
                DebitKind::Verify
            } else {
                DebitKind::Call
            };
            let debit = self.debit(&demand.pool, demand.tokens, demand.units, kind)?;
            if !demand.scoped && !lease.held.contains_key(&debit.pool) {
                return Err(Error::Invalid);
            }
            debits.push(debit);
        }
        match self.check(governor, &debits, Some(key), now, wait)? {
            Some(subscription) => Ok(Acquisition::Waiting(subscription)),
            None => self.charge(key, debits, now).map(Acquisition::Granted),
        }
    }

    fn charge(&mut self, id: LeaseKey, ds: Vec<Debit>, now: Instant) -> Result<Vec<Grant>, Error> {
        let l = self.leases.get_mut(&id).ok_or(Error::Fenced)?;
        let calls = ds.iter().filter(|d| d.kind == DebitKind::Call).count() as u64;
        l.next.checked_add(calls).ok_or(Error::Invalid)?;
        let mut grants = Vec::new();
        for d in ds {
            let early = match d.kind {
                DebitKind::Verify => continue,
                DebitKind::Call => None,
                DebitKind::Reserve { early } => Some(early),
            };
            let p = self.pools.get_mut(d.pool).ok_or(Error::Invalid)?;
            p.milli = p.available(now).saturating_sub(u64::from(d.tokens) * 1000);
            p.refill +=
                Duration::from_millis(now.saturating_duration_since(p.refill).as_millis() as u64);
            p.used += d.units;
            if let Some(early) = early {
                l.held.insert(
                    d.pool,
                    Reservation {
                        units: d.units,
                        early,
                    },
                );
            } else {
                let probe = p.open.is_some();
                p.probing = probe;
                l.next += 1;
                l.calls.insert(
                    l.next,
                    Ticket {
                        pool: d.pool,
                        units: d.units,
                        probe,
                    },
                );
                grants.push(Grant {
                    pool: p.name.clone(),
                    ticket: l.next,
                });
            }
            p.wake();
        }
        Ok(grants)
    }
}

impl Governor {
    fn lock(&self) -> MutexGuard<'_, State> {
        self.0.lock()
    }

    fn ensure_timer(&self) {
        if self.0.timer.get().is_none()
            && let Ok(runtime) = tokio::runtime::Handle::try_current()
        {
            self.0
                .timer
                .get_or_init(|| ExpiryDriver::Automatic(runtime.spawn(self.expiry_driver())));
        }
    }

    fn expiry_driver(&self) -> impl Future<Output = ()> + Send + use<> {
        Inner::expire(Arc::downgrade(&self.0), self.0.changed.clone())
    }

    /// Give a supervisor ownership of the timer. Poll the returned future
    /// for the lifetime of the node and cancel it during node shutdown.
    pub fn supervised(
        policies: BTreeMap<String, ResourcePoolPolicy>,
    ) -> Result<(Self, impl Future<Output = ()> + Send), Error> {
        let governor = Self::new(policies)?;
        let _ = governor.0.timer.set(ExpiryDriver::Supervised);
        let driver = governor.expiry_driver();
        Ok((governor, driver))
    }

    /// Create a standalone governor. Its first async user starts one timer.
    /// Synchronous access also expires overdue leases before reading state.
    pub fn new(policies: BTreeMap<String, ResourcePoolPolicy>) -> Result<Self, Error> {
        let mut s = State::default();
        for (name, p) in policies {
            if name.is_empty()
                || name.len() > 64
                || s.pools.len() >= 256
                || p.concurrency == 0
                || (p.per_second == 0) != (p.burst == 0)
                || p.circuit.as_ref().is_some_and(|c| {
                    c.failure_threshold == 0
                        || c.initial_delay_ms == 0
                        || c.initial_delay_ms > c.max_delay_ms
                        || c.max_delay_ms > 86_400_000
                })
            {
                return Err(Error::Invalid);
            }
            s.names.insert(name.clone(), s.pools.len());
            s.pools.push(Pool {
                name,
                milli: u64::from(p.burst) * 1000,
                policy: p,
                refill: Instant::now(),
                used: 0,
                failures: 0,
                open: None,
                probing: false,
                counts: [0; 3],
                waiters: BTreeMap::new(),
            });
        }
        Ok(Self(Arc::new(Inner {
            state: Mutex::new(s),
            changed: Arc::default(),
            timer: OnceLock::new(),
        })))
    }

    pub fn policies(&self) -> Vec<(String, ResourcePoolPolicy)> {
        self.lock()
            .pools
            .iter()
            .map(|p| (p.name.clone(), p.policy.clone()))
            .collect()
    }

    pub fn usage(&self) -> Vec<Usage> {
        let now = Instant::now();
        self.lock()
            .pools
            .iter()
            .map(|p| {
                let waiting = p.counts;
                Usage {
                    name: p.name.clone(),
                    used: p.used,
                    limit: p.policy.concurrency,
                    waiting,
                    failures: p.failures,
                    state: match p.open {
                        None => CircuitState::Closed,
                        Some(at) if at > now => CircuitState::Open,
                        _ => CircuitState::HalfOpen,
                    },
                    retry_ms: p
                        .open
                        .map_or(0, |t| millis(t.saturating_duration_since(now))),
                }
            })
            .collect()
    }

    pub fn evaluations(&self) -> u64 {
        self.lock().evaluations
    }

    pub fn validate(&self, resources: &[ResourceDemand]) -> Result<(), Error> {
        self.lock().initial(resources).map(drop)
    }

    /// Called with a staged dispatch token. The hub owns the lease until close.
    pub fn reserve(
        &self,
        key: LeaseKey,
        deadline: Instant,
        resources: &[ResourceDemand],
    ) -> Result<Option<Subscription>, Error> {
        self.ensure_timer();
        let mut s = self.lock();
        let now = Instant::now();
        if deadline <= now || s.leases.contains_key(&key) {
            return Err(Error::Fenced);
        }
        let ds = s.initial(resources)?;
        if let Some(w) = s.check(self, &ds, None, now, true)? {
            return Ok(Some(w));
        }
        let earlier = s
            .deadlines
            .first_key_value()
            .is_none_or(|(&(at, _), _)| deadline < at);
        s.serial = s.serial.checked_add(1).ok_or(Error::Invalid)?;
        let serial = s.serial;
        s.deadlines.insert((deadline, serial), key);
        s.leases.insert(
            key,
            Lease {
                serial,
                key,
                deadline,
                next: 0,
                held: HashMap::new(),
                calls: HashMap::new(),
                waiting: HashMap::new(),
            },
        );
        s.charge(key, ds, now)?;
        drop(s);
        if earlier {
            self.0.changed.notify_one();
        }
        Ok(None)
    }

    pub async fn acquire_batch(
        &self,
        key: LeaseKey,
        demands: &[AcquireDemand],
        wait: bool,
    ) -> Result<Vec<Grant>, Error> {
        if !(1..=16).contains(&demands.len()) {
            return Err(Error::Invalid);
        }
        // A notification authorizes one recheck of the entire batch. If
        // another pool now blocks it, pass the unused wake to the next waiter.
        let mut notified_pool: Option<Id> = None;
        loop {
            let sub = {
                let mut state = self.lock();
                let attempt = state.acquire(self, key, demands, wait);
                if !matches!(attempt, Ok(Acquisition::Granted(_)))
                    && let Some(pool) = notified_pool.and_then(|id| state.pools.get_mut(id))
                {
                    pool.wake();
                }
                match attempt? {
                    Acquisition::Waiting(subscription) => subscription,
                    Acquisition::Granted(grants) => return Ok(grants),
                }
            };
            notified_pool = Some(sub.pool);
            sub.wait().await;
        }
    }

    pub fn report(
        &self,
        key: LeaseKey,
        name: &str,
        ticket: u64,
        result: CallOutcome,
    ) -> Result<(), Error> {
        let mut s = self.lock();
        let now = Instant::now();
        let pool = *s.names.get(name).ok_or(Error::Invalid)?;
        let l = s.get(key, now)?;
        if ticket == 0 || ticket > l.next || l.calls.get(&ticket).is_some_and(|t| t.pool != pool) {
            return Err(Error::Invalid);
        }
        if let Some(t) = s.leases.get_mut(&key).and_then(|l| l.calls.remove(&ticket)) {
            s.pools
                .get_mut(pool)
                .ok_or(Error::Invalid)?
                .finish(t, result, now);
        }
        Ok(())
    }

    pub fn release(&self, key: LeaseKey, name: &str) -> Result<(), Error> {
        let mut s = self.lock();
        let pool = *s.names.get(name).ok_or(Error::Invalid)?;
        let l = s.get(key, Instant::now())?;
        if !l.held.get(&pool).is_some_and(|h| h.early) || l.calls.values().any(|t| t.pool == pool) {
            return Err(Error::Invalid);
        }
        if let Some(h) = s.leases.get_mut(&key).and_then(|l| l.held.remove(&pool)) {
            let p = s.pools.get_mut(pool).ok_or(Error::Invalid)?;
            p.used -= h.units;
            p.wake();
        }
        Ok(())
    }

    pub fn close(&self, key: LeaseKey) {
        self.lock().close(key);
    }
}

impl State {
    fn close(&mut self, key: LeaseKey) {
        if let Some(l) = self.leases.remove(&key) {
            self.deadlines.remove(&(l.deadline, l.serial));
            for (id, pool) in l.waiting {
                if let Some(pool) = self.pools.get_mut(pool)
                    && let Some(waiter) = pool.remove(id)
                {
                    let _ = waiter.wake.send(());
                    pool.wake();
                }
            }
            for (_, t) in l.calls {
                if let Some(p) = self.pools.get_mut(t.pool) {
                    p.finish(t, CallOutcome::Neutral, Instant::now());
                }
            }
            for (id, h) in l.held {
                if let Some(p) = self.pools.get_mut(id) {
                    p.used -= h.units;
                    p.wake();
                }
            }
        }
    }
}

/// Rendezvous placement uses the node ID as the XXH3 seed.
pub fn owner(
    name: &str,
    policy: &ResourcePoolPolicy,
    eligible: impl Iterator<Item = u64>,
) -> Option<u64> {
    let group = policy.affinity_key(name);
    eligible.max_by_key(|id| {
        (
            xxhash_rust::xxh3::xxh3_64_with_seed(group.as_bytes(), *id),
            std::cmp::Reverse(*id),
        )
    })
}
