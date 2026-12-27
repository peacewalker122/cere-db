use std::cell::RefCell;
use std::collections::{BTreeMap, BTreeSet, VecDeque};
use std::fmt;
use std::future::Future;
use std::ops::{Add, AddAssign, Sub, SubAssign};
use std::pin::{Pin, pin};
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::{Arc, Mutex, MutexGuard};
use std::task::{Context, Poll, Wake, Waker};
use std::time::Duration;

use openraft::async_runtime::AsyncOneshotSendExt;
use openraft::{AsyncRuntime, Instant};
use rand::RngCore;

use crate::error::DBError;

pub const TRACE_SPAWN: u8 = 1;
pub const TRACE_POLL: u8 = 2;
pub const TRACE_TIMER_FIRE: u8 = 3;
pub const TRACE_CANCEL: u8 = 4;
pub const TRACE_NET: u8 = 5;
pub const TRACE_CRASH: u8 = 6;
pub const TRACE_RESTART: u8 = 7;
pub const TRACE_CHECKPOINT: u8 = 8;

const FNV_OFFSET_BASIS: u64 = 0xcbf2_9ce4_8422_2325;
const FNV_PRIME: u64 = 0x0000_0100_0000_01b3;
const FALLBACK_RNG_SEED: u64 = 0x9e37_79b9_7f4a_7c15;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct SimConfig {
    pub enabled: bool,
    pub seed: u64,
    pub max_steps: usize,
    pub max_virtual_time_ms: u64,
    pub randomize_ready_order: bool,
}

impl Default for SimConfig {
    fn default() -> Self {
        Self {
            enabled: false,
            seed: 1,
            max_steps: 200_000,
            max_virtual_time_ms: 600_000,
            randomize_ready_order: true,
        }
    }
}

impl SimConfig {
    pub fn enabled(seed: u64) -> Self {
        Self {
            enabled: true,
            seed,
            ..Self::default()
        }
    }

    pub fn with_max_steps(mut self, max_steps: usize) -> Self {
        self.max_steps = max_steps;
        self
    }

    pub fn with_max_virtual_time_ms(mut self, max_virtual_time_ms: u64) -> Self {
        self.max_virtual_time_ms = max_virtual_time_ms;
        self
    }

    pub fn with_randomize_ready_order(mut self, randomize: bool) -> Self {
        self.randomize_ready_order = randomize;
        self
    }

    pub fn validate(&self) -> Result<(), DBError> {
        if !self.enabled {
            return Err(DBError::StorageError(
                "simulation runtime is disabled".to_string(),
            ));
        }
        if self.max_steps == 0 {
            return Err(DBError::StorageError(
                "simulation max_steps must be greater than zero".to_string(),
            ));
        }
        if self.max_virtual_time_ms == 0 {
            return Err(DBError::StorageError(
                "simulation max_virtual_time_ms must be greater than zero".to_string(),
            ));
        }
        Ok(())
    }
}

#[derive(Debug, Clone)]
pub struct SimRng {
    state: u64,
}

impl SimRng {
    pub fn new(seed: u64) -> Self {
        Self { state: seed }
    }

    pub fn gen_range_u64(&mut self, min_inclusive: u64, max_inclusive: u64) -> u64 {
        if max_inclusive <= min_inclusive {
            return min_inclusive;
        }
        let span = max_inclusive.wrapping_sub(min_inclusive);
        if span == u64::MAX {
            return self.next_u64();
        }
        min_inclusive.wrapping_add(self.next_u64() % (span + 1))
    }
}

impl RngCore for SimRng {
    fn next_u32(&mut self) -> u32 {
        (self.next_u64() >> 32) as u32
    }

    fn next_u64(&mut self) -> u64 {
        self.state = self.state.wrapping_add(0x9e37_79b9_7f4a_7c15);
        let mut z = self.state;
        z = (z ^ (z >> 30)).wrapping_mul(0xbf58_476d_1ce4_e5b9);
        z = (z ^ (z >> 27)).wrapping_mul(0x94d0_49bb_1331_11eb);
        z ^ (z >> 31)
    }

    fn fill_bytes(&mut self, dest: &mut [u8]) {
        let mut offset = 0;
        while offset < dest.len() {
            let bytes = self.next_u64().to_le_bytes();
            let take = (dest.len() - offset).min(bytes.len());
            dest[offset..offset + take].copy_from_slice(&bytes[..take]);
            offset += take;
        }
    }

    fn try_fill_bytes(&mut self, dest: &mut [u8]) -> Result<(), rand::Error> {
        self.fill_bytes(dest);
        Ok(())
    }
}

fn duration_to_nanos(duration: Duration) -> u64 {
    duration.as_nanos().min(u64::MAX as u128) as u64
}

fn lock_unpoisoned<T>(mutex: &Mutex<T>) -> MutexGuard<'_, T> {
    mutex.lock().unwrap_or_else(|err| err.into_inner())
}

fn fnv1a_mix(mut hash: u64, bytes: &[u8]) -> u64 {
    for &byte in bytes {
        hash ^= u64::from(byte);
        hash = hash.wrapping_mul(FNV_PRIME);
    }
    hash
}

#[derive(Debug, Clone, Copy, Eq, PartialEq, Ord, PartialOrd)]
pub struct SimInstant(pub u64);

impl Add<Duration> for SimInstant {
    type Output = Self;

    fn add(self, rhs: Duration) -> Self::Output {
        Self(self.0.saturating_add(duration_to_nanos(rhs)))
    }
}

impl AddAssign<Duration> for SimInstant {
    fn add_assign(&mut self, rhs: Duration) {
        self.0 = self.0.saturating_add(duration_to_nanos(rhs));
    }
}

impl Sub<Duration> for SimInstant {
    type Output = Self;

    fn sub(self, rhs: Duration) -> Self::Output {
        Self(self.0.saturating_sub(duration_to_nanos(rhs)))
    }
}

impl SubAssign<Duration> for SimInstant {
    fn sub_assign(&mut self, rhs: Duration) {
        self.0 = self.0.saturating_sub(duration_to_nanos(rhs));
    }
}

impl Sub<SimInstant> for SimInstant {
    type Output = Duration;

    fn sub(self, rhs: SimInstant) -> Self::Output {
        Duration::from_nanos(self.0.saturating_sub(rhs.0))
    }
}

impl Instant for SimInstant {
    fn now() -> Self {
        current_sim()
            .map(|(core, _)| SimInstant(core.now_ns()))
            .unwrap_or(SimInstant(0))
    }
}

thread_local! {
    static CURRENT_SIM: RefCell<Option<(Arc<SimCore>, Option<u64>)>> = const { RefCell::new(None) };
}

struct SimScopeGuard {
    previous: Option<(Arc<SimCore>, Option<u64>)>,
}

impl Drop for SimScopeGuard {
    fn drop(&mut self) {
        let previous = self.previous.take();
        CURRENT_SIM.with(|cell| {
            *cell.borrow_mut() = previous;
        });
    }
}

fn enter_scope(core: Arc<SimCore>, node_id: Option<u64>) -> SimScopeGuard {
    let previous = CURRENT_SIM.with(|cell| cell.borrow_mut().replace((core, node_id)));
    SimScopeGuard { previous }
}

fn current_sim() -> Option<(Arc<SimCore>, Option<u64>)> {
    CURRENT_SIM.with(|cell| cell.borrow().clone())
}

struct SimTask {
    future: Pin<Box<dyn Future<Output = ()> + Send + 'static>>,
    node_id: Option<u64>,
}

struct SchedulerState {
    next_task_id: u64,
    next_timer_id: u64,
    tasks: BTreeMap<u64, SimTask>,
    ready_queue: VecDeque<u64>,
    queued: BTreeSet<u64>,
    in_poll: BTreeSet<u64>,
    in_poll_nodes: BTreeMap<u64, Option<u64>>,
    rewoken_during_poll: BTreeSet<u64>,
    cancelled_tasks: BTreeSet<u64>,
    timers: BTreeMap<(u64, u64), Waker>,
}

impl Default for SchedulerState {
    fn default() -> Self {
        Self {
            next_task_id: 1,
            next_timer_id: 1,
            tasks: BTreeMap::new(),
            ready_queue: VecDeque::new(),
            queued: BTreeSet::new(),
            in_poll: BTreeSet::new(),
            in_poll_nodes: BTreeMap::new(),
            rewoken_during_poll: BTreeSet::new(),
            cancelled_tasks: BTreeSet::new(),
            timers: BTreeMap::new(),
        }
    }
}

pub struct SimCore {
    now_ns: AtomicU64,
    trace_hash: AtomicU64,
    rng: Mutex<SimRng>,
    scheduler: Mutex<SchedulerState>,
}

impl fmt::Debug for SimCore {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("SimCore")
            .field("now_ns", &self.now_ns())
            .field("trace_hash", &self.trace_hash())
            .finish()
    }
}

impl SimCore {
    pub fn new(seed: u64) -> Arc<Self> {
        Arc::new(Self {
            now_ns: AtomicU64::new(0),
            trace_hash: AtomicU64::new(FNV_OFFSET_BASIS),
            rng: Mutex::new(SimRng::new(seed)),
            scheduler: Mutex::new(SchedulerState::default()),
        })
    }

    pub fn now_ns(&self) -> u64 {
        self.now_ns.load(Ordering::Acquire)
    }

    pub fn now_micros(&self) -> i64 {
        (self.now_ns() / 1_000).min(i64::MAX as u64) as i64
    }

    pub fn trace_hash(&self) -> u64 {
        self.trace_hash.load(Ordering::Acquire)
    }

    pub fn record_trace(&self, kind: u8, node_id: u64, detail: u64) {
        let now_ns = self.now_ns();
        let _ = self
            .trace_hash
            .fetch_update(Ordering::AcqRel, Ordering::Acquire, |current| {
                let h = fnv1a_mix(current, &now_ns.to_le_bytes());
                let h = fnv1a_mix(h, &[kind]);
                let h = fnv1a_mix(h, &node_id.to_le_bytes());
                Some(fnv1a_mix(h, &detail.to_le_bytes()))
            });
    }

    pub fn next_u64(&self) -> u64 {
        lock_unpoisoned(&self.rng).next_u64()
    }

    pub fn gen_range_u64(&self, min_inclusive: u64, max_inclusive: u64) -> u64 {
        lock_unpoisoned(&self.rng).gen_range_u64(min_inclusive, max_inclusive)
    }

    fn next_timer_id(&self) -> u64 {
        let mut state = lock_unpoisoned(&self.scheduler);
        let id = state.next_timer_id;
        state.next_timer_id = state.next_timer_id.wrapping_add(1);
        id
    }

    fn register_timer(&self, deadline_ns: u64, timer_id: u64, waker: Waker) {
        lock_unpoisoned(&self.scheduler)
            .timers
            .insert((deadline_ns, timer_id), waker);
    }

    fn remove_timer(&self, deadline_ns: u64, timer_id: u64) {
        lock_unpoisoned(&self.scheduler)
            .timers
            .remove(&(deadline_ns, timer_id));
    }

    fn wake_task(&self, task_id: u64) {
        let mut state = lock_unpoisoned(&self.scheduler);
        if state.cancelled_tasks.contains(&task_id) {
            return;
        }
        if state.in_poll.contains(&task_id) {
            state.rewoken_during_poll.insert(task_id);
            return;
        }
        if state.tasks.contains_key(&task_id) && state.queued.insert(task_id) {
            state.ready_queue.push_back(task_id);
        }
    }

    pub fn spawn_with_node<T: Send + 'static>(
        self: &Arc<Self>,
        node_id: Option<u64>,
        fut: impl Future<Output = T> + Send + 'static,
    ) -> SimJoinHandle<T> {
        let (tx, rx) = SimOneshotSender::channel();
        let wrapper = Box::pin(async move {
            let output = fut.await;
            let _ = tx.send(output);
        });
        let task_id = {
            let mut state = lock_unpoisoned(&self.scheduler);
            let id = state.next_task_id;
            state.next_task_id = state.next_task_id.wrapping_add(1);
            state.tasks.insert(
                id,
                SimTask {
                    future: wrapper,
                    node_id,
                },
            );
            state.queued.insert(id);
            state.ready_queue.push_back(id);
            id
        };
        self.record_trace(TRACE_SPAWN, node_id.unwrap_or(0), task_id);
        SimJoinHandle { receiver: rx }
    }

    pub fn cancel_node_tasks(&self, node_id: u64) -> usize {
        let mut dropped_tasks = Vec::new();
        let mut cancelled_count = 0usize;
        {
            let mut state = lock_unpoisoned(&self.scheduler);
            let matching_ids: Vec<u64> = state
                .tasks
                .iter()
                .filter_map(|(&id, task)| (task.node_id == Some(node_id)).then_some(id))
                .collect();
            let matching_set: BTreeSet<u64> = matching_ids.iter().copied().collect();
            for id in matching_ids {
                if let Some(task) = state.tasks.remove(&id) {
                    dropped_tasks.push(task);
                    cancelled_count += 1;
                }
                state.queued.remove(&id);
                state.rewoken_during_poll.remove(&id);
            }
            if !matching_set.is_empty() {
                state.ready_queue.retain(|id| !matching_set.contains(id));
            }
            let in_poll_ids: Vec<u64> = state
                .in_poll_nodes
                .iter()
                .filter_map(|(&id, &nid)| (nid == Some(node_id)).then_some(id))
                .collect();
            for id in in_poll_ids {
                if state.cancelled_tasks.insert(id) {
                    cancelled_count += 1;
                }
                state.rewoken_during_poll.remove(&id);
            }
        }
        drop(dropped_tasks);
        self.record_trace(TRACE_CANCEL, node_id, cancelled_count as u64);
        cancelled_count
    }

    fn step_ready(self: &Arc<Self>, randomize_ready_order: bool) -> bool {
        let (task_id, mut task) = loop {
            let mut state = lock_unpoisoned(&self.scheduler);
            let len = state.ready_queue.len();
            if len == 0 {
                return false;
            }
            let task_id = if randomize_ready_order && len > 1 {
                let idx = (self.next_u64() as usize) % len;
                match state.ready_queue.remove(idx) {
                    Some(id) => id,
                    None => continue,
                }
            } else {
                match state.ready_queue.pop_front() {
                    Some(id) => id,
                    None => continue,
                }
            };
            state.queued.remove(&task_id);
            if let Some(task) = state.tasks.remove(&task_id) {
                state.in_poll.insert(task_id);
                state.in_poll_nodes.insert(task_id, task.node_id);
                break (task_id, task);
            }
        };

        let node_id = task.node_id;
        self.record_trace(TRACE_POLL, node_id.unwrap_or(0), task_id);

        let waker = Waker::from(Arc::new(SimWaker {
            core: Arc::clone(self),
            task_id,
        }));
        let mut cx = Context::from_waker(&waker);
        let guard = enter_scope(Arc::clone(self), node_id);
        let poll_result = task.future.as_mut().poll(&mut cx);
        drop(guard);

        let mut drop_outside = None;
        {
            let mut state = lock_unpoisoned(&self.scheduler);
            state.in_poll.remove(&task_id);
            state.in_poll_nodes.remove(&task_id);
            let cancelled = state.cancelled_tasks.remove(&task_id);
            let rewoken = state.rewoken_during_poll.remove(&task_id);
            match poll_result {
                Poll::Pending if !cancelled => {
                    state.tasks.insert(task_id, task);
                    if rewoken && state.queued.insert(task_id) {
                        state.ready_queue.push_back(task_id);
                    }
                }
                _ => {
                    drop_outside = Some(task);
                }
            }
        }
        drop(drop_outside);
        true
    }

    fn next_timer_deadline(&self) -> Option<u64> {
        lock_unpoisoned(&self.scheduler)
            .timers
            .keys()
            .next()
            .map(|&(deadline_ns, _)| deadline_ns)
    }

    fn advance_to_next_timer(&self) -> Option<u64> {
        let (deadline_ns, wakers) = {
            let mut state = lock_unpoisoned(&self.scheduler);
            let &(deadline_ns, _) = state.timers.keys().next()?;
            let mut wakers = Vec::new();
            while let Some((&(ts, _), _)) = state.timers.first_key_value() {
                if ts != deadline_ns {
                    break;
                }
                if let Some((_, waker)) = state.timers.pop_first() {
                    wakers.push(waker);
                }
            }
            (deadline_ns, wakers)
        };
        self.now_ns.fetch_max(deadline_ns, Ordering::AcqRel);
        self.record_trace(TRACE_TIMER_FIRE, 0, deadline_ns);
        for waker in wakers {
            waker.wake();
        }
        Some(deadline_ns)
    }
}

struct SimWaker {
    core: Arc<SimCore>,
    task_id: u64,
}

impl Wake for SimWaker {
    fn wake(self: Arc<Self>) {
        self.core.wake_task(self.task_id);
    }

    fn wake_by_ref(self: &Arc<Self>) {
        self.core.wake_task(self.task_id);
    }
}

struct FlagWaker(AtomicBool);

impl Wake for FlagWaker {
    fn wake(self: Arc<Self>) {
        self.0.store(true, Ordering::Release);
    }

    fn wake_by_ref(self: &Arc<Self>) {
        self.0.store(true, Ordering::Release);
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum SimJoinError {
    Cancelled,
}

impl fmt::Display for SimJoinError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Cancelled => f.write_str("simulated task cancelled"),
        }
    }
}

impl std::error::Error for SimJoinError {}

pub struct SimJoinHandle<T> {
    receiver: SimOneshotReceiver<T>,
}

impl<T> Future for SimJoinHandle<T> {
    type Output = Result<T, SimJoinError>;

    fn poll(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Self::Output> {
        Pin::new(&mut self.receiver)
            .poll(cx)
            .map(|res| res.map_err(|_| SimJoinError::Cancelled))
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct SimTimeoutError;

impl fmt::Display for SimTimeoutError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str("simulated timeout elapsed")
    }
}

impl std::error::Error for SimTimeoutError {}

pub struct SimSleep {
    core: Option<Arc<SimCore>>,
    deadline_ns: u64,
    timer_id: u64,
    registered: bool,
}

impl SimSleep {
    fn new(core: Option<Arc<SimCore>>, deadline_ns: u64) -> Self {
        let timer_id = core.as_ref().map(|c| c.next_timer_id()).unwrap_or(0);
        Self {
            core,
            deadline_ns,
            timer_id,
            registered: false,
        }
    }
}

impl Future for SimSleep {
    type Output = ();

    fn poll(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Self::Output> {
        let Some(core) = self.core.as_ref() else {
            return Poll::Ready(());
        };
        if core.now_ns() >= self.deadline_ns {
            if self.registered {
                core.remove_timer(self.deadline_ns, self.timer_id);
                self.registered = false;
            }
            return Poll::Ready(());
        }
        core.register_timer(self.deadline_ns, self.timer_id, cx.waker().clone());
        self.registered = true;
        Poll::Pending
    }
}

impl Drop for SimSleep {
    fn drop(&mut self) {
        if self.registered
            && let Some(core) = self.core.as_ref()
        {
            core.remove_timer(self.deadline_ns, self.timer_id);
        }
    }
}

pub struct SimTimeout<F> {
    future: Pin<Box<F>>,
    sleep: SimSleep,
}

impl<F: Future> Future for SimTimeout<F> {
    type Output = Result<F::Output, SimTimeoutError>;

    fn poll(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Self::Output> {
        let this = self.get_mut();
        if let Poll::Ready(value) = this.future.as_mut().poll(cx) {
            return Poll::Ready(Ok(value));
        }
        if let Poll::Ready(()) = Pin::new(&mut this.sleep).poll(cx) {
            return Poll::Ready(Err(SimTimeoutError));
        }
        Poll::Pending
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum SimOneshotRecvError {
    Closed,
}

impl fmt::Display for SimOneshotRecvError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Closed => f.write_str("simulated oneshot channel closed"),
        }
    }
}

impl std::error::Error for SimOneshotRecvError {}

struct OneshotState<T> {
    value: Option<T>,
    closed: bool,
    waker: Option<Waker>,
}

pub struct SimOneshotSender<T> {
    state: Arc<Mutex<OneshotState<T>>>,
    sent: bool,
}

impl<T> fmt::Debug for SimOneshotSender<T> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("SimOneshotSender")
            .field("sent", &self.sent)
            .finish()
    }
}

impl<T> SimOneshotSender<T> {
    fn channel() -> (Self, SimOneshotReceiver<T>) {
        let state = Arc::new(Mutex::new(OneshotState {
            value: None,
            closed: false,
            waker: None,
        }));
        (
            Self {
                state: Arc::clone(&state),
                sent: false,
            },
            SimOneshotReceiver { state },
        )
    }

    fn cancelled() -> SimOneshotReceiver<T> {
        let state = Arc::new(Mutex::new(OneshotState {
            value: None,
            closed: true,
            waker: None,
        }));
        SimOneshotReceiver { state }
    }
}

impl<T> AsyncOneshotSendExt<T> for SimOneshotSender<T> {
    fn send(mut self, t: T) -> Result<(), T> {
        let waker = {
            let mut state = lock_unpoisoned(&self.state);
            if state.closed {
                self.sent = true;
                return Err(t);
            }
            state.value = Some(t);
            state.closed = true;
            self.sent = true;
            state.waker.take()
        };
        if let Some(waker) = waker {
            waker.wake();
        }
        Ok(())
    }
}

impl<T> Drop for SimOneshotSender<T> {
    fn drop(&mut self) {
        if self.sent {
            return;
        }
        let waker = {
            let mut state = lock_unpoisoned(&self.state);
            state.closed = true;
            state.waker.take()
        };
        if let Some(waker) = waker {
            waker.wake();
        }
    }
}

pub struct SimOneshotReceiver<T> {
    state: Arc<Mutex<OneshotState<T>>>,
}

impl<T> Future for SimOneshotReceiver<T> {
    type Output = Result<T, SimOneshotRecvError>;

    fn poll(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Self::Output> {
        let mut state = lock_unpoisoned(&self.state);
        if let Some(value) = state.value.take() {
            return Poll::Ready(Ok(value));
        }
        if state.closed {
            return Poll::Ready(Err(SimOneshotRecvError::Closed));
        }
        state.waker = Some(cx.waker().clone());
        Poll::Pending
    }
}

impl<T> Drop for SimOneshotReceiver<T> {
    fn drop(&mut self) {
        let mut state = lock_unpoisoned(&self.state);
        state.closed = true;
        state.waker = None;
    }
}

#[derive(Debug, Default, PartialEq, Eq)]
pub struct SimRuntime;

impl AsyncRuntime for SimRuntime {
    type JoinError = SimJoinError;
    type JoinHandle<T: Send + 'static> = SimJoinHandle<T>;
    type Sleep = SimSleep;
    type Instant = SimInstant;
    type TimeoutError = SimTimeoutError;
    type Timeout<R, T: Future<Output = R> + Send> = SimTimeout<T>;
    type ThreadLocalRng = SimRng;
    type OneshotSender<T: Send> = SimOneshotSender<T>;
    type OneshotReceiverError = SimOneshotRecvError;
    type OneshotReceiver<T: Send> = SimOneshotReceiver<T>;

    fn spawn<T>(future: T) -> Self::JoinHandle<T::Output>
    where
        T: Future + Send + 'static,
        T::Output: Send + 'static,
    {
        match current_sim() {
            Some((core, node_id)) => core.spawn_with_node(node_id, future),
            None => SimJoinHandle {
                receiver: SimOneshotSender::cancelled(),
            },
        }
    }

    fn sleep(duration: Duration) -> Self::Sleep {
        let core = current_sim().map(|(c, _)| c);
        let deadline_ns = core
            .as_ref()
            .map(|c| c.now_ns().saturating_add(duration_to_nanos(duration)))
            .unwrap_or(0);
        SimSleep::new(core, deadline_ns)
    }

    fn sleep_until(deadline: Self::Instant) -> Self::Sleep {
        let core = current_sim().map(|(c, _)| c);
        SimSleep::new(core, deadline.0)
    }

    fn timeout<R, F: Future<Output = R> + Send>(
        duration: Duration,
        future: F,
    ) -> Self::Timeout<R, F> {
        SimTimeout {
            future: Box::pin(future),
            sleep: Self::sleep(duration),
        }
    }

    fn timeout_at<R, F: Future<Output = R> + Send>(
        deadline: Self::Instant,
        future: F,
    ) -> Self::Timeout<R, F> {
        SimTimeout {
            future: Box::pin(future),
            sleep: Self::sleep_until(deadline),
        }
    }

    fn is_panic(_join_error: &Self::JoinError) -> bool {
        false
    }

    fn thread_rng() -> Self::ThreadLocalRng {
        let seed = current_sim()
            .map(|(core, _)| core.next_u64())
            .unwrap_or(FALLBACK_RNG_SEED);
        SimRng::new(seed)
    }

    fn oneshot<T>() -> (Self::OneshotSender<T>, Self::OneshotReceiver<T>)
    where
        T: Send,
    {
        SimOneshotSender::channel()
    }
}

pub struct SimWorld {
    config: SimConfig,
    core: Arc<SimCore>,
}

impl SimWorld {
    pub fn new(config: SimConfig) -> Result<Self, DBError> {
        config.validate()?;
        let core = SimCore::new(config.seed);
        Ok(Self { config, core })
    }

    pub fn config(&self) -> SimConfig {
        self.config
    }

    pub fn core(&self) -> Arc<SimCore> {
        Arc::clone(&self.core)
    }

    pub fn now_ns(&self) -> u64 {
        self.core.now_ns()
    }

    pub fn now_micros(&self) -> i64 {
        self.core.now_micros()
    }

    pub fn trace_hash(&self) -> u64 {
        self.core.trace_hash()
    }

    pub fn record_trace(&self, kind: u8, node_id: u64, detail: u64) {
        self.core.record_trace(kind, node_id, detail);
    }

    pub fn next_u64(&self) -> u64 {
        self.core.next_u64()
    }

    pub fn gen_range_u64(&self, min_inclusive: u64, max_inclusive: u64) -> u64 {
        self.core.gen_range_u64(min_inclusive, max_inclusive)
    }

    pub fn enter<R>(&self, f: impl FnOnce() -> R) -> R {
        let _guard = enter_scope(Arc::clone(&self.core), None);
        f()
    }

    pub fn enter_node<R>(&self, node_id: u64, f: impl FnOnce() -> R) -> R {
        let _guard = enter_scope(Arc::clone(&self.core), Some(node_id));
        f()
    }

    pub fn spawn<T: Send + 'static>(
        &self,
        fut: impl Future<Output = T> + Send + 'static,
    ) -> SimJoinHandle<T> {
        self.core.spawn_with_node(None, fut)
    }

    pub fn spawn_for_node<T: Send + 'static>(
        &self,
        node_id: u64,
        fut: impl Future<Output = T> + Send + 'static,
    ) -> SimJoinHandle<T> {
        self.core.spawn_with_node(Some(node_id), fut)
    }

    pub fn cancel_node_tasks(&self, node_id: u64) -> usize {
        self.core.cancel_node_tasks(node_id)
    }

    pub fn step_ready(&self) -> bool {
        self.core.step_ready(self.config.randomize_ready_order)
    }

    pub fn run_until_idle(&self, max_polls: usize) -> usize {
        let mut polls = 0usize;
        while polls < max_polls && self.step_ready() {
            polls += 1;
        }
        polls
    }

    pub fn advance_to_next_timer(&self) -> Option<u64> {
        self.core.advance_to_next_timer()
    }

    pub fn advance_time(&self, duration: Duration) {
        let target_ns = self.now_ns().saturating_add(duration_to_nanos(duration));
        let mut steps = 0usize;
        while steps < self.config.max_steps {
            if self.step_ready() {
                steps += 1;
                continue;
            }
            match self.core.next_timer_deadline() {
                Some(next_ns) if next_ns <= target_ns => {
                    if self.core.advance_to_next_timer().is_some() {
                        steps += 1;
                    } else {
                        break;
                    }
                }
                _ => break,
            }
        }
        self.core.now_ns.fetch_max(target_ns, Ordering::AcqRel);
    }

    pub fn block_on<F: Future>(&self, fut: F) -> Result<F::Output, DBError> {
        self.block_on_scoped(None, fut)
    }

    pub fn block_on_node<F: Future>(&self, node_id: u64, fut: F) -> Result<F::Output, DBError> {
        self.block_on_scoped(Some(node_id), fut)
    }

    fn block_on_scoped<F: Future>(
        &self,
        node_id: Option<u64>,
        fut: F,
    ) -> Result<F::Output, DBError> {
        let max_virtual_time_ns = self
            .config
            .max_virtual_time_ms
            .saturating_mul(1_000_000);
        let flag = Arc::new(FlagWaker(AtomicBool::new(true)));
        let waker = Waker::from(Arc::clone(&flag));
        let mut cx = Context::from_waker(&waker);
        let mut fut = pin!(fut);
        let mut steps = 0usize;

        loop {
            if steps >= self.config.max_steps {
                return Err(DBError::StorageError(
                    "simulation exceeded max_steps budget".to_string(),
                ));
            }
            if self.now_ns() > max_virtual_time_ns {
                return Err(DBError::StorageError(
                    "simulation exceeded max_virtual_time_ms budget".to_string(),
                ));
            }

            if flag.0.swap(false, Ordering::AcqRel) {
                let guard = enter_scope(Arc::clone(&self.core), node_id);
                let result = fut.as_mut().poll(&mut cx);
                drop(guard);
                if let Poll::Ready(output) = result {
                    return Ok(output);
                }
                steps += 1;
                continue;
            }

            if self.step_ready() {
                steps += 1;
                continue;
            }

            if let Some(next_ns) = self.core.next_timer_deadline() {
                if next_ns > max_virtual_time_ns {
                    return Err(DBError::StorageError(
                        "simulation exceeded max_virtual_time_ms budget".to_string(),
                    ));
                }
                self.core.advance_to_next_timer();
                steps += 1;
                continue;
            }

            if flag.0.load(Ordering::Acquire) {
                continue;
            }

            return Err(DBError::StorageError(
                "simulation deadlock: root future pending with no ready tasks or timers"
                    .to_string(),
            ));
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::future::poll_fn;
    use std::sync::atomic::AtomicUsize;

    #[test]
    fn sim_config_defaults_fail_closed() {
        let default = SimConfig::default();
        assert!(!default.enabled);
        assert!(SimWorld::new(default).is_err());
        assert!(SimWorld::new(SimConfig::enabled(42).with_max_steps(0)).is_err());
        assert!(SimWorld::new(SimConfig::enabled(42).with_max_virtual_time_ms(0)).is_err());
        assert!(SimWorld::new(SimConfig::enabled(42)).is_ok());
    }

    #[test]
    fn sim_virtual_sleep_ten_seconds_runs_instantly() {
        let world = SimWorld::new(SimConfig::enabled(7)).expect("world");
        let start = std::time::Instant::now();
        world
            .block_on(async {
                SimRuntime::sleep(Duration::from_secs(10)).await;
            })
            .expect("block_on");
        let elapsed = start.elapsed();
        assert!(elapsed < Duration::from_millis(500));
        assert!(world.now_ns() >= Duration::from_secs(10).as_nanos() as u64);
    }

    #[test]
    fn sim_dropped_sleep_cleans_up_timer() {
        let world = SimWorld::new(SimConfig::enabled(11)).expect("world");
        world
            .block_on(async {
                let mut sleep = Box::pin(SimRuntime::sleep(Duration::from_secs(5)));
                let _ = poll_fn(|cx| {
                    let _ = sleep.as_mut().poll(cx);
                    Poll::Ready(())
                })
                .await;
                drop(sleep);
            })
            .expect("block_on");
        assert!(world.advance_to_next_timer().is_none());
    }

    #[test]
    fn sim_self_wake_during_poll_is_not_lost() {
        let world = SimWorld::new(SimConfig::enabled(19)).expect("world");
        let done = Arc::new(AtomicBool::new(false));
        let done_clone = Arc::clone(&done);
        let handle = world.spawn(async move {
            let mut yielded = false;
            poll_fn(|cx| {
                if !yielded {
                    yielded = true;
                    cx.waker().wake_by_ref();
                    Poll::Pending
                } else {
                    done_clone.store(true, Ordering::Release);
                    Poll::Ready(99u64)
                }
            })
            .await
        });
        let value = world
            .block_on(handle)
            .expect("block_on")
            .expect("join result");
        assert_eq!(value, 99);
        assert!(done.load(Ordering::Acquire));
    }

    #[test]
    fn sim_timeout_ok_and_elapsed() {
        let world = SimWorld::new(SimConfig::enabled(23)).expect("world");
        let (ok_res, err_res) = world
            .block_on(async {
                let ok_res = SimRuntime::timeout(Duration::from_secs(5), async {
                    SimRuntime::sleep(Duration::from_millis(20)).await;
                    42u64
                })
                .await;
                let err_res = SimRuntime::timeout(Duration::from_millis(10), async {
                    SimRuntime::sleep(Duration::from_secs(5)).await;
                    7u64
                })
                .await;
                (ok_res, err_res)
            })
            .expect("block_on");
        assert_eq!(ok_res, Ok(42));
        assert_eq!(err_res, Err(SimTimeoutError));
    }

    #[test]
    fn sim_cancel_node_tasks_isolates_nodes() {
        let world = SimWorld::new(SimConfig::enabled(31)).expect("world");
        let n1_count = Arc::new(AtomicUsize::new(0));
        let n2_count = Arc::new(AtomicUsize::new(0));
        let n1_clone = Arc::clone(&n1_count);
        let n2_clone = Arc::clone(&n2_count);

        let h1 = world.spawn_for_node(1, async move {
            SimRuntime::sleep(Duration::from_millis(50)).await;
            n1_clone.fetch_add(1, Ordering::AcqRel);
        });
        let h2 = world.spawn_for_node(2, async move {
            SimRuntime::sleep(Duration::from_millis(50)).await;
            n2_clone.fetch_add(1, Ordering::AcqRel);
            123u64
        });

        let cancelled = world.cancel_node_tasks(1);
        assert_eq!(cancelled, 1);

        let (r1, r2) = world
            .block_on(async { (h1.await, h2.await) })
            .expect("block_on");
        assert_eq!(r1, Err(SimJoinError::Cancelled));
        assert_eq!(r2, Ok(123));
        assert_eq!(n1_count.load(Ordering::Acquire), 0);
        assert_eq!(n2_count.load(Ordering::Acquire), 1);
    }

    #[test]
    fn sim_same_seed_produces_identical_trace_hash() {
        fn run_scenario(seed: u64) -> (u64, u64) {
            let world = SimWorld::new(SimConfig::enabled(seed)).expect("world");
            let mut handles = Vec::new();
            for node_id in 1..=3u64 {
                let h = world.spawn_for_node(node_id, async move {
                    let mut rng = SimRuntime::thread_rng();
                    let delay = 5 + (rng.next_u64() % 20);
                    SimRuntime::sleep(Duration::from_millis(delay)).await;
                    node_id.wrapping_mul(100).wrapping_add(delay)
                });
                handles.push(h);
            }
            let sum = world
                .block_on(async {
                    let mut total = 0u64;
                    for h in handles {
                        total = total.wrapping_add(h.await.unwrap_or(0));
                    }
                    total
                })
                .expect("block_on");
            (sum, world.trace_hash())
        }

        let run_a = run_scenario(2026);
        let run_b = run_scenario(2026);
        let run_c = run_scenario(2027);
        assert_eq!(run_a, run_b);
        assert_ne!(run_a.1, run_c.1);
    }

    #[test]
    fn sim_runtime_satisfies_openraft_async_runtime() {
        fn assert_runtime<R: AsyncRuntime>() {}
        assert_runtime::<SimRuntime>();
    }
}
