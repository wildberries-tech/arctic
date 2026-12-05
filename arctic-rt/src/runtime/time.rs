//! Runtime timers and time limits for futures.
//!
//! Timer creation uses the current runtime and can fail with TimerError.
//! A timer yields a result with TimerError. Registration starts when it is polled.
//! `Timer::never` always remains pending and does not require a current runtime.
//!
//! `TimeoutBackendConfig` selects the backend:
//! - `IoUring` (the default) submits `Op::timeout` on first poll if the deadline
//!   is still in the future. An already-expired timer completes immediately.
//! - `BtreeMap` stores deadlines in a shared sorted map.
//! - `TimeWheel` stores deadlines in configurable slots and time lines.
//!
//! Reactor-backed timers register or update their wakers on poll. The runtime wakes
//! expired timers and uses the next deadline when waiting for I/O. Dropping a timer
//! removes its registration when the reactor can be borrowed. An io_uring timer's
//! pending operation follows the resource-lifetime rules of `Op`.
//!
//! `TimeoutExt::timeout` and `maybe_timeout` return `Result<Timeout<_>>`. The wrapper
//! returns `Some(output)` when the inner future is ready and `None` when the timer
//! finishes, including with an error. The inner future is polled first, so it wins
//! when both are ready in the same poll. `maybe_timeout(None)` uses `Timer::never`.

mod time_line;
mod time_slot;
pub mod time_wheel;
mod timeout;

use std::cell::RefCell;
use std::collections::BTreeMap;
use std::io;
use std::num::{NonZeroU32, NonZeroUsize};
use std::pin::Pin;
use std::rc::Weak;
use std::task::{Context, Poll, Waker};
use std::time::{Duration, Instant};

use futures::future::FusedFuture;
use io_uring::types::TimeoutFlags;

use crate::op::{Op, timeout::Timeout as TimeoutOp};
use crate::{Runtime, runtime};

use self::time_slot::Slot;
use self::time_wheel::TimeWheel;
pub use self::timeout::{Timeout, TimeoutExt};

#[derive(Debug, thiserror::Error)]
#[non_exhaustive]
pub enum TimerError {
    #[error("No runtime in current thread")]
    NoRuntime,
    #[error("Failed to access the current runtime: {0}")]
    RuntimeAccess(#[from] std::thread::AccessError),
    #[error(transparent)]
    Io(#[from] io::Error),
    #[error("Timer duration is out of range: {0:?}")]
    InvalidDuration(Duration),
    #[error("Timer reactor has shut down")]
    ReactorGone,
    #[error("Slot duration exceeds the window")]
    SlotDurationExceedsWindow,
    #[error("Time line has not started")]
    BeforeTimeLine,
    #[error("Time line is over")]
    AfterTimeLine,
    #[error("Timer deadline precedes the last check")]
    DeadlineInPast,
    #[error("Missing time line at index {0}")]
    MissingTimeLine(usize),
}

#[derive(Debug, Clone, Copy, Eq, PartialEq, PartialOrd, Ord)]
pub struct TimerId(u64);

impl TimerId {
    pub fn next() -> Self {
        static COUNTER: std::sync::atomic::AtomicU64 = std::sync::atomic::AtomicU64::new(0);
        TimerId(COUNTER.fetch_add(1, std::sync::atomic::Ordering::Relaxed))
    }

    fn zero() -> Self {
        TimerId(0)
    }
}

#[derive(Debug)]
enum SleepInner {
    Reactor {
        until: Instant,
        reactor: Weak<RefCell<Reactor>>,
    },
    IoUring {
        until: Instant,
        op: Option<Op<TimeoutOp>>,
    },
    Disabled,
}

#[must_use = "futures do nothing unless polled"]
#[derive(Debug)]
pub struct Timer {
    id: Option<TimerId>,
    inner: SleepInner,
}

impl Timer {
    pub fn after(duration: Duration) -> Result<Self, TimerError> {
        Self::until(
            Instant::now()
                .checked_add(duration)
                .ok_or(TimerError::InvalidDuration(duration))?,
        )
    }

    pub fn until(until: Instant) -> Result<Self, TimerError> {
        let reactor =
            runtime::with_current(Runtime::reactor_weak).map_err(|_| TimerError::NoRuntime)?;
        let inner = reactor
            .map(|reactor| SleepInner::Reactor { until, reactor })
            .unwrap_or(SleepInner::IoUring { until, op: None });

        Ok(Self { id: None, inner })
    }

    pub fn never() -> Self {
        Self {
            id: None,
            inner: SleepInner::Disabled,
        }
    }

    pub fn is_same(&self, until: Instant) -> bool {
        match &self.inner {
            SleepInner::Reactor { until: t, .. } => *t == until,
            SleepInner::IoUring { until: t, .. } => *t == until,
            SleepInner::Disabled => false,
        }
    }

    pub fn will_fire(&self) -> bool {
        !matches!(self.inner, SleepInner::Disabled)
    }
}

impl Future for Timer {
    type Output = Result<(), TimerError>;

    fn poll(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Self::Output> {
        let this = self.get_mut();

        loop {
            match &mut this.inner {
                SleepInner::Disabled => return Poll::Pending,

                SleepInner::IoUring {
                    until,
                    op: Some(fut),
                } => {
                    let result = futures::ready!(Pin::new(fut).poll(cx));
                    // Remove the completed operation. The retained ID records completion for FusedFuture.
                    this.inner = SleepInner::IoUring {
                        until: *until,
                        op: None,
                    };
                    return Poll::Ready(result.flatten().map_err(TimerError::from));
                }

                SleepInner::Reactor { until, reactor } => {
                    if Instant::now() >= *until {
                        return Poll::Ready(Ok(()));
                    }

                    let waker = cx.waker();

                    // Register this timer or update its existing waker.
                    if let Some(reactor) = reactor.upgrade() {
                        reactor.borrow_mut().update_timer(this, waker)?;
                    } else {
                        return Poll::Ready(Err(TimerError::ReactorGone));
                    }

                    // A successful reactor update assigns an ID.
                    debug_assert!(this.id.is_some());

                    return Poll::Pending;
                }

                SleepInner::IoUring { until, op: None } => {
                    let now = Instant::now();
                    if now >= *until {
                        return Poll::Ready(Ok(()));
                    }

                    let ts = *until - now;
                    let flags = TimeoutFlags::BOOTTIME | TimeoutFlags::ETIME_SUCCESS;

                    this.id = Some(TimerId::next());

                    this.inner = SleepInner::IoUring {
                        until: *until,
                        op: Some(Op::timeout(ts.into(), 0, flags)),
                    };
                }
            }
        }
    }
}

impl FusedFuture for Timer {
    fn is_terminated(&self) -> bool {
        match &self.inner {
            SleepInner::Disabled => false,
            SleepInner::IoUring { op: Some(_), .. } => false,
            SleepInner::Reactor { until, .. } => Instant::now() >= *until,
            // Before first poll there is no ID. After completion the assigned ID remains.
            SleepInner::IoUring { until, op: None } => {
                self.id.is_some() || Instant::now() >= *until
            }
        }
    }
}

impl Drop for Timer {
    fn drop(&mut self) {
        if let Some(id) = self.id
            && let SleepInner::Reactor { until, reactor } = &self.inner
        {
            // A reactor callback may drop a timer while already borrowing the reactor.
            // Avoid a nested mutable borrow in that case.
            if let Some(reactor) = reactor.upgrade()
                && let Ok(mut borrowed) = reactor.try_borrow_mut()
            {
                borrowed.remove_timer(*until, id);
            } else {
                // Cleanup is best-effort if the reactor has gone away or is already borrowed.
                tracing::debug!("Remove timer error: reactor not exists");
            }
        }
    }
}

#[derive(Debug)]
pub(crate) struct Reactor {
    pub(super) next_check: Option<Instant>,
    pub(super) timers: TimeoutBackend,
}

impl Reactor {
    pub(crate) fn process_timers(&mut self) -> Result<(), TimerError> {
        if self.next_check.is_none() && self.timers.is_empty() {
            trace!("No sheduled timers");
            return Ok(());
        }

        let now = Instant::now();

        if let Some(next_check) = self.next_check
            && now < next_check
        {
            trace!("No timers to process");
            return Ok(());
        }

        trace!("Wake timer");
        self.timers.wake_ready(now)?;
        self.set_next_check();
        Ok(())
    }

    fn set_next_check(&mut self) {
        // Cache the backend's reported next-check time.
        self.next_check = self.timers.next_check();
    }

    fn update_timer(&mut self, timer: &mut Timer, waker: &Waker) -> Result<(), TimerError> {
        let id = timer.id.unwrap_or_else(|| {
            let id = TimerId::next();
            timer.id = Some(id);
            id
        });

        let SleepInner::Reactor { until, .. } = &timer.inner else {
            unreachable!("update_timer called for non-reactor timer");
        };

        self.timers.update_timer(id, *until, waker)?;
        self.next_check = self.timers.next_check();
        Ok(())
    }

    fn remove_timer(&mut self, when: Instant, id: TimerId) {
        self.timers.remove_timer(id, when);
        self.next_check = self.timers.next_check();
    }
}

pub trait TimerBackend {
    fn wake_ready(&mut self, now: Instant) -> Result<(), TimerError>;
    fn next_check(&self) -> Option<Instant>;
    fn update_timer(&mut self, id: TimerId, when: Instant, waker: &Waker)
    -> Result<(), TimerError>;
    fn remove_timer(&mut self, id: TimerId, when: Instant);
    fn is_empty(&self) -> bool;
}

#[derive(Debug, Default)]
pub struct BtreeMapTimers(BTreeMap<Slot, Waker>);

impl BtreeMapTimers {
    fn take_before(&mut self, now: Instant) -> BTreeMap<Slot, Waker> {
        let pending: BTreeMap<Slot, Waker> = self
            .0
            .split_off(&Slot::with_id(TimerId::zero(), now))
            .into_iter()
            .collect();

        std::mem::replace(&mut self.0, pending)
    }
}

impl TimerBackend for BtreeMapTimers {
    fn wake_ready(&mut self, now: Instant) -> Result<(), TimerError> {
        let pending = self.0.split_off(&Slot::with_id(TimerId(u64::MAX), now));
        let ready = std::mem::replace(&mut self.0, pending);

        for (_, waker) in ready {
            waker.wake_by_ref();
        }
        Ok(())
    }

    fn next_check(&self) -> Option<Instant> {
        self.0.keys().next().map(|slot| slot.when())
    }

    fn update_timer(
        &mut self,
        id: TimerId,
        when: Instant,
        waker: &Waker,
    ) -> Result<(), TimerError> {
        self.0
            .entry(Slot::with_id(id, when))
            .and_modify(|w| {
                trace!("Timer updated: {id:?}");
                if !w.will_wake(waker) {
                    *w = waker.clone();
                }
            })
            .or_insert_with(|| waker.clone());

        Ok(())
    }

    fn remove_timer(&mut self, id: TimerId, when: Instant) {
        if self.0.remove(&Slot::with_id(id, when)).is_some() {
            trace!("Timer removed: {id:?}");
        } else {
            trace!("Timer not found: {id:?}");
        }
    }

    fn is_empty(&self) -> bool {
        self.0.is_empty()
    }
}

#[derive(Clone, Debug, Default, Eq, PartialEq)]
pub enum TimeoutBackendConfig {
    BtreeMap,
    TimeWheel(TimeWheelConfig),
    #[default]
    IoUring,
}

/// Configuration for the time-wheel timeout backend.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct TimeWheelConfig {
    /// Time span of each consecutive time line. Defaults to 1 second.
    pub window: Duration,

    /// Logical slot duration, shared by all time lines. Defaults to 1 millisecond.
    pub slot_duration: Duration,

    /// Maximum entries in each logical time slot. Full slots spill into the
    /// overflow map. This does not change slot duration. Defaults to 5.
    pub subslots: NonZeroUsize,

    /// Number of time lines. Defaults to 3.
    pub time_lines: NonZeroU32,

    /// Reserved initial offset. Defaults to None and is currently ignored
    /// by the runtime builder, which passes no offset to `TimeWheel::new`.
    pub start_offset: Option<Duration>,
}

impl TimeWheelConfig {
    pub const fn default_window() -> Duration {
        Duration::from_secs(1)
    }

    pub const fn default_slot_duration() -> Duration {
        Duration::from_millis(1)
    }

    pub const fn default_subslots() -> NonZeroUsize {
        NonZeroUsize::new(5).expect("non-zero")
    }

    pub const fn default_time_lines() -> NonZeroU32 {
        NonZeroU32::new(3).expect("non-zero")
    }
}

impl Default for TimeWheelConfig {
    fn default() -> Self {
        Self {
            window: Self::default_window(),
            slot_duration: Self::default_slot_duration(),
            subslots: Self::default_subslots(),
            time_lines: Self::default_time_lines(),
            start_offset: None,
        }
    }
}

#[derive(Debug)]
pub(super) enum TimeoutBackend {
    BtreeMap(BtreeMapTimers),
    TimeWheel(TimeWheel),
}

impl TimerBackend for TimeoutBackend {
    fn wake_ready(&mut self, now: Instant) -> Result<(), TimerError> {
        match self {
            TimeoutBackend::BtreeMap(timers) => timers.wake_ready(now),
            TimeoutBackend::TimeWheel(timers) => timers.wake_ready(now),
        }
    }

    fn next_check(&self) -> Option<Instant> {
        match self {
            TimeoutBackend::BtreeMap(timers) => timers.next_check(),
            TimeoutBackend::TimeWheel(timers) => timers.next_check(),
        }
    }

    fn update_timer(
        &mut self,
        id: TimerId,
        when: Instant,
        waker: &Waker,
    ) -> Result<(), TimerError> {
        match self {
            TimeoutBackend::BtreeMap(timers) => timers.update_timer(id, when, waker),
            TimeoutBackend::TimeWheel(timers) => timers.update_timer(id, when, waker),
        }
    }

    fn remove_timer(&mut self, id: TimerId, when: Instant) {
        match self {
            TimeoutBackend::BtreeMap(timers) => timers.remove_timer(id, when),
            TimeoutBackend::TimeWheel(timers) => timers.remove_timer(id, when),
        }
    }

    fn is_empty(&self) -> bool {
        match self {
            TimeoutBackend::BtreeMap(timers) => timers.is_empty(),
            TimeoutBackend::TimeWheel(timers) => timers.is_empty(),
        }
    }
}
