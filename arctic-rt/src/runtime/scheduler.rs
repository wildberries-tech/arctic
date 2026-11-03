use crossbeam_deque::{Injector, Steal, Worker};
use std::cell::{OnceCell, RefCell};
use std::collections::VecDeque;
use std::sync::atomic::{AtomicU64, Ordering};

use crate::{runtime::eventfd::EventFd, task::TaskRef};

const FLAG_PARKED: u64 = 1 << 0;
const FLAG_DEAD: u64 = 1 << 1;
const FLAG_WAKE_PENDING: u64 = 1 << 2;
const FLAG_BLOCK_ON_WOKEN: u64 = 1 << 3;

const SEQ_SHIFT: u32 = 32;
const SEQ_ONE: u64 = 1u64 << SEQ_SHIFT; // Increment the wake-generation portion of the state.

#[inline]
pub(super) fn seq(x: u64) -> u32 {
    (x >> SEQ_SHIFT) as u32
}

pub(crate) struct Scheduler {
    /// Eventfd whose registered read wakes a runtime blocked in io_uring_enter.
    pub(super) eventfd: EventFd,

    /// Atomic wake generation and parked, shutdown and notification flags.
    state: AtomicU64,

    /// Owns task references enqueued by threads other than the task owner.
    global_queue: Injector<TaskRef>,

    /// Owner-thread FIFO. Retains its allocation when drained.
    local_queue: RefCell<VecDeque<TaskRef>>,

    /// Lazily allocated staging buffer for the injector's bounded batch transfer.
    /// It is drained into local_queue before a task is polled.
    remote_batch: OnceCell<Worker<TaskRef>>,

    /// Maximum polls per pass
    wake_batch: usize,
}

// SAFETY: Cross-thread wakeups use atomic state and the concurrent global queue.
// The runtime must keep local queue and batch-buffer access on its owning thread.
// TODO: Encode owner-thread access separately from cross-thread notifications.
// Send/Sync alone do not make poll or is_empty safe on a remote thread.
unsafe impl Send for Scheduler {}
unsafe impl Sync for Scheduler {}

impl Scheduler {
    #[cfg(test)]
    pub(crate) fn new() -> std::io::Result<Self> {
        Ok(Self {
            eventfd: EventFd::new()?,
            state: AtomicU64::new(0),
            global_queue: Injector::new(),
            local_queue: RefCell::new(VecDeque::with_capacity(64)),
            remote_batch: OnceCell::new(),
            wake_batch: 61,
        })
    }

    pub(crate) fn new_with(wake_batch: usize) -> std::io::Result<Self> {
        Ok(Self {
            eventfd: EventFd::new()?,
            state: AtomicU64::new(0),
            global_queue: Injector::new(),
            local_queue: RefCell::new(VecDeque::with_capacity(64)),
            remote_batch: OnceCell::new(),
            wake_batch,
        })
    }

    pub(super) fn clear_pending_wakeup(&self) {
        self.state.fetch_and(!FLAG_WAKE_PENDING, Ordering::AcqRel);
    }

    #[inline]
    pub(super) fn park(&self) {
        self.state.fetch_or(FLAG_PARKED, Ordering::Release);
    }

    #[inline]
    pub(super) fn unpark(&self) {
        self.state.fetch_and(!FLAG_PARKED, Ordering::AcqRel);
    }

    pub(crate) fn is_empty(&self) -> bool {
        self.local_queue.borrow().is_empty() && self.global_queue.is_empty()
    }

    fn notify_with_flags(&self, flags: u64) {
        let mut cur = self.state.load(Ordering::Acquire);
        loop {
            let mut next = cur.wrapping_add(SEQ_ONE) | flags;

            // Coalesce eventfd writes while a parked wakeup is already pending.
            let should_notify = (cur & FLAG_PARKED) != 0 && (cur & FLAG_WAKE_PENDING) == 0;
            if should_notify {
                next |= FLAG_WAKE_PENDING;
            }

            match self
                .state
                .compare_exchange_weak(cur, next, Ordering::Release, Ordering::Acquire)
            {
                Ok(_) => {
                    if should_notify {
                        self.eventfd.notify();
                    }
                    break;
                }
                Err(actual) => cur = actual,
            }
        }
    }

    /// Schedule the task on its owning runtime.
    pub(crate) fn enqueue(&self, task: &TaskRef) {
        // Reject the request if the DEAD flag is already observed. An enqueue
        // that passed this check can still race with the start of shutdown.
        if self.is_dead() {
            return;
        }

        // TODO(metric): Increment queued tasks and record enqueue time, including remote wakes.
        let task = task.clone();

        if crate::utils::current_thread_id() == task.thread {
            // Owner-thread wakeups can use the local queue directly.
            self.local_queue.borrow_mut().push_back(task);
        } else {
            self.global_queue.push(task);

            // Publish a new wake generation and wake the runtime if it is parked.
            self.notify_with_flags(0);
        }
    }

    pub(crate) fn reset_block_on_woken(&self) -> bool {
        (self.state.fetch_and(!FLAG_BLOCK_ON_WOKEN, Ordering::AcqRel) & FLAG_BLOCK_ON_WOKEN) != 0
    }

    pub(crate) fn block_on_woken(&self) -> bool {
        self.state.load(Ordering::Acquire) & FLAG_BLOCK_ON_WOKEN != 0
    }

    pub(crate) fn notify_block_on(&self) {
        self.notify_with_flags(FLAG_BLOCK_ON_WOKEN);
    }

    /// Poll queued tasks. Must be called only on the owning runtime thread.
    pub(crate) fn poll(&self) {
        let mut remaining = self.wake_batch;
        while let Some(mut task) = self.take_wake_batch() {
            // TODO(metric): Decrement queued tasks and record this task's queue-wait time.
            if task.poll() {
                // TODO(metric): Increment queued tasks and reset enqueue time on rescheduling.
                self.local_queue.borrow_mut().push_back(task);
            }

            remaining = remaining.saturating_sub(1);
            if self.wake_batch > 0 && remaining == 0 {
                break;
            }
        }
    }

    /// Take a local task, or steal a global batch. Owner thread only.
    pub(crate) fn take_wake_batch(&self) -> Option<TaskRef> {
        if let Some(task) = self.local_queue.borrow_mut().pop_front() {
            return Some(task);
        }
        if self.global_queue.is_empty() {
            return None;
        }

        let batch = self.remote_batch.get_or_init(Worker::new_fifo);
        loop {
            match self.global_queue.steal_batch_and_pop(batch) {
                Steal::Success(task) => {
                    // The injector transfers a bounded FIFO batch. Its scratch
                    // Worker stays small. Only the persistent deque grows with
                    // the runtime's ready-task count.
                    self.local_queue
                        .borrow_mut()
                        .extend(std::iter::from_fn(|| batch.pop()));
                    return Some(task);
                }
                Steal::Empty => return None,
                Steal::Retry => continue,
            }
        }
    }

    pub(super) fn state(&self) -> u64 {
        self.state.load(Ordering::Acquire)
    }

    pub(super) fn dead(&self) {
        self.state.fetch_or(FLAG_DEAD, Ordering::Release);
    }

    fn is_dead(&self) -> bool {
        self.state.load(Ordering::Acquire) & FLAG_DEAD != 0
    }
}
