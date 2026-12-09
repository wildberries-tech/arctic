use crossbeam_deque::{Injector, Steal, Worker};
use std::cell::{Cell, OnceCell, RefCell};
use std::collections::VecDeque;
use std::sync::atomic::{AtomicU64, Ordering};
use std::thread::ThreadId;

use crate::{
    runtime::eventfd::EventFd,
    task::TaskRef,
    utils::{cached_current_thread_id, current_thread_id},
};

const FLAG_PARKED: u64 = 1 << 0;
const FLAG_DEAD: u64 = 1 << 1;
const FLAG_WAKE_PENDING: u64 = 1 << 2;
// TODO: Decide whether to reject block_on during shutdown or allow root wakeups.
// DEAD currently suppresses even the initial wake, so block_on from a task
// destructor can hang.
const FLAG_BLOCK_ON_WOKEN: u64 = 1 << 3;

const SEQ_SHIFT: u32 = 32;
const SEQ_ONE: u64 = 1u64 << SEQ_SHIFT; // Increment the wake-generation portion of the state.

#[inline]
pub(super) fn seq(x: u64) -> u32 {
    (x >> SEQ_SHIFT) as u32
}

pub(crate) struct Scheduler {
    /// Thread that owns the run queues and task-local state.
    owner_thread: ThreadId,

    /// Eventfd whose registered read wakes a runtime blocked in io_uring_enter.
    pub(super) eventfd: EventFd,

    /// Atomic wake generation and parked, shutdown and notification flags.
    state: AtomicU64,

    /// Owns task references enqueued by threads other than the task owner.
    global_queue: Injector<TaskRef>,

    /// Owner-thread FIFO. Retains its allocation when drained.
    local_queue: RefCell<VecDeque<TaskRef>>,

    /// The owner thread has stopped polling and scheduling tasks.
    local_closed: Cell<bool>,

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
        Self::new_with(61)
    }

    pub(crate) fn new_with(wake_batch: usize) -> std::io::Result<Self> {
        Ok(Self {
            owner_thread: current_thread_id(),
            eventfd: EventFd::new()?,
            state: AtomicU64::new(0),
            global_queue: Injector::new(),
            local_queue: RefCell::new(VecDeque::with_capacity(64)),
            local_closed: Cell::new(false),
            remote_batch: OnceCell::new(),
            wake_batch,
        })
    }

    pub(crate) fn is_owner_thread(&self) -> bool {
        cached_current_thread_id() == Some(self.owner_thread)
    }

    pub(super) fn is_closed(&self) -> bool {
        self.local_closed.get()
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

    fn notify_with_flags(&self, flags: u64) -> bool {
        let mut cur = self.state.load(Ordering::Acquire);
        loop {
            if cur & FLAG_DEAD != 0 {
                return false;
            }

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
                    return true;
                }
                Err(actual) => cur = actual,
            }
        }
    }

    /// Schedule the task on its owning runtime.
    pub(crate) fn enqueue(&self, task: &TaskRef) {
        if self.is_owner_thread() {
            if !self.local_closed.get() {
                self.local_queue.borrow_mut().push_back(task.clone());
            }
        } else {
            self.global_queue.push(task.clone());

            // If shutdown won the race after this push, drain the late entries here.
            if !self.notify_with_flags(0) {
                self.clear_global_queue();
            }
        }
    }

    pub(crate) fn reset_block_on_woken(&self) -> bool {
        (self.state.fetch_and(!FLAG_BLOCK_ON_WOKEN, Ordering::AcqRel) & FLAG_BLOCK_ON_WOKEN) != 0
    }

    pub(crate) fn block_on_woken(&self) -> bool {
        self.state.load(Ordering::Acquire) & FLAG_BLOCK_ON_WOKEN != 0
    }

    pub(crate) fn notify_block_on(&self) {
        // The wait path can invoke a tracing subscriber after setting PARKED.
        if self.is_owner_thread() && self.state.load(Ordering::Relaxed) & FLAG_PARKED == 0 {
            if !self.local_closed.get() {
                // The owner will check this bit before it can park.
                self.state.fetch_or(FLAG_BLOCK_ON_WOKEN, Ordering::Relaxed);
            }
        } else {
            self.notify_with_flags(FLAG_BLOCK_ON_WOKEN);
        }
    }

    /// Poll queued tasks. Must be called only on the owning runtime thread.
    pub(crate) fn poll(&self) {
        if self.local_closed.get() {
            return;
        }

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

    #[inline]
    pub(super) fn state(&self) -> u64 {
        self.state.load(Ordering::Acquire)
    }

    /// Close and drain the run queues on the owner thread.
    pub(super) fn dead(&self) {
        self.local_closed.set(true);
        // Acquire the pushes whose notification CAS won before DEAD.
        self.state.fetch_or(FLAG_DEAD, Ordering::AcqRel);
        drop(self.local_queue.take());
        self.clear_global_queue();
    }

    fn clear_global_queue(&self) {
        // A live task is retained by the incomplete-task list. Releasing the
        // queue reference on a remote thread follows the same rules as a waker.
        loop {
            match self.global_queue.steal() {
                Steal::Success(task) => drop(task),
                Steal::Empty => return,
                Steal::Retry => continue,
            }
        }
    }
}

#[cfg(all(test, not(loom)))]
mod tests {
    use std::{sync::Arc, thread};

    use super::{FLAG_BLOCK_ON_WOKEN, FLAG_WAKE_PENDING, Scheduler, seq};
    use crate::utils::cached_current_thread_id;

    #[test]
    fn block_on_wakes_notify_parked_owner() {
        let scheduler = Arc::new(Scheduler::new().unwrap());

        scheduler.notify_block_on();
        assert_eq!(scheduler.state(), FLAG_BLOCK_ON_WOKEN);
        assert!(scheduler.reset_block_on_woken());

        scheduler.park();
        scheduler.notify_block_on();
        let state = scheduler.state();
        assert_eq!(seq(state), 1);
        assert_ne!(state & FLAG_WAKE_PENDING, 0);
        assert!(scheduler.reset_block_on_woken());
        scheduler.clear_pending_wakeup();

        let remote = Arc::clone(&scheduler);
        thread::spawn(move || remote.notify_block_on())
            .join()
            .unwrap();
        let state = scheduler.state();
        assert_eq!(seq(state), 2);
        assert_ne!(state & FLAG_WAKE_PENDING, 0);
        assert!(scheduler.reset_block_on_woken());
        scheduler.unpark();

        scheduler.dead();
        scheduler.notify_block_on();
        assert!(!scheduler.block_on_woken());
    }

    #[test]
    fn remote_wake_does_not_initialize_thread_id() {
        let scheduler = Scheduler::new().unwrap();

        thread::scope(|scope| {
            scope.spawn(|| {
                assert_eq!(cached_current_thread_id(), None);
                scheduler.notify_block_on();
                assert_eq!(cached_current_thread_id(), None);
            });
        });

        assert!(scheduler.reset_block_on_woken());
    }
}
