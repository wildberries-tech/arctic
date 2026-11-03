use crate::runtime::scheduler::Scheduler;
use crate::sync::Arc;
use crate::sync::atomic::{AtomicU8, AtomicU32, Ordering, fence};
use std::cell::{Cell, RefCell};
use std::fmt::{self, Debug, Formatter};
use std::ptr::NonNull;
use std::task::Waker;
use std::thread::ThreadId;

/// A live join handle exists. Retain its result until consumed or the handle drops.
/// Stored in the owner-thread-only local state.
pub(crate) const HANDLE: u8 = 1 << 0;

/// An unconsumed result is stored in the task's output stage.
/// Reading or dropping the result clears this owner-thread flag. It cannot
/// coexist with SHUTDOWN.
pub(crate) const OUTPUT: u8 = 1 << 1;

/// Dropping the join handle must discard the future and mark the task READY.
/// This owner-thread flag does not create a lifetime scope: leaking the handle
/// bypasses cancellation, so unsafe scoped-spawn callers must keep borrows valid.
pub(crate) const SCOPED: u8 = 1 << 2;

/// Runtime shutdown discarded the task's in-progress stage.
/// The join handle reports an error. OUTPUT must be clear.
pub(crate) const SHUTDOWN: u8 = 1 << 3;

/// Shared state bit: the task is permanently ready/terminal.
///
/// When `READY` is set:
/// - notifications that observe READY must not enqueue new work,
/// - a queued entry racing with completion may still need to be drained,
/// - `try_notify()` must refuse to stick NOTIFIED,
/// - `unpark()` becomes a no-op and returns `false`,
/// - `park()` must never reschedule the task.
pub(crate) const READY: u8 = 1 << 0;

/// Shared state bit: a wake-up is pending / the task is (or should be) in the run queue.
///
/// This bit is used as a "sticky notification" to coalesce multiple wake-ups:
/// - once set, subsequent `try_notify()` calls return `false` without extra enqueue work,
/// - it is cleared only when the task is about to run (`unpark()`).
pub(crate) const NOTIFIED: u8 = 1 << 1;

/// Shared state bit: a poll has claimed a nonterminal task.
///
/// A terminal task can retain this bit. READY takes precedence.
///
/// Key rule:
/// - If a wake occurs while RUNNING is set, we must not enqueue immediately.
///   Instead, we set NOTIFIED and let the owner reschedule on `park()`.
pub(crate) const RUNNING: u8 = 1 << 2;

/// Shared task metadata and separately borrowed owner-thread state.
///
/// This is the first field of `TaskCell`. Wakers access immutable metadata and
/// atomics through `&Header`. they never borrow the whole task mutably.
/// Local flags, the join waiter and list links use interior mutability and may
/// only be accessed by the owning runtime thread.
///
/// `refs` uses relaxed increments and release decrements, with an acquire fence
/// before destroying the allocation after its last reference is released.
pub(crate) struct Header {
    /// Wrapping task counter local to the creating thread.
    pub(crate) id: u64,
    /// Cross-thread scheduling flags.
    pub(crate) sflags: AtomicU8,
    /// Outstanding owning references.
    pub(crate) refs: AtomicU32,
    /// Type-erased operations for this task representation.
    pub(crate) vtable: &'static RawTaskVTable,
    /// Scheduler that owns this task.
    pub(crate) owner: Arc<Scheduler>,
    /// Thread that may access local state and poll the future.
    pub(crate) thread: ThreadId,
    local: LocalState,
    // TODO(metric): Add enqueue time and per-task polling totals to this header.
}

#[derive(Default)]
struct LocalState {
    flags: Cell<u8>,
    waiter: RefCell<Option<Waker>>,
    links: Links,
}

/// Owner-thread links in the incomplete-task list.
#[derive(Default)]
pub(super) struct Links {
    pub(super) prev: Cell<Option<NonNull<Header>>>,
    pub(super) next: Cell<Option<NonNull<Header>>>,
}

impl Header {
    #[inline]
    pub(super) fn new(id: u64, owner: Arc<Scheduler>, vtable: &'static RawTaskVTable) -> Self {
        Self {
            id,
            sflags: AtomicU8::new(0),
            refs: AtomicU32::new(1),
            vtable,
            owner,
            thread: crate::utils::current_thread_id(),
            local: LocalState::default(),
        }
    }

    #[inline]
    fn local(&self) -> &LocalState {
        &self.local
    }

    #[inline]
    pub(super) fn flags(&self) -> u8 {
        self.local().flags.get()
    }

    #[inline]
    pub(super) fn set_flag(&self, flag: u8) {
        let flags = &self.local().flags;
        flags.set(flags.get() | flag);
    }

    #[inline]
    pub(super) fn clear_flag(&self, flag: u8) {
        let flags = &self.local().flags;
        flags.set(flags.get() & !flag);
    }

    #[inline]
    pub(super) fn links(&self) -> &Links {
        &self.local().links
    }

    /// Register a join waiter without borrowing its slot across waker callbacks.
    pub(super) fn register(&self, waker: &Waker) {
        let waiter = &self.local().waiter;
        if waiter
            .borrow()
            .as_ref()
            .is_some_and(|old| old.will_wake(waker))
        {
            return;
        }
        let new = waker.clone();
        let old = waiter.replace(Some(new));
        drop(old);
    }

    /// Increment the manual refcount.
    ///
    /// Uses Relaxed ordering (matching `Arc::clone`): refcount arithmetic itself
    /// does not publish or synchronize any other memory. Synchronization is handled
    /// on the decrement-to-zero path.
    #[inline]
    pub(super) fn inc_ref(&self) {
        self.refs.fetch_add(1, Ordering::Relaxed);
    }

    /// Decrement the manual refcount.
    ///
    /// Returns `true` if this was the last reference and the allocation must be freed.
    ///
    /// Memory ordering:
    /// - Release on decrement ensures prior writes in this thread become visible
    ///   before destruction.
    /// - The Acquire fence on the last release observes preceding releases before
    ///   running the allocation's destructor.
    #[inline]
    pub(super) fn dec_ref(&self) -> bool {
        if self.refs.fetch_sub(1, Ordering::Release) == 1 {
            fence(Ordering::Acquire);
            true
        } else {
            false
        }
    }

    /// Record a wakeup unless the task is terminal or already notified.
    ///
    /// Return true only when the caller must enqueue a newly notified task. A wake
    /// during RUNNING sets NOTIFIED but returns false, leaving rescheduling to
    /// `park`. Failed compare-and-swap attempts retry with the observed state.
    pub(crate) fn try_notify(&self) -> bool {
        let mut s = self.sflags.load(Ordering::Relaxed);
        loop {
            if (s & READY) != 0 {
                return false;
            }
            if (s & NOTIFIED) != 0 {
                // A wake is already recorded, either queued or waiting for the current poll to finish.
                return false;
            }

            // Try to set NOTIFIED.
            let new = s | NOTIFIED;
            match crate::sync::cas!(self.sflags, s, new, Ordering::AcqRel, Ordering::Relaxed) {
                Ok(_) => return s & RUNNING == 0,
                Err(actual) => s = actual,
            }
        }
    }

    /// Set RUNNING and clear NOTIFIED unless READY is already set.
    ///
    /// Returns false only for a terminal task. This method does not reject an
    /// already-RUNNING task, so the owner-thread scheduler must serialize polls.
    /// It is not a lock against concurrent or reentrant polling.
    pub(super) fn unpark(&self) -> bool {
        // Clear NOTIFIED and set RUNNING.
        // The caller enforces non-reentrant polling.
        let mut s = self.sflags.load(Ordering::Relaxed);
        loop {
            if (s & READY) != 0 {
                return false;
            }

            // The task was dequeued. We expect NOTIFIED=1 but tolerate otherwise.
            let new = (s & !NOTIFIED) | RUNNING;

            match crate::sync::cas!(self.sflags, s, new, Ordering::AcqRel, Ordering::Relaxed) {
                Ok(_) => return true,
                Err(actual) => s = actual,
            }
        }
    }

    /// Clear RUNNING after a Pending poll result.
    ///
    /// Returns `true` if a wake arrived while we were RUNNING, i.e. `NOTIFIED=1`
    /// is observed in the previous state and the task must be rescheduled for another poll.
    ///
    /// Important:
    /// - We deliberately **do not** clear NOTIFIED here.
    ///   It is cleared in `unpark()` when the rescheduled poll actually starts.
    ///   This preserves the "sticky wake" semantics across scheduling boundaries.
    pub(super) fn park(&self) -> bool {
        let prev = self.sflags.fetch_and(!RUNNING, Ordering::AcqRel);

        // Terminal tasks must not be rescheduled.
        if (prev & READY) != 0 {
            return false;
        }

        // If someone woke us while RUNNING, `try_notify()` set NOTIFIED but did not enqueue.
        // The owner/scheduler must enqueue now.
        (prev & NOTIFIED) != 0
    }

    /// Take the join waiter before invoking its callback on the owner thread.
    pub(super) fn wake(&self) {
        let waker = self.local().waiter.take();
        if let Some(waker) = waker {
            waker.wake();
        }
    }
}

/// Type-erased operations for a concrete task implementation.
///
/// # Safety
/// All function pointers operate on a `NonNull<Header>` that is assumed to point
/// to the header embedded as the first field of a valid `TaskCell` allocation.
/// Implementations must uphold aliasing and lifetime requirements.
///
/// Expected responsibilities:
/// - `poll`: run the future and return whether it needs rescheduling.
/// - `read_output`: extract the task output into a provided storage.
/// - `drop_join_handler`: drop join-handle state and clear `HANDLE`-related invariants.
/// - `destroy`: free the task allocation when refcount reaches zero.
/// - `shutdown`: stop the future and discard its stage on the owner thread.
pub(crate) struct RawTaskVTable {
    pub(super) read_output: unsafe fn(NonNull<Header>, *mut ()),
    pub(crate) poll: unsafe fn(NonNull<Header>) -> bool,
    pub(super) drop_join_handler: unsafe fn(NonNull<Header>),
    pub(crate) destroy: unsafe fn(NonNull<Header>),
    pub(crate) shutdown: unsafe fn(NonNull<Header>),
}

impl Debug for Header {
    fn fmt(&self, f: &mut Formatter<'_>) -> fmt::Result {
        let mut debug = f.debug_struct("Header");
        debug.field("id", &self.id).field("refs", &self.refs);
        if self.thread == crate::utils::current_thread_id() {
            let flags = self.flags();
            debug
                .field("h", &(flags & HANDLE))
                .field("o", &(flags & OUTPUT))
                .field("s", &(flags & SCOPED));
        }
        debug.finish()
    }
}

#[cfg(all(loom, test))]
mod tests {
    use std::ptr::NonNull;

    use crate::{
        runtime::scheduler::Scheduler,
        task::{
            Header, TaskRef,
            header::{NOTIFIED, READY, RUNNING, RawTaskVTable},
        },
    };

    use crate::sync::{
        Arc,
        atomic::{AtomicU32, Ordering},
        thread,
    };

    // Unused behavior callbacks.
    unsafe fn dummy_read_output(_: NonNull<Header>, _: *mut ()) {}
    unsafe fn dummy_poll(_: NonNull<Header>) -> bool {
        false
    }
    unsafe fn dummy_drop_join(_: NonNull<Header>) {}
    unsafe fn dummy_shutdown(_: NonNull<Header>) {}
    unsafe fn destroy(d: NonNull<Header>) {
        let _ = unsafe { Box::from_raw(d.as_ptr()) };
    }

    fn mk_ref() -> TaskRef {
        let owner = Arc::new(Scheduler::new().expect("scheduler"));

        let h = Box::leak(Box::new(Header::new(
            1,
            owner,
            &RawTaskVTable {
                read_output: dummy_read_output,
                poll: dummy_poll,
                drop_join_handler: dummy_drop_join,
                destroy,
                shutdown: dummy_shutdown,
            },
        )));

        let h = NonNull::new(h as *mut _).expect("header");
        unsafe { TaskRef::from_raw(h) }
    }

    #[test]
    fn notifications_are_coalesced_only_one_enqueues() {
        loom::model(|| {
            let h = mk_ref();

            let success = Arc::new(AtomicU32::new(0));

            let mut threads = vec![];
            for _ in 0..2 {
                let hh = h.clone();
                let ss = Arc::clone(&success);
                threads.push(thread::spawn(move || {
                    if hh.try_notify() {
                        ss.fetch_add(1, Ordering::Relaxed);
                    }
                }));
            }

            for t in threads {
                t.join().unwrap();
            }

            // Exactly one thread must take responsibility for enqueueing.
            assert_eq!(success.load(Ordering::Relaxed), 1);

            let s = h.sflags.load(Ordering::Relaxed);
            assert_eq!(s & NOTIFIED, NOTIFIED);
            assert_eq!(s & READY, 0);
            assert_eq!(s & RUNNING, 0);
        });
    }

    #[test]
    fn notification_while_running_without_enqueuing() {
        loom::model(|| {
            let h = mk_ref();
            assert!(h.unpark(), "task should unpark successfully");

            let s0 = h.sflags.load(Ordering::Relaxed);
            assert_eq!(
                s0 & NOTIFIED,
                0,
                "precondition: NOTIFIED must be clear before try_notify"
            );
            assert_eq!(
                s0 & RUNNING,
                RUNNING,
                "precondition: RUNNING must be set after unpark"
            );

            let hh = h.clone();
            thread::spawn(move || {
                assert!(
                    !hh.try_notify(),
                    "try_notify should not enqueue if RUNNING is set"
                )
            })
            .join()
            .unwrap();

            let s = h.sflags.load(Ordering::Relaxed);
            assert_eq!(
                s & (NOTIFIED | RUNNING),
                NOTIFIED | RUNNING,
                "NOTIFIED should be set while RUNNING, but try_notify should not enqueue"
            );

            assert!(
                h.park(),
                "Task should observe the wake and request reschedule on park"
            );
        });
    }

    #[test]
    fn ready_task_rejects_notify_and_unpark() {
        loom::model(|| {
            let h = mk_ref();

            h.sflags.store(READY, Ordering::Relaxed);

            assert!(!h.try_notify(), "READY task must reject notifications");
            assert!(!h.unpark(), "READY task must not transition into RUNNING");
            assert!(
                !h.park(),
                "READY task must not request reschedule from park"
            );

            let s = h.sflags.load(Ordering::Relaxed);
            assert_eq!(s & READY, READY);
            assert_eq!(s & NOTIFIED, 0);
            assert_eq!(s & RUNNING, 0);
        });
    }

    #[test]
    fn park_without_wake_returns_false() {
        loom::model(|| {
            let h = mk_ref();

            assert!(h.unpark(), "task should enter RUNNING");

            let s1 = h.sflags.load(Ordering::Relaxed);
            assert_eq!(s1 & RUNNING, RUNNING);
            assert_eq!(s1 & NOTIFIED, 0);

            assert!(
                !h.park(),
                "park must not request reschedule if no wake happened while RUNNING"
            );

            let s2 = h.sflags.load(Ordering::Relaxed);
            assert_eq!(s2 & RUNNING, 0);
            assert_eq!(s2 & NOTIFIED, 0);
            assert_eq!(s2 & READY, 0);
        });
    }

    #[test]
    fn multiple_notifies_while_running_coalesce() {
        loom::model(|| {
            let h = mk_ref();
            assert!(h.unpark(), "task should enter RUNNING");

            let enqueue_votes = Arc::new(AtomicU32::new(0));

            let mut threads = vec![];
            for _ in 0..2 {
                let hh = h.clone();
                let votes = Arc::clone(&enqueue_votes);
                threads.push(thread::spawn(move || {
                    if hh.try_notify() {
                        votes.fetch_add(1, Ordering::Relaxed);
                    }
                }));
            }

            for t in threads {
                t.join().unwrap();
            }

            assert_eq!(
                enqueue_votes.load(Ordering::Relaxed),
                0,
                "wake-ups during RUNNING must not enqueue immediately"
            );

            let s = h.sflags.load(Ordering::Relaxed);
            assert_eq!(s & RUNNING, RUNNING);
            assert_eq!(
                s & NOTIFIED,
                NOTIFIED,
                "multiple wakes while RUNNING must coalesce into a single sticky NOTIFIED bit"
            );

            assert!(
                h.park(),
                "park must request exactly one reschedule after coalesced wakes"
            );

            let s2 = h.sflags.load(Ordering::Relaxed);
            assert_eq!(s2 & RUNNING, 0);
            assert_eq!(
                s2 & NOTIFIED,
                NOTIFIED,
                "park must preserve sticky NOTIFIED until the next unpark"
            );
        });
    }

    #[test]
    fn task_can_be_notified_again_after_park() {
        loom::model(|| {
            let h = mk_ref();

            assert!(h.try_notify(), "first notify should request enqueue");

            let s1 = h.sflags.load(Ordering::Relaxed);
            assert_eq!(s1 & NOTIFIED, NOTIFIED);
            assert_eq!(s1 & RUNNING, 0);

            assert!(h.unpark(), "dequeued task should start running");

            let s2 = h.sflags.load(Ordering::Relaxed);
            assert_eq!(
                s2 & NOTIFIED,
                0,
                "unpark must clear NOTIFIED when starting a poll"
            );
            assert_eq!(s2 & RUNNING, RUNNING);

            assert!(
                !h.park(),
                "without an extra wake, park should not reschedule"
            );

            let s3 = h.sflags.load(Ordering::Relaxed);
            assert_eq!(s3 & RUNNING, 0);
            assert_eq!(s3 & NOTIFIED, 0);

            assert!(
                h.try_notify(),
                "after park, task must be able to become notified again"
            );

            let s4 = h.sflags.load(Ordering::Relaxed);
            assert_eq!(s4 & NOTIFIED, NOTIFIED);
            assert_eq!(s4 & RUNNING, 0);
            assert_eq!(s4 & READY, 0);
        });
    }

    #[test]
    fn notify_racing_with_unpark_preserves_sticky_semantics() {
        loom::model(|| {
            let h = mk_ref();

            assert!(
                h.try_notify(),
                "precondition: task must become notified before dequeue"
            );

            let hh = h.clone();
            let notify_result = Arc::new(AtomicU32::new(u32::MAX));
            let rr = Arc::clone(&notify_result);

            let t = thread::spawn(move || {
                let should_enqueue = hh.try_notify();
                rr.store(should_enqueue as u32, Ordering::Relaxed);
            });

            assert!(h.unpark(), "task should unpark successfully");
            t.join().unwrap();

            let r = notify_result.load(Ordering::Relaxed);
            assert!(r == 0 || r == 1, "result must be a valid bool encoding");

            let s = h.sflags.load(Ordering::Relaxed);
            assert_eq!(s & RUNNING, RUNNING);

            // Either notify observed the old NOTIFIED before unpark cleared it,
            // or it ran after unpark and left a new sticky NOTIFIED on the running task.
            assert!(
                (s & NOTIFIED) == 0 || (s & NOTIFIED) == NOTIFIED,
                "NOTIFIED may or may not be set depending on the race"
            );

            let should_reschedule = h.park();
            let s2 = h.sflags.load(Ordering::Relaxed);

            if (s & NOTIFIED) != 0 {
                assert!(
                    should_reschedule,
                    "if wake landed during RUNNING, park must request reschedule"
                );
                assert_eq!(s2 & NOTIFIED, NOTIFIED);
            } else {
                assert!(
                    !should_reschedule,
                    "if no wake landed during RUNNING, park must not request reschedule"
                );
                assert_eq!(s2 & NOTIFIED, 0);
            }

            assert_eq!(s2 & RUNNING, 0);
            assert_eq!(s2 & READY, 0);
        });
    }
}
