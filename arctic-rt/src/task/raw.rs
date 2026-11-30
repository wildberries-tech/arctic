use std::cell::{Cell, RefCell};
use std::future::Future;
use std::mem::{self, ManuallyDrop};
use std::panic::{AssertUnwindSafe, catch_unwind};
use std::pin::Pin;
use std::ptr::NonNull;
use std::rc::Rc;
use std::task::{Context, Poll, RawWaker, RawWakerVTable, Waker};

use crate::sync::{Arc, atomic::Ordering};

use crate::runtime::scheduler::Scheduler;
use crate::task::header::{HANDLE, OUTPUT, READY, RawTaskVTable, SCOPED, SHUTDOWN};
use crate::task::list::ListGuard;
use crate::task::{Header, List, TaskRef};
use crate::{Error, Result};

thread_local! {
    static TASK_ID: Cell<u64> = const { Cell::new(0) };
}

fn next_task_id() -> u64 {
    TASK_ID.with(|c| {
        let id = c.get();
        c.set(id.wrapping_add(1));
        id
    })
}

#[derive(Default)]
enum Stage<F: Future> {
    InProgress {
        stage: InProgress<F>,

        #[allow(dead_code)]
        guard: ListGuard,
    },

    #[default]
    Completed,
}

// TODO(metric): When the Running future is dropped (completion, cancellation or shutdown),
// publish histograms of poll count, total/max poll time and total queue wait, update live tasks.
enum InProgress<F: Future> {
    Running(F),
    Output(Result<F::Output>),
}

#[repr(C)]
pub(crate) struct TaskCell<F: Future> {
    header: Header,
    stage: RefCell<Stage<F>>,
}

#[derive(Copy, Clone)]
pub(crate) struct RawTask<F: Future> {
    ptr: NonNull<TaskCell<F>>,
}

impl<F: Future> RawTask<F> {
    const RAW_WAKER_VTABLE: RawWakerVTable = RawWakerVTable::new(
        Self::clone_waker,
        Self::wake,
        Self::wake_by_ref,
        Self::drop_waker,
    );

    pub(crate) const RAW_TASK_VTABLE: &'static RawTaskVTable = &RawTaskVTable {
        read_output: Self::read_output_erased,
        poll: Self::poll_erased,
        drop_join_handler: Self::drop_join_handler_erased,
        destroy: Self::destroy_erased,
        shutdown: Self::shutdown_erased,
    };

    /// Allocate a task cell and return one owning reference to its header.
    ///
    /// The allocation starts with one reference. Installing `Stage::InProgress`
    /// stores the future and a list guard with another counted reference. The guard
    /// keeps the task in the runtime's list until its stage is removed.
    #[inline]
    pub(crate) fn allocate(
        future: F,
        owner: Arc<Scheduler>,
        list: Rc<RefCell<List>>,
    ) -> Result<TaskRef> {
        debug_assert!(owner.is_owner_thread());
        let cell = Box::new(TaskCell::<F> {
            header: Header::new(next_task_id(), owner, Self::RAW_TASK_VTABLE),
            stage: RefCell::new(Stage::Completed),
        });

        // TODO(metric): Count task allocations and increment the live-allocation gauge.
        let raw = NonNull::new(Box::into_raw(cell)).ok_or(Error::AllocationFailed)?;

        // SAFETY: `refs` is initialized to 1, so the returned `TaskRef` is a valid owner.
        let tref = unsafe { TaskRef::from_raw(raw.cast()) };

        // Retain list membership until the in-progress stage is removed.
        list.borrow_mut().push(tref.header);
        let initial = Stage::InProgress {
            stage: InProgress::Running(future),
            guard: ListGuard::new(list, tref.clone()),
        };

        // SAFETY: The new task has not been returned or scheduled, and no stage
        // references exist yet. Borrow only this field so shared header accesses
        // remain valid. Later stage accesses still use RefCell's borrow checks.
        let stage = unsafe { &mut (*raw.as_ptr()).stage };
        *stage.get_mut() = initial;

        Ok(tref)
    }

    #[inline]
    fn from_raw(ptr: NonNull<Header>) -> RawTask<F> {
        RawTask {
            ptr: ptr.cast::<TaskCell<F>>(),
        }
    }

    fn cell(&self) -> &TaskCell<F> {
        // SAFETY: Each vtable call retains a reference to this concrete allocation.
        // Interior-mutable stage storage is separate from shared header access.
        unsafe { self.ptr.as_ref() }
    }

    /// Clear HANDLE and OUTPUT on the owning thread.
    ///
    /// An unconsumed output is discarded. For a scoped task, dropping the handle
    /// also drops its future and sets READY to prevent later scheduling. An ordinary
    /// pending task remains detached and can continue running.
    ///
    /// Access to the stage must be serialized with polling and shutdown.
    fn drop_join_handler(&mut self) {
        let cell = self.cell();
        let header = &cell.header;
        header.clear_flag(HANDLE | OUTPUT);
        let scoped = header.flags() & SCOPED != 0;
        if scoped {
            header.sflags.fetch_or(READY, Ordering::Release);
        }

        // A future or its destructor can drop its own handle. The active poll
        // completes the stage cleanup after releasing its future borrow.
        let Ok(mut stage) = cell.stage.try_borrow_mut() else {
            return;
        };
        if scoped
            || matches!(
                &*stage,
                Stage::InProgress {
                    stage: InProgress::Output(_),
                    ..
                }
            )
        {
            *stage = Stage::Completed;
        }
    }

    /// Poll only the stage on the owner thread, leaving the header shared.
    ///
    /// A stage already borrowed by a poll or destructor is not entered again.
    /// Waker callbacks can access header atomics throughout the future's poll.
    /// Returns true when a Pending result observed a wake and needs rescheduling.
    fn poll(&mut self) -> bool {
        let cell = self.cell();
        let header = &cell.header;
        let Ok(mut stage) = cell.stage.try_borrow_mut() else {
            return false;
        };

        debug_assert!(
            header.refs.load(Ordering::Acquire) > 0,
            "task must retain a reference"
        );

        let Stage::InProgress {
            stage: InProgress::Running(future),
            ..
        } = &mut *stage
        else {
            // TODO(metric): Count skipped polls with reason "not_running".
            return false;
        };

        if !header.unpark() {
            // TODO(metric): Count skipped polls with reason "ready".
            return false;
        }

        // This waker borrows the caller's counted reference. Its clones own their
        // own counts. ManuallyDrop prevents consuming the borrowed count here.
        let waker = ManuallyDrop::new(unsafe {
            Waker::from_raw(RawWaker::new(
                self.ptr.as_ptr().cast(),
                &Self::RAW_WAKER_VTABLE,
            ))
        });
        let mut cx = Context::from_waker(&waker);

        // TODO(metric): Count started/live tasks on first poll. Measure each poll duration
        // and accumulate per-task poll count plus total/max duration, including panics.
        let poll = catch_unwind(AssertUnwindSafe(|| {
            // SAFETY: The task allocation is stable and a running future is only
            // dropped in place when its stage is replaced, never moved after polling.
            unsafe { Pin::new_unchecked(future) }.poll(&mut cx)
        }));

        let output = match poll {
            Ok(Poll::Pending) => Poll::Pending,
            Ok(Poll::Ready(output)) => Poll::Ready(Ok(output)),
            Err(panic) => {
                let message = panic
                    .downcast_ref::<&str>()
                    .copied()
                    .or_else(|| panic.downcast_ref::<String>().map(String::as_str))
                    .unwrap_or("non-string panic payload");
                Poll::Ready(Err(Error::RemoteTaskPanic(message.to_owned())))
            }
        };

        if header.flags() & (SCOPED | HANDLE) == SCOPED {
            // A scoped handle dropped during this poll requested cancellation.
            // Drop the future in place after its poll borrow has ended.
            header.sflags.fetch_or(READY, Ordering::Release);
            *stage = Stage::Completed;
            return false;
        }

        match output {
            Poll::Pending => header.park(),
            Poll::Ready(out) => {
                header.sflags.fetch_or(READY, Ordering::Release);
                if header.flags() & HANDLE != 0 {
                    let Stage::InProgress { stage: inner, .. } = &mut *stage else {
                        unreachable!("stage is in progress")
                    };

                    // Drop the future in place before exposing OUTPUT: its
                    // destructor may drop the handle or invoke a waker callback.
                    *inner = InProgress::Output(out);
                    if header.flags() & HANDLE != 0 {
                        header.set_flag(OUTPUT);
                        drop(stage);
                        header.wake();
                    } else {
                        *stage = Stage::Completed;
                    }
                } else {
                    *stage = Stage::Completed;
                }
                false
            }
        }
    }

    /// Take an available output into `dst`, otherwise write `Poll::Pending`.
    ///
    /// The owner-thread caller must serialize this with polling, handle drop and
    /// shutdown. Taking the output clears OUTPUT and removes the in-progress stage,
    /// so a later read cannot retrieve the same value again.
    fn read_output(&mut self, dst: &mut Poll<Result<F::Output>>) {
        let cell = self.cell();
        let header = &cell.header;
        if header.flags() & OUTPUT != 0 {
            header.clear_flag(OUTPUT);
            let mut stage = cell.stage.borrow_mut();
            // OUTPUT means the future was already dropped. Moving this stage
            // transfers only the result and its list guard, never a pinned future.
            match mem::take(&mut *stage) {
                Stage::InProgress {
                    stage: InProgress::Output(output),
                    ..
                } => {
                    *dst = Poll::Ready(output);
                }
                _ => *dst = Poll::Pending,
            }
        } else {
            *dst = Poll::Pending;
        }
    }

    /// Handle destruction after the last owning reference is released.
    ///
    /// On the owner thread, discard the remaining stage and free the allocation.
    /// On another thread, free it only if the stage is already Completed. An
    /// unexpected remote drop of live stage data is logged and deliberately leaked.
    /// The method does not move its destruction back to the owner thread.
    fn destroy(&mut self) {
        let cell = self.cell();
        if cell.header.owner.is_owner_thread() {
            *cell.stage.borrow_mut() = Stage::Completed;
            self.destroy_cell();
        } else {
            // The last-reference acquire fence excludes concurrent stage access.
            let completed = matches!(*cell.stage.borrow(), Stage::Completed);
            if completed {
                self.destroy_cell();
            } else {
                error!(
                    "Task leak detected: task {} is being destroyed from a different thread in incomplete state",
                    cell.header.id
                );
            }
        }
    }

    /// Frees the memory occupied by the task cell.
    /// This is called from `destroy` after ensuring safety invariants.
    fn destroy_cell(&self) {
        // TODO(metric): Count destroyed allocations and decrement the live-allocation gauge.
        let cell_ptr = self.ptr.as_ptr();
        unsafe {
            drop(Box::from_raw(cell_ptr));
        }
    }

    /// Set READY and discard any in-progress future or unconsumed output.
    ///
    /// For an in-progress stage, clear OUTPUT and set SHUTDOWN. A retained join
    /// handle subsequently reports an internal shutdown error when polled. This
    /// also drops the list guard, removing the task from the incomplete-task list.
    ///
    /// The owner-thread caller must serialize this with polling. The task allocation
    /// remains alive until its remaining references are released.
    fn shutdown(&mut self) {
        let cell = self.cell();
        let header = &cell.header;
        header.sflags.fetch_or(READY, Ordering::Release);
        let mut stage = cell.stage.borrow_mut();
        if matches!(*stage, Stage::InProgress { .. }) {
            header.clear_flag(OUTPUT);
            header.set_flag(SHUTDOWN);
            *stage = Stage::Completed;
        }
    }

    /// # Safety
    /// The pointer must identify this concrete future type on its owning thread.
    unsafe fn poll_erased(ptr: NonNull<Header>) -> bool {
        Self::from_raw(ptr).poll()
    }

    /// Read a result for the owning join handle.
    ///
    /// # Safety
    ///
    /// `ptr` must identify this future type and `dst` must point to initialized
    /// `Poll<Result<F::Output>>` storage. Both are accessed on the owner thread.
    unsafe fn read_output_erased(ptr: NonNull<Header>, dst: *mut ()) {
        Self::from_raw(ptr).read_output(unsafe { &mut *(dst as *mut Poll<Result<F::Output>>) })
    }

    unsafe fn drop_join_handler_erased(ptr: NonNull<Header>) {
        Self::from_raw(ptr).drop_join_handler();
    }

    unsafe fn destroy_erased(ptr: NonNull<Header>) {
        Self::from_raw(ptr).destroy();
    }

    unsafe fn shutdown_erased(ptr: NonNull<Header>) {
        Self::from_raw(ptr).shutdown();
    }

    unsafe fn clone_waker(ptr: *const ()) -> RawWaker {
        // SAFETY: The source waker keeps this concrete task allocation alive.
        let header = unsafe { &*ptr.cast::<Header>() };
        header.inc_ref();
        RawWaker::new(ptr, &Self::RAW_WAKER_VTABLE)
    }

    fn wake(ptr: *const ()) {
        // Notify before releasing the waker's owning reference.
        unsafe {
            Self::wake_by_ref(ptr);
            Self::drop_waker(ptr);
        }
    }

    unsafe fn wake_by_ref(ptr: *const ()) {
        // SAFETY: The source waker retains a count for the duration of this call.
        // This wrapper borrows that count and must not release it.
        let header = unsafe { NonNull::new_unchecked(ptr as *mut Header) };
        let mut task = ManuallyDrop::new(unsafe { TaskRef::from_raw(header) });
        task.notify();
    }

    unsafe fn drop_waker(ptr: *const ()) {
        // SAFETY: Drop transfers this waker's single count to TaskRef, which
        // releases it using shared header access and destroys on the last count.
        let header = unsafe { NonNull::new_unchecked(ptr as *mut Header) };
        drop(unsafe { TaskRef::from_raw(header) });
    }
}

#[cfg(test)]
mod test_support {
    use super::*;
    use crate::JoinHandle;

    #[cfg(loom)]
    use crate::sync::thread;
    #[cfg(not(loom))]
    use std::thread;

    #[derive(Debug)]
    pub(super) struct DropProbe {
        count: Rc<Cell<usize>>,
        owner: thread::ThreadId,
    }

    impl DropProbe {
        pub(super) fn new(count: &Rc<Cell<usize>>) -> Self {
            Self {
                count: count.clone(),
                owner: thread::current().id(),
            }
        }
    }

    impl Drop for DropProbe {
        fn drop(&mut self) {
            assert_eq!(
                thread::current().id(),
                self.owner,
                "!Send value dropped remotely"
            );
            self.count.set(self.count.get() + 1);
        }
    }

    pub(super) fn task_with_handle<F: Future + 'static>(
        future: F,
        owner: &Arc<Scheduler>,
        list: &Rc<RefCell<List>>,
    ) -> (TaskRef, JoinHandle<'static, F::Output>) {
        let task = RawTask::allocate(future, owner.clone(), list.clone()).unwrap();
        let handle = JoinHandle::new(task.clone());
        (task, handle)
    }
}

#[cfg(all(test, not(loom)))]
mod tests {
    use super::test_support::{DropProbe, task_with_handle};
    use super::*;
    use crate::task::header::NOTIFIED;
    use std::future::poll_fn;

    struct Ready<T: Unpin>(Option<T>);
    impl<T: Unpin> Future for Ready<T> {
        type Output = T;
        fn poll(self: Pin<&mut Self>, _cx: &mut Context<'_>) -> Poll<T> {
            let this = self.get_mut();
            Poll::Ready(this.0.take().expect("ready"))
        }
    }

    #[must_use = "futures do nothing unless polled"]
    #[derive(Debug)]
    struct PanicFuture(&'static str);

    impl Future for PanicFuture {
        type Output = ();
        fn poll(self: Pin<&mut Self>, _cx: &mut Context<'_>) -> Poll<Self::Output> {
            std::panic::panic_any(self.0);
        }
    }

    struct PendingOnce<T: Unpin> {
        val: Option<T>,
        polled: bool,
    }
    impl<T: Unpin> Future for PendingOnce<T> {
        type Output = T;
        fn poll(self: Pin<&mut Self>, _cx: &mut Context<'_>) -> Poll<T> {
            let this = self.get_mut();
            if this.polled {
                Poll::Ready(this.val.take().expect("pedning once"))
            } else {
                this.polled = true;
                Poll::Pending
            }
        }
    }

    struct WakePendingOnce<T: Unpin> {
        inner: PendingOnce<T>,
    }
    impl<T: Unpin> Future for WakePendingOnce<T> {
        type Output = T;
        fn poll(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<T> {
            // Wake while the task is marked RUNNING.
            if !self.inner.polled {
                cx.waker().wake_by_ref();
            }
            Pin::new(&mut self.inner).poll(cx)
        }
    }

    // Allocate a task retained by a fresh incomplete-task list.
    fn allocate_test_task<F: Future + 'static>(future: F) -> TaskRef {
        let list = Rc::default();
        let owner = Arc::new(Scheduler::new().expect("scheduler"));
        RawTask::allocate(future, owner, list).expect("allocate")
    }

    #[test]
    fn allocate_initial_state() {
        let mut task = allocate_test_task(Ready(Some(1u32)));
        assert_eq!(task.refs.load(Ordering::Relaxed), 2);
        assert_eq!(task.flags(), 0);
        task.shutdown();
    }

    #[test]
    fn schedule_switch_idle_to_scheduled_and_increments_ref() {
        // ref = 2 (manual + list)
        let mut task = allocate_test_task(PendingOnce {
            val: Some(10u32),
            polled: false,
        });

        task.notify(); // refs = 3: caller, incomplete-task list and run queue.

        assert!(
            task.sflags.load(Ordering::Relaxed) & NOTIFIED != 0,
            "task should be marked as notified"
        );

        assert_eq!(
            task.refs.load(Ordering::Relaxed),
            3,
            "queue and task itself and list hold refs"
        );

        assert!(!task.owner.is_empty());
        task.shutdown();
        task.owner.poll();
    }

    #[test]
    fn poll_pending_keeps_idle_if_extra_ref() {
        // ref = 2 (manual + list)
        let mut task = allocate_test_task(PendingOnce {
            val: Some(5u32),
            polled: false,
        });

        task.notify(); // refs = 3: caller, incomplete-task list and run queue.
        task.owner.poll();

        assert_eq!(
            task.refs.load(Ordering::Relaxed),
            2,
            "our manual ref and the list ref keep task alive"
        );
        task.shutdown();
    }

    #[test]
    fn wake_during_running_sets_want_schedule_and_reschedules() {
        // refs = 2 (manual + list)
        let mut task = allocate_test_task(WakePendingOnce {
            inner: PendingOnce {
                val: Some(7u8),
                polled: false,
            },
        });

        task.notify(); // refs = 3: caller, incomplete-task list and run queue.
        task.owner.poll(); // Drain the initial poll and its one self-wake.

        assert!(task.owner.is_empty(), "queue is empty");
        assert_eq!(task.refs.load(Ordering::Relaxed), 1, "one ref is manual");
    }

    #[test]
    fn completed_with_handle_stores_and_gets_output_once() {
        let mut task = allocate_test_task(Ready(Some(123usize)));

        // Set the flag normally installed by JoinHandle::new.
        task.set_flag(HANDLE);
        let _ = task.clone(); // This temporary clone is immediately dropped.

        task.notify();
        task.owner.poll();

        assert!(task.flags() & OUTPUT != 0);

        // Read through the vtable, as JoinHandle::poll does.
        let mut output: Poll<Result<usize>> = Poll::Pending;
        task.read_output(&mut output);
        assert!(
            matches!(output, Poll::Ready(Ok(v)) if v == 123),
            "read_output returns correct value"
        );

        // An already-consumed output must return Poll::Pending.
        task.read_output(&mut output);
        assert!(
            matches!(output, Poll::Pending),
            "second read_output returns None"
        );

        // Clear the manually installed join state.
        task.drop_join_handler();
    }

    #[test]
    fn panic_captured_into_error() {
        let mut task = allocate_test_task(PanicFuture("boom"));
        task.set_flag(HANDLE);
        let _ = task.clone(); // This temporary clone is immediately dropped.

        task.notify();
        task.owner.poll();

        assert!(task.flags() & OUTPUT != 0);
        let mut output: Poll<Result<()>> = Poll::Pending;
        task.read_output(&mut output);
        let Poll::Ready(Err(err)) = output else {
            panic!("Expected Ready(Err), got {output:?}");
        };
        let msg = format!("{err:#?}");
        assert!(
            msg.contains("boom"),
            "error should contain panic message, got {msg}"
        );
        task.drop_join_handler();
    }

    #[test]
    fn try_enqueue_dead_task() {
        let mut task = allocate_test_task(Ready(Some(123usize)));

        task.set_flag(HANDLE);
        let _ = task.clone(); // This temporary clone is immediately dropped.

        task.notify();
        task.owner.poll();

        assert!(task.flags() & OUTPUT != 0);

        // Attempt another notification after the task completed.
        task.notify();
        assert!(task.owner.is_empty(), "dead task");
        task.drop_join_handler();
    }

    #[test]
    fn self_wake_ready_without_joiner_drops_future_and_output() {
        let owner = Arc::new(Scheduler::new_with(1).unwrap());
        let list = Rc::default();
        let future_drops = Rc::new(Cell::new(0));
        let output_drops = Rc::new(Cell::new(0));
        let guard = DropProbe::new(&future_drops);
        let mut output = Some(DropProbe::new(&output_drops));
        let (mut task, handle) = task_with_handle(
            poll_fn(move |cx| {
                let _keep_until_future_drop = &guard;
                cx.waker().wake_by_ref();
                Poll::Ready(output.take().expect("Future polled after completion"))
            }),
            &owner,
            &list,
        );
        drop(handle);
        task.notify();
        owner.poll();
        assert_eq!(future_drops.get(), 1);
        assert_eq!(output_drops.get(), 1);
        owner.poll();
        drop(task);
        assert!(owner.is_empty());
        assert!(list.borrow().head().is_none());
        assert_eq!(Arc::strong_count(&owner), 1);
        assert_eq!((future_drops.get(), output_drops.get()), (1, 1));
    }

    #[test_case::test_case(false; "ready")]
    #[test_case::test_case(true; "panic")]
    fn self_wake_preserves_join_and_drops_once(panic: bool) {
        use std::sync::atomic::{AtomicUsize, Ordering::Relaxed};
        use std::task::Wake;

        struct JoinWake(AtomicUsize);
        impl Wake for JoinWake {
            fn wake(self: std::sync::Arc<Self>) {
                self.0.fetch_add(1, Relaxed);
            }
            fn wake_by_ref(self: &std::sync::Arc<Self>) {
                self.0.fetch_add(1, Relaxed);
            }
        }

        let owner = Arc::new(Scheduler::new_with(1).unwrap());
        let list = Rc::default();
        let future_drops = Rc::new(Cell::new(0));
        let output_drops = Rc::new(Cell::new(0));
        let guard = DropProbe::new(&future_drops);
        let mut output = Some(DropProbe::new(&output_drops));
        let (mut task, mut handle) = task_with_handle(
            poll_fn(move |cx| {
                let _keep_until_future_drop = &guard;
                cx.waker().wake_by_ref();
                assert!(!panic, "self-woken task panic");
                Poll::Ready(output.take().expect("Future polled after completion"))
            }),
            &owner,
            &list,
        );
        let wakes = std::sync::Arc::new(JoinWake(AtomicUsize::new(0)));
        let waker = Waker::from(wakes.clone());
        let mut cx = Context::from_waker(&waker);
        assert!(Pin::new(&mut handle).poll(&mut cx).is_pending());
        task.notify();
        owner.poll();
        assert_eq!(future_drops.get(), 1);
        assert_eq!(
            wakes.0.load(Relaxed),
            1,
            "joiner must be notified exactly once"
        );
        let Poll::Ready(result) = Pin::new(&mut handle).poll(&mut cx) else {
            panic!("join result was lost");
        };
        if panic {
            let error = result.unwrap_err();
            assert!(matches!(
                error,
                crate::Error::RemoteTaskPanic(message) if message == "self-woken task panic"
            ));
        } else {
            assert_eq!(
                output_drops.get(),
                0,
                "result destroyed before join consumed it"
            );
            drop(result.unwrap());
        }
        drop(handle);
        owner.poll(); // An extra scheduler pass must not poll the completed future again.
        assert!(
            !task.notify(),
            "late notification of a completed task must be rejected"
        );
        drop(task);
        assert!(owner.is_empty());
        assert!(list.borrow().head().is_none());
        assert_eq!(
            Arc::strong_count(&owner),
            1,
            "task allocation still holds the scheduler"
        );
        assert_eq!(future_drops.get(), 1);
        assert_eq!(output_drops.get(), 1);
        assert_eq!(wakes.0.load(Relaxed), 1);
    }

    #[test]
    fn ready_self_wake_does_not_take_an_extra_scheduler_turn() {
        // Batch=1 exposes a redundant entry if it regresses.
        let owner = Arc::new(Scheduler::new_with(1).unwrap());
        let list = Rc::default();
        let polls = Rc::new(Cell::new(0));
        let observed_polls = polls.clone();
        let (mut task, mut handle) = task_with_handle(
            poll_fn(move |cx| {
                observed_polls.set(observed_polls.get() + 1);
                assert_eq!(observed_polls.get(), 1, "Future polled again after Ready");
                cx.waker().wake_by_ref();
                Poll::Ready(123)
            }),
            &owner,
            &list,
        );
        task.notify();
        owner.poll();

        assert_ne!(task.sflags.load(Ordering::Acquire) & READY, 0);
        let redundant_entry = owner.take_wake_batch();
        let requeued = redundant_entry.is_some();
        if let Some(mut queued) = redundant_entry {
            // Prove it is this already completed task, not another runnable task.
            assert_eq!(queued.header, task.header);
            assert_ne!(queued.sflags.load(Ordering::Acquire) & READY, 0);
            assert!(!queued.poll(), "completed task must not reschedule again");
        }
        assert_eq!(
            polls.get(),
            1,
            "extra scheduler visit must not poll the Future"
        );
        let mut cx = Context::from_waker(Waker::noop());
        assert!(matches!(
            Pin::new(&mut handle).poll(&mut cx),
            Poll::Ready(Ok(123))
        ));
        drop(handle);
        drop(task);
        assert!(list.borrow().head().is_none());
        assert_eq!(Arc::strong_count(&owner), 1);

        // Check after cleanup so a regression failure does not leak the test fixtures.
        assert!(
            !requeued,
            "wake_by_ref -> Ready left the completed task in the run queue; its next scheduler visit only skips it"
        );
    }

    #[test]
    fn remote_waker_access_during_poll_preserves_local_state() {
        let owner = Arc::new(Scheduler::new().unwrap());
        let list = Rc::default();
        let polls = Rc::new(Cell::new(0));
        let observed = polls.clone();
        let drops = Rc::new(Cell::new(0));
        let guard = DropProbe::new(&drops);
        let (send, recv) = std::sync::mpsc::sync_channel::<Waker>(0);
        let barrier = std::sync::Arc::new(std::sync::Barrier::new(2));
        let remote_barrier = barrier.clone();
        let remote = std::thread::spawn(move || {
            let waker = recv.recv().unwrap();
            for _ in 0..8 {
                let clone = waker.clone();
                clone.wake_by_ref();
                drop(clone);
            }
            drop(waker);
            remote_barrier.wait();
        });
        let (mut task, mut handle) = task_with_handle(
            poll_fn(move |cx| {
                let _keep_until_drop = &guard;
                observed.set(observed.get() + 1);
                if observed.get() == 1 {
                    send.send(cx.waker().clone()).unwrap();
                    // Keep the future borrowed while another thread clones,
                    // wakes and drops references to this same task header.
                    barrier.wait();
                    Poll::Pending
                } else {
                    Poll::Ready(42)
                }
            }),
            &owner,
            &list,
        );
        task.notify();
        owner.poll();
        remote.join().unwrap();
        let mut cx = Context::from_waker(Waker::noop());
        assert!(matches!(
            Pin::new(&mut handle).poll(&mut cx),
            Poll::Ready(Ok(42))
        ));
        assert_eq!(polls.get(), 2);
        assert_eq!(drops.get(), 1);
        drop(handle);
        drop(task);
        assert!(list.borrow().head().is_none());
        assert_eq!(Arc::strong_count(&owner), 1);
    }

    #[test_case::test_case(false; "ordinary_handle_detaches")]
    #[test_case::test_case(true; "scoped_handle_cancels")]
    fn handle_can_be_dropped_from_its_own_poll(scoped: bool) {
        let owner = Arc::new(Scheduler::new().unwrap());
        let list: Rc<RefCell<List>> = Rc::default();
        let slot: Rc<RefCell<Option<crate::JoinHandle<'static, ()>>>> = Rc::default();
        let own_handle = slot.clone();
        let polls = Rc::new(Cell::new(0));
        let observed = polls.clone();
        let drops = Rc::new(Cell::new(0));
        let guard = DropProbe::new(&drops);
        let mut task = RawTask::allocate(
            poll_fn(move |cx| {
                let _keep_until_drop = &guard;
                observed.set(observed.get() + 1);
                if observed.get() == 1 {
                    drop(own_handle.borrow_mut().take());
                    cx.waker().wake_by_ref();
                    Poll::Pending
                } else {
                    Poll::Ready(())
                }
            }),
            owner.clone(),
            list.clone(),
        )
        .unwrap();
        let handle = if scoped {
            crate::JoinHandle::new_scoped(task.clone())
        } else {
            crate::JoinHandle::new(task.clone())
        };
        *slot.borrow_mut() = Some(handle);
        task.notify();
        owner.poll();
        assert_eq!(polls.get(), if scoped { 1 } else { 2 });
        assert_eq!(drops.get(), 1);
        assert!(slot.borrow().is_none());
        assert!(list.borrow().head().is_none());
        assert!(!task.notify());
        drop(task);
        assert_eq!(Arc::strong_count(&owner), 1);
    }

    #[test_case::test_case(false; "complete")]
    #[test_case::test_case(true; "cancel")]
    fn pinned_future_keeps_its_address_until_drop(cancel: bool) {
        struct PinnedFuture {
            address: Cell<*const Self>,
            polls: Cell<usize>,
            drops: Rc<Cell<usize>>,
            _pin: std::marker::PhantomPinned,
        }
        impl Future for PinnedFuture {
            type Output = ();
            fn poll(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<()> {
                let this = self.as_ref().get_ref();
                if this.address.get().is_null() {
                    this.address.set(this as *const _);
                }
                assert_eq!(this.address.get(), this as *const _);
                this.polls.set(this.polls.get() + 1);
                if this.polls.get() == 1 {
                    cx.waker().wake_by_ref();
                    Poll::Pending
                } else {
                    Poll::Ready(())
                }
            }
        }
        impl Drop for PinnedFuture {
            fn drop(&mut self) {
                assert_eq!(
                    self.address.get(),
                    self as *const _,
                    "pinned future moved before drop"
                );
                self.drops.set(self.drops.get() + 1);
            }
        }
        let owner = Arc::new(Scheduler::new_with(1).unwrap());
        let list: Rc<RefCell<List>> = Rc::default();
        let drops = Rc::new(Cell::new(0));
        let mut task = RawTask::allocate(
            PinnedFuture {
                address: Cell::new(std::ptr::null()),
                polls: Cell::new(0),
                drops: drops.clone(),
                _pin: std::marker::PhantomPinned,
            },
            owner.clone(),
            list.clone(),
        )
        .unwrap();
        let mut handle = crate::JoinHandle::new_scoped(task.clone());
        task.notify();
        owner.poll();
        if cancel {
            drop(handle);
        } else {
            owner.poll();
            let mut cx = Context::from_waker(Waker::noop());
            assert!(matches!(
                Pin::new(&mut handle).poll(&mut cx),
                Poll::Ready(Ok(()))
            ));
            drop(handle);
        }
        owner.poll();
        assert_eq!(drops.get(), 1);
        assert!(list.borrow().head().is_none());
        drop(task);
        assert_eq!(Arc::strong_count(&owner), 1);
    }
}

#[cfg(test)]
#[cfg(loom)]
mod loom {
    use super::test_support::{DropProbe, task_with_handle};
    use super::*;
    use crate::sync::thread;
    use std::future::poll_fn;

    #[test]
    fn remote_wake_racing_with_ready_preserves_result_and_ownership() {
        ::loom::model(|| {
            let owner = Arc::new(Scheduler::new_with(1).unwrap());
            let list = Rc::default();
            let polls = Rc::new(Cell::new(0));
            let observed_polls = polls.clone();
            let saved_waker = Rc::new(RefCell::new(None));
            let save = saved_waker.clone();
            let future_drops = Rc::new(Cell::new(0));
            let output_drops = Rc::new(Cell::new(0));
            let guard = DropProbe::new(&future_drops);
            let mut output = Some(DropProbe::new(&output_drops));
            let (mut task, mut handle) = task_with_handle(
                poll_fn(move |cx| {
                    let _keep_until_future_drop = &guard;
                    observed_polls.set(observed_polls.get() + 1);
                    match observed_polls.get() {
                        1 => {
                            *save.borrow_mut() = Some(cx.waker().clone());
                            Poll::Pending
                        }
                        2 => Poll::Ready(output.take().unwrap()),
                        _ => panic!("Future polled after Ready"),
                    }
                }),
                &owner,
                &list,
            );
            task.notify();
            owner.poll();
            assert!(owner.is_empty());
            let waker = saved_waker.borrow_mut().take().unwrap();
            task.notify();
            let wake = thread::spawn(move || waker.wake());
            owner.poll();
            wake.join().unwrap();

            assert_ne!(task.sflags.load(Ordering::Acquire) & READY, 0);
            let mut cx = Context::from_waker(Waker::noop());
            let Poll::Ready(Ok(output)) = Pin::new(&mut handle).poll(&mut cx) else {
                panic!("concurrent wake lost the result");
            };
            assert_eq!(future_drops.get(), 1);
            assert_eq!(output_drops.get(), 0);
            drop(output);
            drop(handle);
            // At most one stale queue entry is permitted by the existing protocol.
            // Drain it before checking that references, future and output are released.
            owner.poll();
            assert!(owner.is_empty());
            assert!(!task.notify());
            assert_eq!(polls.get(), 2);
            drop(task);
            assert!(list.borrow().head().is_none());
            assert_eq!(Arc::strong_count(&owner), 1);
            assert_eq!((future_drops.get(), output_drops.get()), (1, 1));
        });
    }
}
