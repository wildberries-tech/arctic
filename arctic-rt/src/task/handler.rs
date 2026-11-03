use std::marker::PhantomData;
use std::pin::Pin;
use std::rc::Rc;
use std::task::Context;
use std::task::Poll;

use error_stack::ResultExt;

use crate::Error;
use crate::Result;
use crate::task::TaskRef;
use crate::task::header::HANDLE;
use crate::task::header::OUTPUT;
use crate::task::header::SCOPED;
use crate::task::header::SHUTDOWN;

/// A thread-local handle that waits for a task and consumes its output once.
///
/// The HANDLE flag records an active joiner. Once OUTPUT is set, polling takes the
/// stored `Result<T>`. Otherwise polling replaces the task's single waiter waker.
/// SHUTDOWN is reported as `Error::Internal`. The lifetime parameter carries the
/// borrow constraints of scoped tasks. The `Rc` marker keeps the handle !Send/!Sync.
///
/// Dropping an ordinary pending handle detaches its task. Dropping a scoped handle
/// also discards its future and prevents further scheduling. If a scoped task drops
/// its own handle during a poll, its future is discarded after that poll returns.
/// Unconsumed output is dropped in either case. The allocation is freed after its
/// last reference.
#[derive(Debug)]
pub struct JoinHandle<'a, T> {
    /// A type-erased reference to the underlying task cell/header.
    task: TaskRef,

    /// Ties `T` and the `'a` lifetime to this handle without storing `T` directly.
    ///
    /// - `&'a T` encodes scope/borrow constraints for scoped tasks.
    /// - `Rc<()>` makes the handle `!Send` / `!Sync`, keeping access on its owner thread.
    _marker: PhantomData<(&'a T, Rc<()>)>,
}

impl<'a, T> JoinHandle<'a, T> {
    /// Create a join handle for a non-scoped task, which detaches if the handle is dropped.
    ///
    /// Sets the `HANDLE` flag to indicate that a joiner exists and that the task's output
    /// must be preserved until it is consumed or the join handle is dropped.
    pub(crate) fn new(mut task: TaskRef) -> Self {
        task.set_flag(HANDLE);

        JoinHandle {
            task,
            _marker: PhantomData,
        }
    }

    /// Create a scoped handle and set HANDLE and SCOPED.
    ///
    /// Dropping this handle discards the future and marks the task terminal, so a
    /// borrowed future is not polled after this drop path.
    ///
    /// The unsafe scoped-spawn entry points require callers to keep borrows valid
    /// independently when a handle is forgotten or leaked, bypassing this Drop path.
    pub(crate) fn new_scoped(mut task: TaskRef) -> Self {
        task.set_flag(HANDLE | SCOPED);

        JoinHandle {
            task,
            _marker: PhantomData,
        }
    }
}

impl<'a, T> Future for JoinHandle<'a, T> {
    type Output = Result<T>;

    fn poll(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Self::Output> {
        if self.task.flags() & SHUTDOWN != 0 {
            Poll::Ready(Err(Error::Internal).attach("SHUTDOWN flag set"))
        } else if self.task.flags() & OUTPUT != 0 {
            // Fast-path: output is available (task has completed and output has not been consumed).
            //
            // SAFETY:
            // - `JoinHandle` is the exclusive output consumer.
            // - The runtime only sets `OUTPUT` when the output storage is initialized.
            // - `read_output` is allowed to be called exactly once when `OUTPUT` is set,
            //   and must clear/consume the output internally.
            //
            // Contract:
            // - After a successful `read_output`, subsequent polls must not be able to
            //   retrieve the output again.
            let mut poll = Poll::Pending;
            self.task.read_output(&mut poll);

            match poll {
                Poll::Ready(out) => Poll::Ready(out),

                // If `OUTPUT` was set but `read_output` fails to produce `Ready`,
                // it indicates a broken invariant (e.g., output already taken).
                Poll::Pending => Poll::Ready(
                    Err(Error::Internal)
                        .attach("OUTPUT invariant violated: read_output returned Pending"),
                ),
            }
        } else {
            // Output is not available yet: register/replace the joiner's waker.
            //
            // Single-slot semantics are intentional: the last polled waker wins.
            // This is sufficient because a join handle represents a single waiter.
            self.task.register_waiter(cx.waker());
            Poll::Pending
        }
    }
}

impl<'a, T> Drop for JoinHandle<'a, T> {
    fn drop(&mut self) {
        // Clear join state and stop a scoped task before this handle releases its reference.
        self.task.drop_join_handler();
    }
}

#[cfg(test)]
#[cfg(not(loom))]
mod tests {
    use std::{
        pin::Pin,
        rc::Rc,
        task::{Context, Poll},
    };

    use crate::sync::Arc;
    use crate::sync::atomic::Ordering;

    use crate::{
        runtime::scheduler::Scheduler,
        task::{
            JoinHandle, RawTask, TaskRef,
            header::{HANDLE, OUTPUT},
        },
    };

    fn future_with_join_handle<F: Future>(
        f: F,
        scheduler: Arc<Scheduler>,
    ) -> (JoinHandle<'static, F::Output>, TaskRef) {
        let task = RawTask::allocate(f, scheduler, Rc::default()).expect("allocate");
        (JoinHandle::new(task.clone()), task)
    }

    #[test]
    fn drop_handler() {
        let scheduler = Arc::new(Scheduler::new().unwrap());
        let mut task = RawTask::allocate(async {}, scheduler, Rc::default()).expect("allocate");
        let join_handle = JoinHandle::<()>::new(task.clone());

        assert!(task.refs.load(Ordering::Relaxed) == 3);

        drop(join_handle);

        assert!(task.refs.load(Ordering::Relaxed) == 2);
        task.shutdown();
    }

    #[test]
    fn task_panic() {
        let scheduler = Arc::new(Scheduler::new().unwrap());

        let (mut join_handle, mut task) = future_with_join_handle(
            async {
                panic!("i'm panic");
            },
            Arc::clone(&scheduler),
        );

        task.notify();
        scheduler.poll();

        let mut cx = Context::from_waker(std::task::Waker::noop());
        let poll = Pin::new(&mut join_handle).poll(&mut cx);

        let Poll::Ready(output) = poll else {
            panic!("Expected Ready");
        };

        let err = output.expect_err("expect panic error");
        let msg = format!("{err:#?}");
        assert!(msg.contains("i'm panic"));
    }

    #[test]
    fn return_type() {
        let scheduler = Arc::new(Scheduler::new().unwrap());
        let mut task = RawTask::allocate(
            async { Some(String::from("Hello world")) },
            Arc::clone(&scheduler),
            Rc::default(),
        )
        .expect("allocate");

        task.notify();

        let mut join_handle = JoinHandle::<Option<String>>::new(task.clone());
        scheduler.poll();

        let mut cx = Context::from_waker(std::task::Waker::noop());
        let poll = Pin::new(&mut join_handle).poll(&mut cx);

        let Poll::Ready(output) = poll else {
            panic!("Expected Ready");
        };

        let value = output.expect("expect Some");
        assert_eq!(value.unwrap(), "Hello world");
    }

    #[test]
    fn drop_after_task_complete() {
        let scheduler = Arc::new(Scheduler::new().unwrap());
        let mut task =
            RawTask::allocate(async {}, Arc::clone(&scheduler), Rc::default()).expect("allocate");
        task.notify();

        let join_handle = JoinHandle::<()>::new(task.clone());

        scheduler.poll();

        assert_eq!(task.refs.load(Ordering::Relaxed), 3); // join_handle, task itself and list
        assert_eq!(task.flags() & (OUTPUT | HANDLE), (OUTPUT | HANDLE));

        drop(join_handle);

        assert_eq!(task.refs.load(Ordering::Relaxed), 1); // task itself
        assert_eq!(task.flags() & (OUTPUT | HANDLE), 0);
    }
}
