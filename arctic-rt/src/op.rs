//! Asynchronous io_uring operations and their completions.
//!
//! Opcode modules define submission entries, resources and completion handling.
//! `Op<T, S>` connects them to the runtime's `submitted` and `completed` slabs.
//! If no CQE is available, a future or stream stores its current waker.
//!
//! # Single and multishot operations
//!
//! `Op<T, Single>` yields one `io::Result<T::Output>`. It passes CQEs with `MORE` to
//! `Operation::intermediate` and the final CQE to `Operation::complete`. One future
//! result can therefore require several CQEs, as with zero-copy notifications.
//!
//! `Op<T, MultiShot>` yields `io::Result<T::Output>` items through
//! `StreamOperation::on_cqe`. A final CQE ends the stream after any last item.
//! CQE errors, including `ECANCELED`, remain standard I/O errors.
//! The outer result reports errors in the runtime state used to poll the operation.
//! Submission failures are handled by `Operation::error` and stored as the operation's
//! output, so a buffer-owning operation can return its buffer even if submission fails.
//!
//! # Buffers and ownership
//!
//! `Op` retains the operation object, but does not pin it. Implementations must
//! separately keep every kernel-visible address and borrowed resource valid
//! across moves and until the relevant completion.
//! `OpEntry.providers` holds the selected buffer group. The runtime takes a view
//! for each selected-buffer CQE and stores it in `CqeResult::buffer`. `BUF_MORE`
//! describes continued use of a buffer.
//! `MORE` describes continued operation life.
//!
//! # Cancellation and dropping
//!
//! `cancel(&mut self)` requests cancellation once for a cancelable pending operation.
//! It returns immediately, polling the original operation observes the outcome,
//! which can race with ordinary completion.
//!
//! Dropping a pending `Op` clears its stored waker and queued completions. Resources
//! are moved to `OpEntry.leak` while a final CQE is still outstanding. If the final
//! CQE is already queued, the slot is removed immediately, otherwise the runtime
//! reclaims it on final completion. Neither requesting cancellation nor dropping
//! an `Op` synchronously confirms that the kernel has stopped using its resources.

pub mod accept;
pub mod read;
pub mod read_fixed;
pub mod write;
pub mod write_fixed;

pub mod async_cancel;
pub mod bind;
pub mod close;
pub mod connect;
pub mod fadvise;
pub mod fallocate;
pub mod fget_xattr;
pub mod files_update;
pub mod fixed_fd_install;
pub mod fset_xattr;
pub mod fsync;
pub mod ftruncate;
pub mod get_xattr;
pub mod link_at;
pub mod listen;
pub mod mkdir_at;
pub mod msg_ring_data;
pub mod msg_ring_send_fd;
pub mod nop;
pub mod open_at;
pub mod poll_add;
pub mod poll_remove;

pub mod readv;
pub mod readv_fixed;
pub mod recv;
pub mod recv_msg;
pub mod recv_multi;
pub mod remove_buffers;
pub mod rename_at;
pub mod send;
pub mod send_msg;
pub mod send_msg_zc;
pub mod send_zc;
pub mod set_sock_opt;
pub mod set_xattr;
pub mod shutdown;
pub mod socket;
pub mod splice;
pub mod statx;
pub mod symlink_at;
pub mod sync_file_range;
pub mod tee;
pub mod timeout;
pub mod timeout_remove;
pub mod unlink_at;
pub mod uring_cmd16;
pub mod writev;
pub mod writev_fixed;

// Unfinished wrappers stay private, including their Op constructors.
// TODO: Stabilize kernel-visible storage and initialize completion output before exposing these.
#[allow(dead_code)]
mod epoll_ctl;
#[allow(dead_code)]
mod epoll_wait;
#[allow(dead_code)]
mod link_timeout;
#[allow(dead_code)]
mod open_at2;
#[allow(dead_code)]
mod pipe;
#[allow(dead_code)]
mod timeout_update;
#[allow(dead_code)]
mod wait_id;

// TODO: Retain the pointed-to memory for the entire operation before exposing these.
#[allow(dead_code)]
mod futex_wait;
#[allow(dead_code)]
mod futex_wait_v;
#[allow(dead_code)]
mod futex_wake;
#[allow(dead_code)]
mod madvise;

// TODO: Handle every completion and retain any buffer groups until these operations finish.
#[allow(dead_code)]
mod accept_multi;
#[allow(dead_code)]
mod read_multi;
#[allow(dead_code)]
mod recv_bundle;
#[allow(dead_code)]
mod recv_msg_multi;
#[allow(dead_code)]
mod recv_multi_bundle;
#[allow(dead_code)]
mod send_bundle;

// TODO: Retain zero-copy receive areas and handle extended completions before exposing this.
#[allow(dead_code)]
mod recv_zc;

// TODO: Use the AsyncCancel2 opcode and implement its cancellation options.
#[allow(dead_code)]
mod async_cancel2;

use std::cell::RefCell;
use std::future::Future;
use std::io;
use std::marker::PhantomData;
use std::pin::Pin;
use std::rc::Weak;
use std::task::{Context, Poll, Waker};

use futures::Stream;
use io_uring::cqueue::{self, Entry as Cqe};
use io_uring::squeue::Entry as Sqe;
use slab::Slab;
use tracing::error;

use crate::Runtime;
use crate::buffer::{ProvidedBuffer, SharedBufferRing};
use crate::runtime::storage::{SlabList, SlabListIndex};

/// Permit explicit or drop-triggered asynchronous cancellation.
const CANCELABLE: u8 = 1;

/// A cancellation request was already sent through `Op::cancel`.
const CANCELING: u8 = 2;

/// Runtime state for one submitted operation.
///
/// `cqe` links queued completions in the `completed` slab. `waker` is the current
/// waiter, and `providers` retains the group used for buffer selection. `leak`
/// retains an abandoned operation's resources until its final CQE arrives.
///
/// The slot remains live until a final completion is consumed or cleanup reclaims
/// an abandoned operation. Dropping `Op` clears the waker and queued CQEs.
#[derive(Debug, Default)]
pub(crate) struct OpEntry {
    pub(crate) cqe: SlabListIndex,
    pub(crate) waker: Option<Waker>,
    pub(crate) leak: Option<Box<dyn std::any::Any>>,
    pub(crate) providers: Option<SharedBufferRing>,
}

/// One completion in the singly linked slab list rooted at `OpEntry::cqe`.
pub(crate) struct CqeEntry {
    pub(crate) cqe: CqeResult,
    pub(crate) next: usize,
}

/// A decoded CQE and an optional view of its selected buffer.
///
/// Ordinary nonnegative results become `Ok(usize)` and negative errno values
/// become `io::Error`. Notification CQEs store their raw payload in `notif` and
/// set `result` to `Ok(0)`. `flags` retains the original CQE flags.
#[derive(Debug)]
pub struct CqeResult {
    result: io::Result<usize>,
    flags: u32,
    notif: Option<i32>,
    buffer: Option<ProvidedBuffer>,
}

impl CqeResult {
    /// Return the operation result and raw CQE flags, dropping any attached buffer.
    #[inline]
    pub fn into_parts(self) -> (io::Result<usize>, u32) {
        (self.result, self.flags)
    }

    #[inline]
    pub(crate) fn has_more(&self) -> bool {
        cqueue::more(self.flags)
    }

    /// Attach the buffer view acquired by the runtime for this completion.
    pub(crate) fn set_buffer(&mut self, buffer: Option<ProvidedBuffer>) {
        self.buffer = buffer;
    }

    /// Take the buffer view for this CQE. Its range was already set by
    /// `SharedBufferRing::take` from the completion's byte count.
    pub(crate) fn take_buffer(&mut self) -> Option<ProvidedBuffer> {
        self.buffer.take()
    }
}

impl From<Cqe> for CqeResult {
    /// Decode notification payloads, ordinary results and negative errno values.
    fn from(cqe: Cqe) -> Self {
        let res = cqe.result();
        let is_notif = cqueue::notif(cqe.flags());
        if is_notif {
            CqeResult {
                result: Ok(0),
                flags: cqe.flags(),
                notif: Some(res),
                buffer: None,
            }
        } else if res < 0 {
            CqeResult {
                result: Err(io::Error::from_raw_os_error(-res)),
                flags: cqe.flags(),
                notif: None,
                buffer: None,
            }
        } else {
            CqeResult {
                result: Ok(res as usize),
                flags: cqe.flags(),
                notif: None,
                buffer: None,
            }
        }
    }
}

/// Submission and completion behavior for an io_uring operation.
///
/// `sqe` describes the request. For single-result polling, CQEs with `MORE` are
/// passed to `intermediate`, and the final CQE is passed to `complete`. Submission
/// failures instead call `error`. These callbacks produce an operation-specific
/// output, which can itself contain an I/O result and returned buffers.
///
/// The bounds allow moving the operation into type-erased storage after handle
/// drop, they do not stabilize addresses of fields within `Self`. An operation
/// that supplies kernel pointers must retain valid, stable backing storage even
/// when `Self` is moved. Borrowed raw descriptors likewise require live owners.
pub trait Operation: Unpin + Sized + 'static {
    type Output: Unpin;

    /// Build a request whose pointers remain valid after this borrow ends and
    /// after the operation is moved. `Op` provides no pinning for inline fields.
    fn sqe(&mut self) -> Sqe;

    /// Consume a final CQE for single-result polling, streams use `on_cqe` instead.
    fn complete(self, cqe: CqeResult) -> Self::Output;

    /// Handle an intermediate CQE. The default implementation discards it.
    fn intermediate(&mut self, cqe: CqeResult) {
        let _ = cqe;
    }

    /// Produce an output when runtime lookup or submission fails.
    fn error(self, err: io::Error) -> Self::Output;
}

/// Completion behavior for a multishot operation.
///
/// Each ordinary CQE is passed to `on_cqe`.
/// `Some(output)` yields an item and `None` skips it.
/// A CQE without `MORE` ends the stream, yielding a final item
/// if present. Stream polling does not call `Operation::complete`.
///
/// Cancellation and resource cleanup use the same pending-operation rules as
/// single-result polling.
pub trait StreamOperation: Operation {
    fn on_cqe(&mut self, cqe: CqeResult) -> Option<Self::Output>;
}

/// Marker for an operation polled as a single-result future.
#[derive(Debug)]
pub struct Single;

/// Marker for an operation polled as a stream of completion-derived items.
#[derive(Debug)]
pub struct MultiShot;

/// An io_uring operation polled as a future (`Single`) or stream (`MultiShot`).
///
/// `inner` retains the operation's resources. `state` either references the
/// runtime's pending-operation slot or holds a completed output to consume once.
/// Dropping a pending handle transfers resources to the runtime when necessary.
/// The marker selects the Rust polling interface. It does not validate whether
/// the submitted SQE produces one completion or multiple completions.
///
/// `cancel` is a nonblocking request. It does not drain completions. Missing
/// runtime storage or slab entries end the operation with an I/O error.
#[derive(Debug)]
pub struct Op<T: Operation, S = Single> {
    inner: Option<T>,
    state: OpState<T::Output>,
    flags: u8,
    _marker: PhantomData<S>,
}

/// Pending runtime storage, or a completed output that can be taken once.
#[derive(Debug)]
enum OpState<T> {
    Pending {
        index: usize,
        submitted: Weak<RefCell<Slab<OpEntry>>>,
        completed: Weak<RefCell<Slab<CqeEntry>>>,
    },
    Completed(Option<T>),
}

impl<T: Operation, S> Op<T, S> {
    /// Queue an SQE in the current runtime and retain its resources in `Op`.
    ///
    /// Runtime lookup or submission failures call `Operation::error` immediately
    /// and store its output in the completed state.
    pub fn submit(mut inner: T) -> Self {
        let sqe = inner.sqe();

        let submission = Runtime::with_current(|rt| {
            rt.submit(sqe)
                .map(|index| (index, rt.submitted_weak(), rt.completed_weak()))
        })
        .map_err(io::Error::other)
        .flatten();

        match submission {
            Ok((index, submitted, completed)) => Self {
                inner: Some(inner),
                state: OpState::Pending {
                    index,
                    submitted,
                    completed,
                },
                flags: CANCELABLE,
                _marker: PhantomData,
            },
            Err(err) => {
                let output = inner.error(err);

                Self {
                    inner: None,
                    state: OpState::Completed(Some(output)),
                    flags: CANCELABLE,
                    _marker: PhantomData,
                }
            }
        }
    }

    /// Queue a fire-and-forget operation with successful CQEs suppressed.
    ///
    /// On successful submission, `complete` is called immediately with a synthetic
    /// `Ok(0)` result. This consumes the operation before kernel completion, so it
    /// must not release resources that the kernel will still access. Asynchronous
    /// errors are not returned through this `Op`.
    ///
    /// Only use this path for requests that do not need a completion result and do
    /// not rely on the operation object to retain resources after submission.
    fn submit_and_forget(mut inner: T) -> Self {
        let sqe = inner.sqe();

        let submission = Runtime::with_current(|rt| rt.submit_and_forget(sqe))
            .map_err(io::Error::other)
            .flatten();

        match submission {
            Ok(()) => Self {
                inner: None,
                state: OpState::Completed(Some(inner.complete(CqeResult {
                    result: Ok(0),
                    flags: 0,
                    notif: None,
                    buffer: None,
                }))),
                flags: 0,
                _marker: PhantomData,
            },
            Err(err) => {
                let output = inner.error(err);

                Self {
                    inner: None,
                    state: OpState::Completed(Some(output)),
                    flags: 0,
                    _marker: PhantomData,
                }
            }
        }
    }

    /// Queue an operation and retain its provided-buffer group in runtime storage.
    ///
    /// Otherwise follows the same submission and error handling as `submit`.
    fn submit_with_provided(mut inner: T, ring: SharedBufferRing) -> Self {
        let sqe = inner.sqe();

        let submission = Runtime::with_current(|rt| {
            rt.submit_with_provided(sqe, ring)
                .map(|index| (index, rt.submitted_weak(), rt.completed_weak()))
        })
        .map_err(io::Error::other)
        .flatten();

        match submission {
            Ok((index, submitted, completed)) => Self {
                inner: Some(inner),
                state: OpState::Pending {
                    index,
                    submitted,
                    completed,
                },
                flags: CANCELABLE,
                _marker: PhantomData,
            },
            Err(err) => {
                let output = inner.error(err);

                Self {
                    inner: None,
                    state: OpState::Completed(Some(output)),
                    flags: CANCELABLE,
                    _marker: PhantomData,
                }
            }
        }
    }

    fn fail(&mut self, error: io::Error) -> io::Result<T::Output> {
        self.state = OpState::Completed(None);
        Err(error)
    }

    /// Add internal cancellation flags to this operation.
    fn add_flag(mut self, flag: u8) -> Self {
        self.flags |= flag;
        self
    }
}

/// Poll queued CQEs until a final single-result output is available.
///
/// Store the current waker when the queue is empty. Intermediate CQEs go to `Operation::intermediate`.
/// A final CQE removes the runtime slot and calls `Operation::complete`.
/// A final cancellation is handled by `Operation::complete` like any other CQE.
impl<T: Operation + Unpin> Future for Op<T, Single>
where
    T::Output: Unpin,
{
    type Output = io::Result<T::Output>;

    fn poll(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Self::Output> {
        let this = self.get_mut();
        'main: loop {
            match &mut this.state {
                OpState::Pending {
                    index,
                    submitted,
                    completed,
                } => {
                    let Some(submitted) = submitted.upgrade() else {
                        return Poll::Ready(
                            this.fail(io::Error::other("Operation storage is gone")),
                        );
                    };

                    let mut sub = submitted.borrow_mut();

                    let Some(entry) = sub.get_mut(*index) else {
                        return Poll::Ready(
                            this.fail(io::Error::other("Operation entry is missing")),
                        );
                    };

                    if entry.cqe.is_empty() {
                        if !matches!(entry.waker.as_mut(), Some(waker) if waker.will_wake(cx.waker()))
                        {
                            entry.waker.replace(cx.waker().clone());
                        }
                        return Poll::Pending;
                    } else {
                        let Some(completed) = completed.upgrade() else {
                            return Poll::Ready(
                                this.fail(io::Error::other("Completion storage is gone")),
                            );
                        };

                        let mut comp = completed.borrow_mut();
                        let mut slab_list = SlabList::new(&mut entry.cqe, &mut comp);

                        while let Some(cqe_entry) = slab_list.pop() {
                            let Some(mut inner) = this.inner.take() else {
                                return Poll::Ready(
                                    this.fail(io::Error::other("Operation state is missing")),
                                );
                            };

                            let more = cqe_entry.cqe.has_more();

                            if !more {
                                sub.remove(*index);
                                this.state =
                                    OpState::Completed(Some(inner.complete(cqe_entry.cqe)));
                                continue 'main;
                            } else {
                                inner.intermediate(cqe_entry.cqe);
                                this.inner = Some(inner);
                            }
                        }
                    }
                }
                OpState::Completed(out) => match out.take() {
                    Some(result) => return Poll::Ready(Ok(result)),
                    None => {
                        return Poll::Ready(Err(io::Error::other(
                            "Operation polled after completion",
                        )));
                    }
                },
            }
        }
    }
}

/// Turn queued CQEs into stream items through `StreamOperation::on_cqe`.
///
/// A final CQE removes the pending slot and ends the stream after any last item.
/// Cancellation is passed to `on_cqe`. An empty queue stores the
/// current waker and returns `Poll::Pending`.
impl<T: StreamOperation> Stream for Op<T, MultiShot>
where
    T::Output: Unpin,
{
    type Item = io::Result<T::Output>;

    fn poll_next(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Option<Self::Item>> {
        let this = self.get_mut();
        loop {
            match &mut this.state {
                OpState::Pending {
                    index,
                    submitted,
                    completed,
                } => {
                    let Some(s) = submitted.upgrade() else {
                        return Poll::Ready(Some(
                            this.fail(io::Error::other("Operation storage is gone")),
                        ));
                    };

                    let mut submitted = s.borrow_mut();
                    let Some(entry) = submitted.get_mut(*index) else {
                        return Poll::Ready(Some(
                            this.fail(io::Error::other("Operation entry is missing")),
                        ));
                    };

                    if entry.cqe.is_empty() {
                        match entry.waker.as_mut() {
                            Some(waker) if !waker.will_wake(cx.waker()) => {
                                *waker = cx.waker().clone();
                            }
                            _ => {
                                entry.waker.replace(cx.waker().clone());
                            }
                        }
                        return Poll::Pending;
                    } else {
                        let Some(completed) = completed.upgrade() else {
                            return Poll::Ready(Some(
                                this.fail(io::Error::other("Completion storage is gone")),
                            ));
                        };

                        let mut comp = completed.borrow_mut();
                        let mut slab_list = SlabList::new(&mut entry.cqe, &mut comp);

                        let Some(inner) = this.inner.as_mut() else {
                            return Poll::Ready(Some(
                                this.fail(io::Error::other("Operation state is missing")),
                            ));
                        };

                        while let Some(cqe_entry) = slab_list.pop() {
                            if !cqe_entry.cqe.has_more() {
                                // Clear the slot even if the final callback panics.
                                submitted.remove(*index);
                                this.state = OpState::Completed(None);
                                return Poll::Ready(inner.on_cqe(cqe_entry.cqe).map(Ok));
                            }

                            if let Some(item) = inner.on_cqe(cqe_entry.cqe) {
                                return Poll::Ready(Some(Ok(item)));
                            }
                        }
                    }
                }
                OpState::Completed(out) => {
                    return match out.take() {
                        Some(item) => Poll::Ready(Some(Ok(item))),
                        None => Poll::Ready(None),
                    };
                }
            }
        }
    }
}

impl<T: Operation, S> Op<T, S> {
    pub fn cancel(&mut self) {
        if let OpState::Pending {
            index,
            submitted: _,
            completed: _,
        } = &mut self.state
            && self.flags & (CANCELABLE | CANCELING) == CANCELABLE
        {
            // TODO(metric): Count explicit cancellation requests by opcode once per operation.
            self.flags |= CANCELING;
            Op::async_cancel(*index as u64);
        }
    }
}

/// Transfer pending resources to accessible runtime storage before handle drop.
///
/// Queued CQEs are removed and the waiter is cleared. The last queued CQE decides
/// whether the pending slot can be reclaimed now. Otherwise `inner` is retained in
/// `OpEntry::leak`, and cancellation is requested if allowed and not already sent.
/// The runtime releases the retained resources when it receives the final CQE.
/// This retention path depends on both weak storage references still upgrading.
/// If they do not, the remaining operation object is dropped locally.
impl<T: Operation, S> Drop for Op<T, S> {
    fn drop(&mut self) {
        // TODO(metric): Count Op handles dropped before consuming their result separately.
        // Keep SQE latency tracking until the final CQE instead of ending it at Rust Drop.
        if let OpState::Pending {
            index,
            submitted,
            completed,
        } = &mut self.state
        {
            // The handle is pending, but its final CQE may already be queued.

            // Retain resources unless the queued CQEs prove the operation has finished.
            let mut cancel = false;
            let mut can_leak = true;

            // Preserve buffers, descriptors and other operation resources until completion.
            if let (Some(submitted), Some(completed)) = (submitted.upgrade(), completed.upgrade()) {
                let mut submit = submitted.borrow_mut();
                let mut complete = completed.borrow_mut();

                if let Some(entry) = submit.get_mut(*index) {
                    // Stop waking the task after its operation handle has been dropped.
                    entry.waker = None;

                    let mut list = SlabList::new(&mut entry.cqe, &mut complete);

                    if let Some(last) = list.last_mut() {
                        // MORE on the last queued CQE means the runtime must retain the resources
                        // until it receives the final completion.
                        can_leak = last.cqe.has_more();
                        entry.leak = self.inner.take().map(|op| Box::new(op) as _);
                    } else if list.is_empty() {
                        // No queued final CQE is available, so retain the operation.
                        entry.leak = self.inner.take().map(|op| Box::new(op) as _);
                    }

                    if can_leak {
                        // Request cancellation because a final completion is still outstanding.
                        cancel = true;
                    }

                    // Remove all queued CQE nodes, releasing any attached buffer views.
                    list.clear();
                } else {
                    error!("Failed to find entry in submit slab");
                }

                // The final CQE is already queued and no later completion will reclaim this slot.
                if !can_leak {
                    submit.remove(*index);
                }
            }

            if cancel && self.flags & (CANCELABLE | CANCELING) == CANCELABLE {
                Op::async_cancel(*index as u64);
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use std::panic::{AssertUnwindSafe, catch_unwind};
    use std::rc::Rc;

    use super::*;

    struct PanicOnCqe;

    impl Operation for PanicOnCqe {
        type Output = ();

        fn sqe(&mut self) -> Sqe {
            unreachable!("the test queues a completion directly")
        }

        fn complete(self, _: CqeResult) -> Self::Output {
            unreachable!("multishot uses on_cqe")
        }

        fn error(self, _: io::Error) -> Self::Output {
            unreachable!("the test does not submit an operation")
        }
    }

    impl StreamOperation for PanicOnCqe {
        fn on_cqe(&mut self, _: CqeResult) -> Option<Self::Output> {
            panic!("completion callback panicked");
        }
    }

    #[test]
    fn final_stream_callback_panic_leaves_no_pending_slot() {
        let submitted = Rc::new(RefCell::new(Slab::new()));
        let completed = Rc::new(RefCell::new(Slab::new()));
        let mut entry = OpEntry::default();
        SlabList::new(&mut entry.cqe, &mut completed.borrow_mut())
            .insert(CqeEntry {
                cqe: CqeResult {
                    result: Ok(0),
                    flags: 0,
                    notif: None,
                    buffer: None,
                },
                next: usize::MAX,
            })
            .expect("queue final completion");
        let index = submitted.borrow_mut().insert(entry);
        let mut op = Op::<_, MultiShot> {
            inner: Some(PanicOnCqe),
            state: OpState::Pending {
                index,
                submitted: Rc::downgrade(&submitted),
                completed: Rc::downgrade(&completed),
            },
            flags: 0,
            _marker: PhantomData,
        };

        let mut cx = Context::from_waker(Waker::noop());
        let result = catch_unwind(AssertUnwindSafe(|| Pin::new(&mut op).poll_next(&mut cx)));

        assert!(result.is_err());
        assert!(submitted.borrow().is_empty());
        assert!(matches!(
            Pin::new(&mut op).poll_next(&mut cx),
            Poll::Ready(None)
        ));
    }
}
