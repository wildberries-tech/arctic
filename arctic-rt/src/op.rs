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

use std::any::Any;
use std::cell::RefCell;
use std::future::Future;
use std::io;
use std::marker::PhantomData;
use std::os::fd::{FromRawFd, OwnedFd};
use std::pin::Pin;
use std::rc::Weak;
use std::task::{Context, Poll, Waker};

use futures::Stream;
use io_uring::cqueue::{self, Entry as Cqe};
use io_uring::squeue::Entry as Sqe;
use slab::Slab;

use crate::buffer::{ProvidedBuffer, SharedBufferRing};
use crate::ring::WeakSharedRing;
use crate::runtime;
use crate::runtime::storage::{SlabList, SlabListIndex};
use crate::{Error, Result};

/// Permit explicit or drop-triggered asynchronous cancellation.
const CANCELABLE: u8 = 1;

/// A cancellation request was already sent through `Op::cancel`.
const CANCELING: u8 = 2;

/// Runtime state for one submitted operation.
///
/// `cqe` links queued completions in the `completed` slab. `waker` is the current
/// waiter, and `providers` retains the group used for buffer selection.
/// `completion` describes the result resources to take ownership of.
/// `leak` retains an abandoned operation's resources until its final CQE arrives.
///
/// The slot remains live until a final completion is consumed or cleanup reclaims
/// an abandoned operation. Dropping `Op` clears the waker and queued CQEs.
#[derive(Default)]
pub(crate) struct OpEntry {
    pub(crate) cqe: SlabListIndex,
    pub(crate) waker: Option<Waker>,
    pub(crate) leak: Option<Box<dyn Any>>,
    providers: Option<SharedBufferRing>,
    completion: CompletionKind,
}

impl OpEntry {
    pub(crate) fn has_final_cqe(&mut self, completed: &RefCell<Slab<CqeEntry>>) -> bool {
        SlabList::new(&mut self.cqe, &mut completed.borrow_mut())
            .last_mut()
            .is_some_and(|last| !last.cqe.has_more())
    }

    pub(crate) fn drain_cqes(&mut self, completed: &RefCell<Slab<CqeEntry>>) {
        CqeDrain {
            index: std::mem::take(&mut self.cqe),
            slab: completed,
        }
        .drain();
    }

    pub(crate) fn decode_cqe(&mut self, cqe: Cqe) -> Result<CqeResult> {
        let raw_result = cqe.result();
        let user_data = cqe.user_data();
        let mut result = CqeResult::from(cqe);
        let flags = result.flags;
        if let Some(idx) = cqueue::buffer_select(flags) {
            let group = self
                .providers
                .as_ref()
                .ok_or(Error::MissingProvidedBufferGroup(user_data))?;
            let kernel = cqueue::buffer_more(flags);
            result.buffer = Some(group.take(idx, raw_result.max(0) as usize, kernel));
        }

        // Notifications decode to Ok(0) and carry a separate raw payload.
        if matches!(self.completion, CompletionKind::Fd)
            && result.notif.is_none()
            && raw_result >= 0
        {
            // SAFETY: Submission::fd guarantees ownership on a successful CQE.
            result.fd = Some(unsafe { OwnedFd::from_raw_fd(raw_result) });
        }
        Ok(result)
    }
}

#[derive(Default)]
enum CompletionKind {
    #[default]
    Plain,
    Fd,
}

/// An SQE together with the interpretation of its CQE result.
///
/// ```compile_fail
/// use arctic_rt::op::Submission;
/// use io_uring::squeue::Entry;
///
/// fn replace_sqe(submission: &mut Submission, sqe: Entry) {
///     submission.sqe = sqe;
/// }
/// ```
pub struct Submission {
    sqe: Sqe,
    completion: CompletionKind,
}

impl Submission {
    /// Decode the CQE without taking ownership of a descriptor from its result.
    pub fn plain(sqe: Sqe) -> Self {
        Self {
            sqe,
            completion: CompletionKind::Plain,
        }
    }

    /// Take ownership of the process file descriptor returned in each successful CQE.
    ///
    /// # Safety
    ///
    /// Each successful non-notification CQE, including intermediate CQEs, must
    /// transfer exclusive ownership of a new process file descriptor. Indices
    /// of direct or fixed file slots do not qualify. Success CQEs must be
    /// reported, so the SQE must not use `SKIP_SUCCESS`.
    pub unsafe fn fd(sqe: Sqe) -> Self {
        Self {
            sqe,
            completion: CompletionKind::Fd,
        }
    }
}

/// One completion in the singly linked slab list rooted at `OpEntry::cqe`.
pub(crate) struct CqeEntry {
    pub(crate) cqe: CqeResult,
    pub(crate) next: usize,
}

/// A decoded CQE with an optional selected-buffer view and owned descriptor.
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
    fd: Option<OwnedFd>,
}

impl CqeResult {
    /// Return the numeric result and raw flags, dropping any attached buffer.
    /// A CQE that owns a file descriptor returns an error here.
    /// Use the file-descriptor accessor to take a descriptor owned by the CQE.
    #[inline]
    pub fn into_parts(self) -> (io::Result<usize>, u32) {
        let result = if self.fd.is_some() {
            Err(io::Error::other("Completion contains file descriptor"))
        } else {
            self.result
        };
        (result, self.flags)
    }

    /// Take ownership of the descriptor returned by the operation.
    pub fn try_into_fd(self) -> io::Result<OwnedFd> {
        self.result?;
        self.fd
            .ok_or_else(|| io::Error::other("Completion did not return a file descriptor"))
    }

    #[inline]
    pub(crate) fn has_more(&self) -> bool {
        cqueue::more(self.flags)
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
        let flags = cqe.flags();
        let notif = cqueue::notif(flags).then_some(res);
        let result = if notif.is_some() {
            Ok(0)
        } else if res < 0 {
            Err(io::Error::from_raw_os_error(-res))
        } else {
            Ok(res as usize)
        };
        Self {
            result,
            flags,
            notif,
            buffer: None,
            fd: None,
        }
    }
}

/// Submission and completion behavior for an io_uring operation.
///
/// `submission` describes the request. For single-result polling, CQEs with `MORE` are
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

    /// Build the submission queued by `Op::submit`.
    ///
    /// The default wraps `sqe()` with plain CQE decoding. A wrapper that
    /// delegates to another operation should forward its `submission()` and
    /// retain the resources used by that SQE through the final CQE.
    fn submission(&mut self) -> Submission {
        Submission::plain(self.sqe())
    }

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
        ring: WeakSharedRing,
    },
    Completed(Option<T>),
}

impl<T: Operation, S> Op<T, S> {
    /// Queue an SQE in the current runtime and retain its resources in `Op`.
    ///
    /// Runtime lookup or submission failures call `Operation::error` immediately
    /// and store its output in the completed state.
    pub fn submit(inner: T) -> Self {
        Self::submit_inner(inner, None)
    }

    /// Queue an operation and retain its provided-buffer group in runtime storage.
    fn submit_with_provided(inner: T, ring: SharedBufferRing) -> Self {
        Self::submit_inner(inner, Some(ring))
    }

    fn submit_inner(mut inner: T, providers: Option<SharedBufferRing>) -> Self {
        let Submission { sqe, completion } = inner.submission();
        let entry = OpEntry {
            providers,
            completion,
            ..OpEntry::default()
        };

        let submission = runtime::with_current(|rt| {
            rt.submit(sqe, entry).map(|index| OpState::Pending {
                index,
                submitted: rt.submitted_weak(),
                completed: rt.completed_weak(),
                ring: rt.ring_weak(),
            })
        })
        .map_err(io::Error::other)
        .flatten();

        match submission {
            Ok(state) => Self {
                inner: Some(inner),
                state,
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
        loop {
            match &mut this.state {
                OpState::Pending {
                    index,
                    submitted,
                    completed,
                    ..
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

                        let cqe_entry = slab_list.pop().expect("non-empty CQE queue");
                        if cqe_entry.cqe.has_more() {
                            let Some(inner) = this.inner.as_mut() else {
                                return Poll::Ready(
                                    this.fail(io::Error::other("Operation state is missing")),
                                );
                            };
                            drop(comp);
                            drop(sub);
                            inner.intermediate(cqe_entry.cqe);
                            continue;
                        }

                        let Some(inner) = this.inner.take() else {
                            return Poll::Ready(
                                this.fail(io::Error::other("Operation state is missing")),
                            );
                        };
                        // Retire the handle before the final callback can panic.
                        let index = *index;
                        this.state = OpState::Completed(None);
                        let retired = sub.remove(index);
                        drop(comp);
                        drop(sub);
                        drop(retired);
                        return Poll::Ready(Ok(inner.complete(cqe_entry.cqe)));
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
                    ..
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

                        let cqe_entry = slab_list.pop().expect("non-empty CQE queue");
                        let final_cqe = !cqe_entry.cqe.has_more();
                        let retired = if final_cqe {
                            // Clear the slot even if the final callback panics.
                            let retired = submitted.remove(*index);
                            this.state = OpState::Completed(None);
                            Some(retired)
                        } else {
                            None
                        };
                        drop(comp);
                        drop(submitted);
                        drop(retired);

                        let item = inner.on_cqe(cqe_entry.cqe);
                        if final_cqe || item.is_some() {
                            return Poll::Ready(item.map(Ok));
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
            submitted,
            ring,
            ..
        } = &self.state
            && self.flags & (CANCELABLE | CANCELING) == CANCELABLE
            && submitted.upgrade().is_some_and(|submitted| {
                // A completion callback can already have borrowed the slab.
                submitted
                    .try_borrow()
                    .map_or(true, |slab| slab.contains(*index))
            })
            && let Some(ring) = ring.upgrade()
            && ring.async_cancel(*index as u64).is_ok()
        {
            // TODO(metric): Count explicit cancellation requests by opcode once per operation.
            self.flags |= CANCELING;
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
        let OpState::Pending {
            index,
            submitted,
            completed,
            ring,
        } = &mut self.state
        else {
            return;
        };
        let (Some(submitted), Some(completed)) = (submitted.upgrade(), completed.upgrade()) else {
            return;
        };

        let mut queued = CqeDrain {
            index: SlabListIndex::default(),
            slab: &completed,
        };
        let (waker, retired) = {
            let mut submit = submitted.borrow_mut();
            let Some(entry) = submit.get_mut(*index) else {
                // Runtime shutdown may have already reclaimed this slot.
                return;
            };

            // Reclaim the slot immediately if its final CQE is already queued.
            let has_final = entry.has_final_cqe(&completed);
            queued.index = std::mem::take(&mut entry.cqe);
            let waker = entry.waker.take();
            let retired = if has_final {
                Some(submit.remove(*index))
            } else {
                entry.leak = self.inner.take().map(|op| Box::new(op) as _);
                None
            };
            (waker, retired)
        };

        if retired.is_none()
            && self.flags & (CANCELABLE | CANCELING) == CANCELABLE
            && let Some(ring) = ring.upgrade()
        {
            let _ = ring.async_cancel(*index as u64);
        }

        drop(waker);
        queued.drain();
        drop(retired);
    }
}

struct CqeDrain<'a> {
    index: SlabListIndex,
    slab: &'a RefCell<Slab<CqeEntry>>,
}

impl CqeDrain<'_> {
    fn drain(&mut self) {
        while !self.index.is_empty() {
            // Release the slab borrow before dropping the CQE, since its
            // destructor may reenter the runtime.
            let cqe = SlabList::new(&mut self.index, &mut self.slab.borrow_mut()).pop();
            drop(cqe);
        }
    }
}

impl Drop for CqeDrain<'_> {
    fn drop(&mut self) {
        self.drain();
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
            panic!("completion callback panicked");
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

    fn op_with_final_cqe<S>(
        submitted: &Rc<RefCell<Slab<OpEntry>>>,
        completed: &Rc<RefCell<Slab<CqeEntry>>>,
    ) -> Op<PanicOnCqe, S> {
        let mut entry = OpEntry::default();
        SlabList::new(&mut entry.cqe, &mut completed.borrow_mut())
            .insert(CqeEntry {
                cqe: CqeResult {
                    result: Ok(0),
                    flags: 0,
                    notif: None,
                    buffer: None,
                    fd: None,
                },
                next: usize::MAX,
            })
            .expect("queue final completion");
        let index = submitted.borrow_mut().insert(entry);
        Op {
            inner: Some(PanicOnCqe),
            state: OpState::Pending {
                index,
                submitted: Rc::downgrade(submitted),
                completed: Rc::downgrade(completed),
                ring: WeakSharedRing::default(),
            },
            flags: 0,
            _marker: PhantomData,
        }
    }

    #[test]
    fn final_single_callback_panic_retires_handle() {
        let submitted = Rc::new(RefCell::new(Slab::new()));
        let completed = Rc::new(RefCell::new(Slab::new()));
        let mut op = op_with_final_cqe::<Single>(&submitted, &completed);
        let mut cx = Context::from_waker(Waker::noop());

        let result = catch_unwind(AssertUnwindSafe(|| Pin::new(&mut op).poll(&mut cx)));

        assert!(result.is_err());
        assert!(submitted.borrow().is_empty());
        assert!(matches!(op.state, OpState::Completed(None)));
    }

    #[test]
    fn final_stream_callback_panic_leaves_no_pending_slot() {
        let submitted = Rc::new(RefCell::new(Slab::new()));
        let completed = Rc::new(RefCell::new(Slab::new()));
        let mut op = op_with_final_cqe::<MultiShot>(&submitted, &completed);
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
