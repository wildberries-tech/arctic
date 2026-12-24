mod eventfd;
mod options;

pub use options::IoUringOptions;
pub(crate) mod scheduler;
pub(crate) mod storage;
pub mod time;

use std::cell::{Cell, RefCell};
use std::future::Future;
use std::io;
use std::mem::ManuallyDrop;
use std::os::fd::{AsRawFd, RawFd};
use std::process::exit;
use std::rc::{Rc, Weak};
use std::task::{Context, Poll, RawWaker, RawWakerVTable, Waker};
use std::time::{Duration, Instant};

use futures::pin_mut;
use io_uring::IoUring;
use io_uring::squeue;
use slab::Slab;
use tracing::trace_span;

use crate::buffer::{
    DEFAULT_MIN_AVAILABLE_BUFFERS, FixedBuffer, FixedBufferError, FixedBuffersPool,
    ProvidedBufferPool, SharedBufferRing,
};
use crate::op::{CqeEntry, OpEntry};
use crate::runtime::eventfd::WAKEUP_TOKEN;
use crate::runtime::scheduler::{Scheduler, seq};
use crate::runtime::storage::SlabList;
use crate::sync::Arc;
use crate::task::{JoinHandle, List, RawTask, TaskRef};
use crate::time::time_wheel::TimeWheel;
use crate::time::{BtreeMapTimers, Reactor, TimeoutBackend, TimeoutBackendConfig};
use crate::{Error, Result};

use super::ring::{SKIP_SUCCESS_TOKEN, SharedRing, WeakSharedRing};

thread_local! {
    static BLOCKED_ON: Cell<bool> = const { Cell::new(false) };
}

scoped_tls::scoped_thread_local!(static CURRENT: Runtime);

pub(crate) fn with_current<F, R>(f: F) -> Result<R>
where
    F: FnOnce(&Runtime) -> R,
{
    CURRENT
        .is_set()
        .then(|| CURRENT.with(f))
        .ok_or(Error::NoRuntime)
}

#[derive(Clone)]
pub struct Runtime {
    ring: SharedRing,

    scheduler: Arc<Scheduler>,

    submitted: Rc<RefCell<Slab<OpEntry>>>,
    completed: Rc<RefCell<Slab<CqeEntry>>>,

    reactor: Option<Rc<RefCell<time::Reactor>>>,

    wakeup_registered: Rc<Cell<bool>>,

    fixed: Rc<Option<FixedBuffersPool>>,
    provided: Rc<RefCell<ProvidedBufferPool>>,

    incomplete_tasks: Rc<RefCell<List>>,
}

impl Runtime {
    pub fn builder() -> Builder {
        Builder::default()
    }

    pub fn enter<R>(&self, f: impl FnOnce() -> R) -> R {
        CURRENT.set(self, f)
    }

    pub fn block_on<F: Future>(&self, future: F) -> Result<F::Output> {
        struct BlockOnGuard {
            _priv: (),
        }

        impl BlockOnGuard {
            pub fn try_block() -> Result<Self> {
                if BLOCKED_ON.get() {
                    Err(Error::NestedBlockOn)
                } else {
                    BLOCKED_ON.set(true);
                    Ok(Self { _priv: () })
                }
            }
        }

        impl Drop for BlockOnGuard {
            fn drop(&mut self) {
                BLOCKED_ON.replace(false);
            }
        }

        let _guard = BlockOnGuard::try_block()?;
        self.enter(|| {
            let size = std::mem::size_of::<F>();
            if size > 2048 {
                self.run_inner(Box::pin(future))
            } else {
                self.run_inner(future)
            }
        })
    }

    fn park_and_maybe_sleep(&self, timeout: Option<Duration>) -> Result<bool> {
        // Snapshot the wake generation before publishing PARKED.
        let snap = seq(self.scheduler.state());

        // Service I/O without waiting while runnable work is already known.
        if self.scheduler.block_on_woken() || !self.scheduler.is_empty() {
            self.scheduler.unpark();
            return self.ring.wait_event(0, timeout);
        }

        // Publish PARKED so concurrent notifications can wake the eventfd.
        self.scheduler.park();

        // Recheck for notifications or queued work that raced with parking.
        let now = seq(self.scheduler.state());

        let changed = now != snap;

        let should_not_sleep =
            changed || self.scheduler.block_on_woken() || !self.scheduler.is_empty();

        if should_not_sleep {
            // Clear PARKED and service I/O without waiting for a new event.
            self.scheduler.unpark();
            self.ring.wait_event(0, timeout)
        } else {
            let result = self.ring.wait_event(1, timeout);
            self.scheduler.unpark();

            result
        }
    }

    fn process_completion_queue(&self) -> Result<()> {
        while let Some(cqe) = self.ring.next() {
            let key = cqe.user_data();

            // Handle the reserved eventfd wakeup completion.
            if key == WAKEUP_TOKEN {
                // Queue another read so a later notification can wake the runtime.
                self.wakeup_registered.set(false);
                self.register_wakeup()?;

                // Allow a later parked notification to issue another eventfd write.
                self.scheduler.clear_pending_wakeup();

                continue;
            } else if key == SKIP_SUCCESS_TOKEN {
                // Discard completions carrying the fire-and-forget token.
                continue;
            }

            let mut submitted = self.submitted.borrow_mut();
            let entry = submitted
                .get_mut(key as usize)
                .ok_or(Error::MissingOperation(key))?;

            // TODO(metric): On the final CQE (!more), decrement pending SQEs and record
            // latency by opcode, including operations whose Op was dropped or cancelled.
            let cqe = entry.decode_cqe(cqe)?;

            // Live handles consume their own completed slots. Abandoned handles
            // leave resources here until the runtime receives the final CQE.
            if entry.leak.is_some() {
                let retired = (!cqe.has_more()).then(|| submitted.remove(key as usize));
                drop(submitted);
                drop(cqe);
                drop(retired);
            } else {
                SlabList::new(&mut entry.cqe, &mut self.completed.borrow_mut()).insert(
                    CqeEntry {
                        cqe,
                        next: usize::MAX,
                    },
                )?;

                // Consume the waker to coalesce several CQEs into one notification.
                let waker = entry.waker.take();
                drop(submitted);
                if let Some(waker) = waker {
                    waker.wake();
                }
            }
        }

        Ok(())
    }

    fn run_inner<F: Future>(&self, future: F) -> Result<F::Output> {
        pin_mut!(future);

        let waker = BlockOnWaker::new(Arc::clone(&self.scheduler));
        let waker_ref = BlockOnWaker::waker_ref(&waker);
        let mut cx = Context::from_waker(&waker_ref.waker);
        cx.waker().wake_by_ref(); // Request the initial poll of the root future.

        // Queue the eventfd read used by cross-thread wakeups.
        self.register_wakeup()?;

        loop {
            // TODO(metric): Count event-loop iterations for this runtime.

            // TODO: Test an already-expired timer registered during scheduler.poll().
            // The next wait must not delay its processing.
            if let Some(reactor) = self.reactor.as_ref() {
                reactor.borrow_mut().process_timers()?;
            };

            self.scheduler.poll();

            if waker.reset() {
                let span = trace_span!("main task");
                if let Poll::Ready(out) = span.in_scope(|| future.as_mut().poll(&mut cx)) {
                    return Ok(out);
                }
            }

            let timer_deadline = self.reactor.as_ref().and_then(|r| r.borrow().next_check);
            let wait_timeout = timer_deadline.map(|d| d.saturating_duration_since(Instant::now()));

            if self.park_and_maybe_sleep(wait_timeout)? {
                self.process_completion_queue()?;
            }
        }
    }

    // Keep at most one eventfd read registered for this runtime.
    fn register_wakeup(&self) -> Result<()> {
        static mut BUF: [u8; 8] = [0u8; 8];

        if self.wakeup_registered.replace(true) {
            // A read is already registered.
            return Ok(());
        }

        #[allow(static_mut_refs)]
        unsafe {
            let fd = io_uring::types::Fd(self.scheduler.eventfd.as_raw_fd());
            let sqe = io_uring::opcode::Read::new(fd, BUF.as_mut_ptr(), 8)
                .build()
                .user_data(WAKEUP_TOKEN);

            self.ring.submit(sqe).map_err(Error::SubmitWakeup)?;
        }
        Ok(())
    }

    fn allocate_task<F: Future>(&self, future: F) -> Result<TaskRef> {
        if std::mem::size_of::<F>() > 2048 {
            RawTask::allocate(
                Box::pin(future),
                Arc::clone(&self.scheduler),
                Rc::clone(&self.incomplete_tasks),
            )
        } else {
            RawTask::allocate(
                future,
                Arc::clone(&self.scheduler),
                Rc::clone(&self.incomplete_tasks),
            )
        }
    }

    /// Spawn a task on this runtime.
    pub fn spawn<F>(&self, future: F) -> Result<JoinHandle<'static, F::Output>>
    where
        F: Future + 'static,
        F::Output: 'static,
    {
        let mut task = self.allocate_task(future)?;
        task.notify();
        let handler = JoinHandle::new(task);
        Ok(handler)
    }

    /// Spawn a task that may borrow non-`'static` data.
    ///
    /// Dropping the returned handle cancels the task by dropping its future.
    ///
    /// # Safety
    ///
    /// The caller must uphold the borrow-lifetime requirements of
    /// [`crate::spawn_scoped`]. This runtime does not keep borrowed data alive.
    /// Forgetting or leaking the handle does not cancel the task.
    ///
    /// ```compile_fail,E0133
    /// let runtime = arctic_rt::Runtime::builder().build().unwrap();
    /// let _ = runtime.spawn_scoped(async {});
    /// ```
    pub unsafe fn spawn_scoped<'a, F>(&self, future: F) -> Result<JoinHandle<'a, F::Output>>
    where
        F: Future + 'a,
        F::Output: 'a,
    {
        let mut task = self.allocate_task(future)?;
        task.notify();
        let handler = JoinHandle::new_scoped(task);
        Ok(handler)
    }

    pub(crate) fn submitted_weak(&self) -> Weak<RefCell<Slab<OpEntry>>> {
        Rc::downgrade(&self.submitted)
    }

    pub(crate) fn completed_weak(&self) -> Weak<RefCell<Slab<CqeEntry>>> {
        Rc::downgrade(&self.completed)
    }

    pub(crate) fn ring_weak(&self) -> WeakSharedRing {
        self.ring.downgrade()
    }

    pub(crate) fn reactor_weak(&self) -> Option<Weak<RefCell<Reactor>>> {
        self.reactor.as_ref().map(Rc::downgrade)
    }

    pub(crate) fn submit(&self, sqe: squeue::Entry, op: OpEntry) -> io::Result<usize> {
        if self.scheduler.is_closed() {
            return Err(io::ErrorKind::BrokenPipe.into());
        }

        let mut ud = self.submitted.borrow_mut();
        let entry = ud.vacant_entry();
        let key = entry.key();
        let sqe = sqe.user_data(key as u64);

        self.ring.submit(sqe)?;
        // TODO(metric): Store opcode/submission time in OpEntry and increment pending
        // SQEs only after a successful submit and finish timing on the final CQE.
        entry.insert(op);
        Ok(key)
    }

    fn submit_and_forget(&self, sqe: squeue::Entry) -> io::Result<()> {
        self.ring.submit_and_forget(sqe)
    }

    pub(crate) fn aquire_fixed_buffer(&self) -> Result<FixedBuffer> {
        match self.fixed.as_ref() {
            Some(pool) => pool.acquire().ok_or(Error::FixedBuffersExhausted),
            None => Err(Error::FixedBuffersDisabled),
        }
    }

    pub(crate) fn aquire_buffer_ring(&self, size: usize) -> Result<SharedBufferRing> {
        let mut provided = self.provided.borrow_mut();
        // Find the bucket containing rings for this buffer-size class.
        let rings = provided.rings(size);

        // Select by availability within the power-of-two size bucket.
        // TODO: Also require a sufficient exact buffer size.
        // Rings in one bucket can have different payload sizes.
        if let Some(ring) = rings.iter().find(|ring| ring.free() > 0 || ring.has_slot()) {
            if ring.free() == 0 {
                // Add a buffer when the selected ring has no available payload.
                ring.allocate()?;
            }
            Ok(ring.clone())
        } else {
            // Create another group when all existing rings in this class are full.
            let ring = provided.add_ring(size, true)?;
            ring.allocate()?;
            Ok(ring)
        }
    }

    fn graceful_shutdown(&self) -> Result<()> {
        // Mark the scheduler dead so enqueue requests that observe it are rejected.
        self.scheduler.dead();

        // Drop all remaining task state and remove its list membership.
        loop {
            let Some(head) = self.incomplete_tasks.borrow_mut().head() else {
                break;
            };

            // Hold a reference while shutdown removes the task from the list.
            let mut tref = unsafe { TaskRef::clone_from_raw(head) };
            tref.shutdown();
        }

        // Task shutdown drops task-owned Ops, whose Drop reclaims slots with a
        // buffered final CQE. Ops held by the caller can outlive the runtime, so
        // reclaim their completed slots here before waiting for pending operations.
        let mut next_key = 0;
        loop {
            let retired = {
                let mut submitted = self.submitted.borrow_mut();
                (next_key..submitted.capacity()).find_map(|key| {
                    next_key = key + 1;
                    let entry = submitted.get_mut(key)?;
                    entry
                        .has_final_cqe(&self.completed)
                        .then(|| submitted.remove(key))
                })
            };
            let Some(mut retired) = retired else {
                break;
            };
            retired.drain_cqes(&self.completed);
        }

        // Retained operation resources do not imply that cancellation was submitted.
        for (ud, _) in self.submitted.borrow().iter() {
            let sqe = io_uring::opcode::AsyncCancel::new(ud as u64).build();
            self.submit_and_forget(sqe)?;
        }

        while !self.submitted.borrow().is_empty() {
            // Wait for completion, either normally or in response to cancellation.
            self.ring.wait_event(1, None)?;

            while let Some(cqe) = self.ring.next() {
                let key = cqe.user_data();
                if key == WAKEUP_TOKEN || key == SKIP_SUCCESS_TOKEN {
                    continue;
                }

                let (cqe, mut retired) = {
                    let mut submitted = self.submitted.borrow_mut();
                    let entry = submitted
                        .get_mut(key as usize)
                        .ok_or(Error::MissingOperation(key))?;
                    let cqe = entry.decode_cqe(cqe)?;
                    let retired = (!cqe.has_more()).then(|| submitted.remove(key as usize));
                    (cqe, retired)
                };
                if let Some(retired) = &mut retired {
                    retired.drain_cqes(&self.completed);
                }
                drop(cqe);
                drop(retired);

                // TODO(metric): Include this path in final-CQE latency and pending accounting.
            }
        }

        // TODO: Verify fixed-buffer lifetime across final ring and pool teardown.

        Ok(())
    }
}

impl Drop for Runtime {
    fn drop(&mut self) {
        if Rc::strong_count(&self.completed) != 1 {
            return;
        }

        if let Err(err) = self.enter(|| self.graceful_shutdown()) {
            // Failed shutdown can leave kernel-owned resources pending.
            eprintln!("Failed to shutdown runtime gracefully: {:?}", err);
            exit(1)
        }
    }
}

/// Builds a runtime with explicit scheduler, buffer and io_uring settings.
///
/// By default, fixed buffers are disabled, timers use io_uring, and each scheduler
/// pass drains all ready tasks. Setter methods consume and return the builder.
///
/// ```no_run
/// use arctic_rt::{IoUringOptions, Runtime};
///
/// # fn main() -> arctic_rt::Result<()> {
/// let runtime = Runtime::builder()
///     .wake_batch_size(61)
///     .io_uring(IoUringOptions {
///         cqsize: Some(2048),
///         ..Default::default()
///     })
///     .fixed_buffers(256, 1024)
///     .build()?;
/// # Ok(())
/// # }
/// ```
#[derive(Debug)]
#[must_use]
pub struct Builder {
    io_uring: IoUringOptions,
    timeout_backend: TimeoutBackendConfig,
    wake_batch_size: usize,
    fixed_buffers: Option<FixedBuffers>,
    provided_buffers_min_available: u16,
    attach_wq: Option<RawFd>,
}

#[derive(Debug)]
struct FixedBuffers {
    count: usize,
    buffer_size: usize,
}

impl Default for Builder {
    fn default() -> Self {
        Self {
            io_uring: IoUringOptions::default(),
            timeout_backend: TimeoutBackendConfig::default(),
            wake_batch_size: 0,
            fixed_buffers: None,
            provided_buffers_min_available: DEFAULT_MIN_AVAILABLE_BUFFERS,
            attach_wq: None,
        }
    }
}

impl Builder {
    /// Create a builder with the default runtime settings.
    pub fn new() -> Self {
        Self::default()
    }

    /// Replace the io_uring options. The default submission-queue size is 1024.
    pub fn io_uring(mut self, options: IoUringOptions) -> Self {
        self.io_uring = options;
        self
    }

    /// Select the timer backend. Defaults to [`TimeoutBackendConfig::IoUring`].
    pub fn timeout_backend(mut self, backend: TimeoutBackendConfig) -> Self {
        self.timeout_backend = backend;
        self
    }

    /// Limit task polls per scheduler pass. Zero drains all ready tasks.
    pub fn wake_batch_size(mut self, size: usize) -> Self {
        self.wake_batch_size = size;
        self
    }

    /// Enable a registered pool with `count` logical buffers of `buffer_size` bytes.
    ///
    /// Fixed buffers are disabled by default. Building fails if either argument
    /// is zero or `buffer_size` exceeds 1 GiB. Registration alone does not make
    /// all I/O operations zero-copy. See [`FixedBuffer`] for sizing guidance
    /// and examples of acquiring and reusing registered buffers.
    pub fn fixed_buffers(mut self, count: usize, buffer_size: usize) -> Self {
        self.fixed_buffers = Some(FixedBuffers { count, buffer_size });
        self
    }

    /// Set the available-buffer threshold for recycling provided buffers.
    ///
    /// Defaults to 128. After application and kernel references are released,
    /// payloads are recycled while availability is below this threshold and
    /// otherwise freed. This does not preallocate buffers. See
    /// [`ProvidedBuffer`](crate::buffer::ProvidedBuffer) for receive examples.
    pub fn provided_buffers_min_available(mut self, count: u16) -> Self {
        self.provided_buffers_min_available = count;
        self
    }

    /// Attach io_uring to an existing worker pool identified by `fd`.
    /// Keep the descriptor open until [`Self::build`] completes.
    pub fn setup_attach_wq(mut self, fd: RawFd) -> Self {
        self.attach_wq = Some(fd);
        self
    }

    /// Create the runtime and register its configured buffer pools.
    pub fn build(self) -> Result<Runtime> {
        if self
            .fixed_buffers
            .as_ref()
            .is_some_and(|buffers| buffers.count == 0)
        {
            return Err(FixedBufferError::BufferCountIsZero.into());
        }
        let mut builder = IoUring::builder();

        if let Some(sqpoll) = self.io_uring.sqpoll {
            builder.setup_sqpoll(sqpoll.as_millis() as u32);
        }

        if let Some(cqsize) = self.io_uring.cqsize {
            builder.setup_cqsize(cqsize);
        }

        if self.io_uring.submit_all {
            builder.setup_submit_all();
        }

        if self.io_uring.coop_taskrun {
            builder.setup_coop_taskrun();

            // Cooperative mode avoids forced task-work interruptions. TASKRUN_FLAG
            // lets the event loop detect pending work before deciding whether to enter.
            // https://man7.org/linux/man-pages/man7/io_uring_setup_flags.7.html (Task run flags)
            builder.setup_taskrun_flag();
        }

        if self.io_uring.taskrun_flag {
            builder.setup_taskrun_flag();
        }

        if self.io_uring.defer_taskrun {
            builder.setup_defer_taskrun();

            // Deferred task work requires SINGLE_ISSUER and an enter with GETEVENTS.
            // TASKRUN_FLAG exposes pending work even when the SQ is empty.
            // https://man7.org/linux/man-pages/man7/io_uring_setup_flags.7.html (Task run flags)
            builder.setup_single_issuer();
            builder.setup_taskrun_flag();
        }

        if self.io_uring.single_issuer {
            builder.setup_single_issuer();
        }

        if let Some(fd) = self.attach_wq {
            builder.setup_attach_wq(fd);
        }

        let ring = builder
            .build(self.io_uring.buffer_entries.get())
            .map_err(Error::BuildIoUring)?;

        let ring = SharedRing::new(Rc::new(RefCell::new(ring)));

        let reactor = match self.timeout_backend {
            TimeoutBackendConfig::BtreeMap => Some(Rc::new(RefCell::new(Reactor {
                next_check: None,
                timers: TimeoutBackend::BtreeMap(BtreeMapTimers::default()),
            }))),
            TimeoutBackendConfig::TimeWheel(config) => {
                let time_wheel = TimeWheel::new(
                    Instant::now(),
                    config.window,
                    config.slot_duration,
                    config.subslots.get(),
                    config.time_lines.get(),
                    None,
                )?;

                Some(Rc::new(RefCell::new(Reactor {
                    next_check: None,
                    timers: TimeoutBackend::TimeWheel(time_wheel),
                })))
            }
            TimeoutBackendConfig::IoUring => None,
        };

        let fixed = self
            .fixed_buffers
            .as_ref()
            .map(|buffers| FixedBuffersPool::new(buffers.buffer_size, buffers.count))
            .transpose()?;

        if let Some(fixed) = fixed.as_ref() {
            ring.register_buffers(fixed)?;
        }

        let uring = ring.clone();

        Ok(Runtime {
            ring,
            scheduler: Arc::new(
                Scheduler::new_with(self.wake_batch_size).map_err(Error::BuildScheduler)?,
            ),
            submitted: Rc::default(),
            completed: Rc::default(),
            reactor,
            wakeup_registered: Rc::new(Cell::new(false)),

            fixed: Rc::new(fixed),
            provided: Rc::new(RefCell::new(ProvidedBufferPool::with(
                uring,
                self.provided_buffers_min_available,
            ))),

            incomplete_tasks: Rc::default(),
        })
    }
}

struct BlockOnWaker {
    scheduler: Arc<Scheduler>,
}

impl BlockOnWaker {
    const BLOCK_ON_WAKER_VTABLE: RawWakerVTable = RawWakerVTable::new(
        Self::clone_waker,
        Self::wake,
        Self::wake_by_ref,
        Self::drop_waker,
    );

    fn new(scheduler: Arc<Scheduler>) -> Arc<Self> {
        Arc::new(Self { scheduler })
    }

    fn reset(&self) -> bool {
        self.scheduler.reset_block_on_woken()
    }

    fn waker_ref(this: &Arc<BlockOnWaker>) -> WakerRef<'_> {
        let waker = unsafe {
            Waker::from_raw(RawWaker::new(
                Arc::as_ptr(this) as *const (),
                &Self::BLOCK_ON_WAKER_VTABLE,
            ))
        };

        WakerRef {
            waker: ManuallyDrop::new(waker),
            _marker: std::marker::PhantomData,
        }
    }

    unsafe fn clone_waker(ptr: *const ()) -> RawWaker {
        unsafe {
            Arc::increment_strong_count(ptr);
        }
        RawWaker::new(ptr, &Self::BLOCK_ON_WAKER_VTABLE)
    }

    unsafe fn wake(ptr: *const ()) {
        let arc = unsafe { Arc::from_raw(ptr as *const BlockOnWaker) };
        arc.scheduler.notify_block_on();
    }

    unsafe fn wake_by_ref(ptr: *const ()) {
        let arc = ManuallyDrop::new(unsafe { Arc::from_raw(ptr as *const BlockOnWaker) });
        arc.scheduler.notify_block_on();
    }

    unsafe fn drop_waker(ptr: *const ()) {
        let _ = unsafe { Arc::from_raw(ptr as *const BlockOnWaker) };
    }
}

struct WakerRef<'a> {
    waker: ManuallyDrop<Waker>,
    _marker: std::marker::PhantomData<&'a ()>,
}

#[cfg(test)]
#[cfg(not(loom))]
mod tests {
    use std::{
        assert_matches,
        future::Future,
        io::{Read, Write},
        marker::PhantomData,
        net::{TcpListener, TcpStream as StdTcpStream},
        os::fd::OwnedFd,
        pin::Pin,
        rc::Rc,
        sync::{
            Arc, Mutex,
            atomic::{AtomicBool, Ordering},
            mpsc,
        },
        task::{Context, Poll, Waker},
        thread::{self, ThreadId},
        time::Duration,
    };

    use crate::io::traits::Device;
    use crate::op::Op;
    use crate::op::recv::RecvProvided;
    use crate::{
        Error,
        io::{SharedFd, TcpStream},
    };
    use crate::{Runtime, buffer::ProvidedBuffer};

    #[test_case::test_case(false, false; "abandoned_before_drain")]
    #[test_case::test_case(true, false; "abandoned_after_drain")]
    #[test_case::test_case(false, true; "shutdown_before_drain")]
    #[test_case::test_case(true, true; "shutdown_after_drain")]
    fn unconsumed_accept_closes_socket(buffered: bool, shutdown: bool) {
        let rt = Runtime::builder().build().unwrap();
        let listener = TcpListener::bind(("127.0.0.1", 0)).unwrap();
        let mut peer = StdTcpStream::connect(listener.local_addr().unwrap()).unwrap();
        let listener = SharedFd::from(OwnedFd::from(listener));
        let timeout = Duration::from_secs(2);
        peer.set_read_timeout(Some(timeout)).unwrap();

        let accept = rt.enter(|| Op::accept(&listener));
        assert!(rt.ring.wait_event(1, Some(timeout)).unwrap());
        if buffered {
            rt.process_completion_queue().unwrap();
        }

        if shutdown {
            drop(rt);
            drop(accept);
        } else {
            drop(accept);
            rt.process_completion_queue().unwrap();
        }

        assert_eq!(peer.read(&mut [0]).unwrap(), 0);
    }

    async fn yield_now() {
        struct YieldNow {
            yielded: bool,
        }

        impl Future for YieldNow {
            type Output = ();

            fn poll(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<()> {
                if self.yielded {
                    return Poll::Ready(());
                }

                self.yielded = true;

                cx.waker().wake_by_ref();

                Poll::Pending
            }
        }

        YieldNow { yielded: false }.await;
    }

    // A !Send + !Sync guard that detects destruction outside its owning thread.
    struct DropMustHappenOn {
        owner: ThreadId,
        dropped_on_wrong_thread: Arc<AtomicBool>,
        /// Keeps the guard !Send and !Sync.
        _not_send_sync: PhantomData<Rc<()>>,
    }

    impl DropMustHappenOn {
        fn new(flag: Arc<AtomicBool>) -> Self {
            Self {
                owner: thread::current().id(),
                dropped_on_wrong_thread: flag,
                _not_send_sync: PhantomData,
            }
        }
    }

    impl Drop for DropMustHappenOn {
        fn drop(&mut self) {
            if thread::current().id() != self.owner {
                self.dropped_on_wrong_thread.store(true, Ordering::SeqCst);
            }
        }
    }

    // Save the first waker and remain pending.
    struct SavesWakerOnceThenPending {
        _guard: DropMustHappenOn,
        saved: Arc<Mutex<Option<Waker>>>,
        polled: bool,
    }

    impl Future for SavesWakerOnceThenPending {
        type Output = ();

        fn poll(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<()> {
            if !self.polled {
                self.polled = true;
                *self.saved.lock().unwrap() = Some(cx.waker().clone());
            }
            Poll::Pending
        }
    }

    /// Dropping a waker on another thread must not destroy the local future there.
    #[test]
    fn task_must_be_dropped_on_owner_thread() {
        let rt = super::Runtime::builder().build().expect("rt");

        let dropped_on_wrong_thread = Arc::new(AtomicBool::new(false));
        let saved_waker: Arc<Mutex<Option<Waker>>> = Arc::new(Mutex::new(None));

        rt.block_on(async {
            // Create the guard on the runtime thread whose ownership it checks.
            let fut = SavesWakerOnceThenPending {
                _guard: DropMustHappenOn::new(dropped_on_wrong_thread.clone()),
                saved: saved_waker.clone(),
                polled: false,
            };

            // Detach the task by immediately dropping its join handle.
            crate::spawn(fut).expect("spawn future");

            // Let the task run once and save its waker.
            yield_now().await;

            // Take the saved waker out of the shared slot.
            let w = saved_waker
                .lock()
                .unwrap()
                .take()
                .expect("waker must be saved after first tick");

            // Simulate a remote holder dropping its waker without waking the task.
            // The incomplete-task list still retains the pending future.
            let t = thread::spawn(move || drop(w));
            t.join().unwrap();

            // Give the executor another turn before runtime shutdown.
            yield_now().await;
        })
        .expect("block_on");

        assert!(
            !dropped_on_wrong_thread.load(Ordering::SeqCst),
            "Future/!Send data was dropped on non-owner thread via RawWaker::drop"
        );
    }

    /// Consume a short TCP read, cancel a speculative next read, and repeat.
    ///
    /// The test checks that completed and cancelled receives release incremental
    /// provided-buffer views without continually growing the payload allocation set.
    #[test]
    fn cancelling_recv_after_short_read_reuses_incremental_provided_buffer() {
        const ITERATIONS: usize = 256;
        const BUFFER_SIZE: usize = 1024;

        if !crate::caps::supports_incremental_provided_buffers() {
            eprintln!("skipping: kernel does not support IOU_PBUF_RING_INC");
            return;
        }

        let listener = TcpListener::bind(("127.0.0.1", 0)).expect("bind test server");
        let address = listener.local_addr().expect("test server address");
        let (write_tx, write_rx) = mpsc::sync_channel::<()>(0);

        let server = thread::spawn(move || {
            let (mut socket, _) = listener.accept().expect("accept test client");
            while write_rx.recv().is_ok() {
                socket.write_all(b"x").expect("write response byte");
            }
        });

        let rt = super::Runtime::builder().build().expect("build runtime");
        rt.block_on(async {
            let stream = TcpStream::connect(address).await.expect("connect test client");
            let ring = crate::acquire_provided_group(BUFFER_SIZE)
                .expect("acquire provided buffer ring");

            for _ in 0..ITERATIONS {
                write_tx.send(()).expect("request response byte");

                let buffer: ProvidedBuffer = Op::<RecvProvided>::recv_provided(
                    stream.fd(),
                    ring.clone(),
                )
                .await
                .expect("receive operation state")
                .expect("receive response byte")
                .1
                .expect("kernel selected a provided buffer");
                assert_eq!(buffer.as_ref(), b"x");
                drop(buffer);

                let mut speculative =
                    Op::<RecvProvided>::recv_provided(stream.fd(), ring.clone());
                speculative.cancel();
                let error = speculative
                    .await
                    .expect("receive operation state")
                    .expect_err("speculative receive must be cancelled");
                assert!(
                    error.raw_os_error() == Some(libc::ECANCELED),
                    "unexpected cancellation error: {error:#?}"
                );
            }

            let allocated = ring.allocated_buffers();
            assert!(
                allocated < ITERATIONS / 4,
                "provided buffer ring grew to {allocated} buffers after {ITERATIONS} short-read/cancel cycles"
            );
        })
        .expect("run reproduction");

        drop(write_tx);
        server.join().expect("join test server");
    }

    #[test]
    fn block_on_inside_block_on_is_err() {
        let rt1 = Runtime::builder().build().expect("runtime 1");
        let result = rt1.block_on(async {
            let rt2 = Runtime::builder().build().expect("runtime 2");
            rt2.block_on(async { println!("test") })?;
            Ok::<_, Error>(())
        });

        assert_matches!(result, Ok(Err(Error::NestedBlockOn)));
        rt1.block_on(async {}).expect("block_on after completion");
    }
}
