//! Thread-local access to io_uring through `SharedRing`.
//!
//! Clones share an `IoUring` through `Rc<RefCell<_>>`. The submission queue holds
//! SQEs and the completion queue holds CQEs. The runtime matches completions to
//! operations using `user_data`.
//! `crate::op` manages operation-owned resources.
//!
//! `submit` queues an SQE, flushing existing submissions if the queue is full.
//! Enqueueing does not imply that the kernel has completed the operation.
//!
//! `wait_event` submits pending work and optionally waits with a timeout. It
//! accounts for SQPOLL, deferred task work and CQ overflow: an empty SQ does not
//! necessarily mean that no kernel work remains. Timeouts and interrupted waits
//! return `Ok(false)`.
//!
//! This module also registers fixed buffers and provided-buffer rings. Incremental
//! buffer registration falls back to ordinary registration when unsupported.
//! Registration alone does not guarantee zero-copy I/O.

use core::fmt;
use std::cell::RefCell;
use std::io;
use std::rc::{Rc, Weak};
use std::time::Duration;

use io_uring::squeue::{Entry as Sqe, Flags};
use io_uring::types::{IOU_PBUF_RING_INC, SubmitArgs, Timespec};
use io_uring::{IoUring, cqueue::Entry as Cqe};

use crate::buffer::{BufferRing, FixedBuffersPool};
use crate::{Error, Result, caps};

pub(crate) const SKIP_SUCCESS_TOKEN: u64 = u64::MAX - 1;

#[derive(Clone)]
pub(crate) struct SharedRing(Rc<RefCell<IoUring>>);

#[derive(Debug, Default)]
pub(crate) struct WeakSharedRing(Weak<RefCell<IoUring>>);

impl WeakSharedRing {
    pub(crate) fn upgrade(&self) -> Option<SharedRing> {
        self.0.upgrade().map(SharedRing)
    }
}

impl fmt::Debug for SharedRing {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_tuple("SharedRing").finish()
    }
}

impl SharedRing {
    pub(crate) fn new(ring: Rc<RefCell<IoUring>>) -> Self {
        Self(ring)
    }

    pub(crate) fn downgrade(&self) -> WeakSharedRing {
        WeakSharedRing(Rc::downgrade(&self.0))
    }

    pub(crate) fn wait_event(&self, min_complete: u32, timeout: Option<Duration>) -> Result<bool> {
        tracing::trace!(min_complete = min_complete, "wait event");
        let mut ring = self.0.borrow_mut();

        let sqpoll = ring.params().is_setup_sqpoll();
        let (sq_empty, taskrun, cq_overflow) = {
            let sq = ring.submission();
            (sq.is_empty(), sq.taskrun(), sq.cq_overflow())
        };

        // An empty SQ can still have pending task work or overflowed completions.
        // GETEVENTS may be needed to make those completions visible in the CQ.
        // https://man7.org/linux/man-pages/man3/io_uring_cq_has_overflow.3.html
        if !sqpoll && min_complete == 0 && sq_empty && !taskrun && !cq_overflow {
            return Ok(true);
        }

        let ts = timeout.map(Self::dur_to_timespec);
        let mut submit_args = SubmitArgs::new();

        if let Some(ref ts) = ts {
            submit_args = submit_args.timespec(ts);
        }

        let result = if taskrun && min_complete == 0 {
            // Process deferred task work through GETEVENTS, without requiring a
            // newly completed request when min_complete is zero.
            // https://man7.org/linux/man-pages/man2/io_uring_enter.2.html (IORING_ENTER_GETEVENTS)
            let to_submit = ring.submission().len() as u32;
            let flags = io_uring::EnterFlags::GETEVENTS | io_uring::EnterFlags::EXT_ARG;

            // SAFETY: The SQ entries are published, and arguments and timespec live until return.
            unsafe {
                ring.submitter()
                    .enter(to_submit, 0, flags.bits(), Some(&submit_args))
            }
        } else {
            // Let the io_uring crate handle SQPOLL publication, NEED_WAKEUP and CQ overflow.
            // An early return here would bypass those checks.
            // https://man7.org/linux/man-pages/man2/io_uring_setup.2.html (IORING_SETUP_SQPOLL)
            ring.submitter()
                .submit_with_args(min_complete as usize, &submit_args)
        };

        match result {
            Ok(_) => Ok(true),
            // CQ overflow can return EBUSY before every completion fits in the CQ.
            // Let the caller drain available entries before retrying.
            // https://man7.org/linux/man-pages/man2/io_uring_enter.2.html (ERRORS: EBUSY)
            Err(err) if err.raw_os_error() == Some(libc::EBUSY) => Ok(true),
            Err(err) if err.raw_os_error() == Some(libc::ETIME) => Ok(false),
            Err(err) if err.raw_os_error() == Some(libc::EINTR) => Ok(false),
            Err(err) => Err(Error::WaitIoUring(err)),
        }
    }

    pub(crate) fn next(&self) -> Option<Cqe> {
        let mut ring = self.0.borrow_mut();

        ring.completion().next()
    }

    pub(crate) fn register_buffers(&self, buffers: &FixedBuffersPool) -> Result<()> {
        let ring = self.0.borrow();
        let iovecs = buffers.iovecs();

        unsafe { ring.submitter().register_buffers(iovecs) }.map_err(Error::RegisterFixedBuffers)
    }

    pub(crate) fn unregister_buffers_ring(&self, bgid: u16) -> io::Result<()> {
        self.0.borrow().submitter().unregister_buf_ring(bgid)
    }

    pub(crate) fn register_buffer_ring(&self, buf_ring: &BufferRing) -> io::Result<()> {
        let ring = self.0.borrow();
        let mut flags = 0_u32;

        if buf_ring.incremental() {
            if caps::supports_incremental_provided_buffers() {
                flags |= IOU_PBUF_RING_INC;
            } else {
                warn!(
                    "Kernel does not support incremental provided buffers, falling back to non-incremental registration"
                );
            }
        }

        unsafe {
            ring.submitter().register_buf_ring_with_flags(
                buf_ring.as_ptr() as u64,
                buf_ring.entries(),
                buf_ring.id(),
                flags as u16,
            )
        }
    }

    pub(crate) fn submit(&self, sqe: Sqe) -> io::Result<()> {
        let mut ring = self.0.borrow_mut();

        while let Err(_err) = unsafe { ring.submission().push(&sqe) } {
            ring.submit()?;
        }

        Ok(())
    }

    pub(crate) fn submit_and_forget(&self, sqe: Sqe) -> io::Result<()> {
        self.submit(sqe.user_data(SKIP_SUCCESS_TOKEN).flags(Flags::SKIP_SUCCESS))
    }

    pub(crate) fn async_cancel(&self, user_data: u64) -> io::Result<()> {
        let sqe = io_uring::opcode::AsyncCancel::new(user_data).build();
        self.submit_and_forget(sqe)
    }

    #[inline]
    fn dur_to_timespec(d: Duration) -> Timespec {
        Timespec::new()
            .sec(d.as_secs() as _)
            .nsec(d.subsec_nanos() as _)
    }
}

#[cfg(all(test, not(loom)))]
mod tests {
    use std::{
        cell::RefCell,
        collections::BTreeSet,
        io::Write,
        os::{fd::AsRawFd, unix::net::UnixStream},
        rc::Rc,
        time::{Duration, Instant},
    };

    use io_uring::{IoUring, opcode, types::Fd};
    use test_case::test_case;

    use super::SharedRing;

    const LIMIT: Duration = Duration::from_secs(3);

    #[derive(Clone, Copy, Debug)]
    enum Mode {
        Plain,
        Coop,
        Defer,
        SqPoll,
    }

    fn ring(mode: Mode) -> SharedRing {
        let mut builder = IoUring::builder();
        builder.setup_cqsize(8);
        match mode {
            Mode::Plain => {}
            Mode::Coop => {
                builder.setup_coop_taskrun().setup_taskrun_flag();
            }
            Mode::Defer => {
                builder
                    .setup_defer_taskrun()
                    .setup_single_issuer()
                    .setup_taskrun_flag();
            }
            Mode::SqPoll => {
                builder.setup_sqpoll(1_000);
            }
        }
        SharedRing::new(Rc::new(RefCell::new(
            builder
                .build(8)
                .expect("create test ring (Linux >= 6.1, SQPOLL permitted)"),
        )))
    }

    fn until(mut condition: impl FnMut() -> bool) {
        let deadline = Instant::now() + LIMIT;
        while !condition() {
            assert!(
                Instant::now() < deadline,
                "kernel state/completion did not arrive"
            );
            // No sleep/yield syscall: COOP task work must not be serviced accidentally.
            std::hint::spin_loop();
        }
    }

    fn drain(ring: &SharedRing, seen: &mut BTreeSet<u64>) {
        while let Some(cqe) = ring.next() {
            assert!(cqe.result() >= 0, "failed operation: {cqe:?}");
            assert!(seen.insert(cqe.user_data()), "duplicate CQE: {cqe:?}");
        }
    }

    #[test_case(false, 0; "empty_sq_nonblocking")]
    #[test_case(true, 0; "pending_sqe_nonblocking")]
    #[test_case(false, 1; "waiting_path")]
    fn deferred_task_work_is_processed(stage_nop: bool, min_complete: u32) {
        let (socket, mut peer) = UnixStream::pair().unwrap();
        let ring = ring(Mode::Defer);
        // PollAdd holds no userspace buffer nad sockets outlive the ring, even on panic.
        ring.submit(
            opcode::PollAdd::new(Fd(socket.as_raw_fd()), libc::POLLIN as _)
                .build()
                .user_data(1),
        )
        .unwrap();
        ring.wait_event(0, None).unwrap();
        assert!(ring.0.borrow_mut().submission().is_empty());
        assert!(ring.next().is_none());

        peer.write_all(b"x").unwrap();
        until(|| ring.0.borrow_mut().submission().taskrun());
        assert!(
            ring.next().is_none(),
            "CQ must still be empty before GETEVENTS"
        );

        if stage_nop {
            ring.submit(opcode::Nop::new().build().user_data(2))
                .unwrap();
        }
        assert!(ring.wait_event(min_complete, Some(LIMIT)).unwrap());
        let mut seen = BTreeSet::new();
        while let Some(cqe) = ring.next() {
            assert!(cqe.result() >= 0, "failed operation: {cqe:?}");
            if cqe.user_data() == 1 {
                assert_ne!(cqe.result() & i32::from(libc::POLLIN), 0);
            } else {
                assert!(stage_nop, "unexpected completion: {cqe:?}");
                assert_eq!((cqe.user_data(), cqe.result()), (2, 0));
            }
            assert!(seen.insert(cqe.user_data()));
        }
        assert!(
            seen.contains(&1),
            "GETEVENTS must publish the deferred completion"
        );
        if stage_nop {
            until(|| {
                ring.wait_event(0, None).unwrap();
                drain(&ring, &mut seen);
                seen.len() == 2
            });
        }
        assert_eq!(
            seen,
            if stage_nop {
                BTreeSet::from([1, 2])
            } else {
                BTreeSet::from([1])
            }
        );
        assert!(ring.0.borrow_mut().submission().is_empty());
        assert!(!ring.0.borrow_mut().submission().taskrun());
    }

    #[test_case(Mode::Plain; "plain")]
    #[test_case(Mode::SqPoll; "sqpoll")]
    fn overflow_is_flushed_without_new_submissions(mode: Mode) {
        let ring = ring(mode);
        assert!(ring.0.borrow().params().is_feature_nodrop());
        let capacity = ring.0.borrow_mut().completion().capacity();
        // Fill CQ, then overflow it, without reading a single completion.
        for batch in 0..2 {
            for offset in 0..capacity {
                ring.submit(
                    opcode::Nop::new()
                        .build()
                        .user_data((batch * capacity + offset) as u64),
                )
                .unwrap();
            }
            ring.wait_event(0, None).unwrap();
            until(|| ring.0.borrow_mut().submission().is_empty());
            if batch == 0 {
                until(|| ring.0.borrow_mut().completion().len() == capacity);
            }
        }
        until(|| ring.0.borrow_mut().submission().cq_overflow());
        assert_eq!(ring.0.borrow_mut().completion().len(), capacity);

        // A full CQ can cause EBUSY. It must still be legal to drain CQ afterwards.
        assert!(
            ring.wait_event(0, None)
                .expect("overflow must not be fatal")
        );
        let mut seen = BTreeSet::new();
        drain(&ring, &mut seen);
        until(|| {
            assert!(ring.0.borrow_mut().submission().is_empty());
            ring.wait_event(0, None).unwrap();
            drain(&ring, &mut seen);
            seen.len() == 2 * capacity
        });
        assert_eq!(seen, (0..(2 * capacity) as u64).collect());
        assert!(!ring.0.borrow_mut().submission().cq_overflow());
        assert_eq!(ring.0.borrow_mut().completion().overflow(), 0, "lost CQEs");
    }

    #[test_case(Mode::Plain; "plain")]
    #[test_case(Mode::Coop; "coop")]
    #[test_case(Mode::Defer; "defer")]
    #[test_case(Mode::SqPoll; "sqpoll")]
    fn normal_submission_completion_and_timeout(mode: Mode) {
        let ring = ring(mode);
        if matches!(mode, Mode::SqPoll) {
            // A newly created SQPOLL thread may start asleep until its first submission.
            ring.submit(opcode::Nop::new().build().user_data(0))
                .unwrap();
            assert!(ring.wait_event(1, Some(LIMIT)).unwrap());
            assert_eq!(ring.next().unwrap().user_data(), 0);
        }
        // No I/O: polling must return. Waiting on an empty ring must time out.
        assert!(ring.wait_event(0, None).unwrap());
        if matches!(mode, Mode::SqPoll) {
            assert!(
                !ring.0.borrow_mut().submission().need_wakeup(),
                "SQPOLL must be awake for this regression"
            );
        }
        let timeout = Duration::from_millis(20);
        let start = Instant::now();
        assert!(!ring.wait_event(1, Some(timeout)).unwrap());
        assert!(start.elapsed() >= timeout);

        ring.submit(opcode::Nop::new().build().user_data(42))
            .unwrap();
        assert!(ring.wait_event(1, Some(LIMIT)).unwrap());
        // Existing CQE, no new SQEs: the nonblocking path must leave it available.
        assert!(ring.wait_event(0, None).unwrap());
        let cqe = ring.next().unwrap();
        assert_eq!((cqe.user_data(), cqe.result()), (42, 0));
        assert!(ring.next().is_none());
    }

    #[test]
    fn sleeping_sqpoll_is_woken_for_submission() {
        let ring = ring(Mode::SqPoll);
        until(|| ring.0.borrow_mut().submission().need_wakeup());
        ring.submit(opcode::Nop::new().build().user_data(7))
            .unwrap();
        ring.wait_event(0, None).unwrap();
        let mut seen = BTreeSet::new();
        until(|| {
            // Only peek here: the one wait_event above must have woken SQPOLL.
            drain(&ring, &mut seen);
            seen.contains(&7)
        });
    }
}
