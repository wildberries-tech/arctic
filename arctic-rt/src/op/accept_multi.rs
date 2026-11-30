use std::io;
use std::os::fd::{AsRawFd, FromRawFd, OwnedFd, RawFd};

use io_uring::{squeue::Entry as Sqe, types};

use crate::io::SharedFd;
use crate::op::{CqeResult, Op, Operation};

/// Unfinished multishot accept request represented by a single-result `Op`.
/// This wrapper has no `StreamOperation` implementation. Only the final CQE
/// reaches `complete`, while the default intermediate callback discards earlier CQEs.
/// TODO: Deliver intermediate accepted connections instead of discarding their descriptors.
/// Fixed-file allocation also needs a registered-slot handle, not `OwnedFd`.
pub(crate) struct AcceptMulti {
    fd: SharedFd,
    allocate_file_index: bool,
    flags: i32,
}

impl Operation for AcceptMulti {
    // Return the descriptor and flags from the final completion.
    type Output = io::Result<(SharedFd, u32)>;

    fn sqe(&mut self) -> Sqe {
        io_uring::opcode::AcceptMulti::new(types::Fd(self.fd.as_raw_fd()))
            .allocate_file_index(self.allocate_file_index)
            .flags(self.flags)
            .build()
    }

    fn complete(self, c: CqeResult) -> Self::Output {
        let (res, flags) = c.into_parts();
        let fd = res? as RawFd;
        let owned = unsafe { OwnedFd::from_raw_fd(fd) };
        Ok((SharedFd::from(owned), flags))
    }

    fn error(self, err: io::Error) -> Self::Output {
        Err(err)
    }
}

impl Op<AcceptMulti> {
    pub(crate) fn accept_multi(fd: &SharedFd, allocate_file_index: bool, flags: i32) -> Self {
        Op::submit(AcceptMulti {
            fd: fd.clone(),
            allocate_file_index,
            flags,
        })
    }
}
