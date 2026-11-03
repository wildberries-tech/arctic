use std::os::fd::AsRawFd;

use error_stack::{Report, ResultExt};
use io_uring::{squeue::Entry as Sqe, types};

use crate::io::SharedFd;
use crate::op::{CqeResult, Op, Operation};
use crate::{Error, Result};

pub(crate) struct EpollWait {
    epfd: SharedFd,
    events: Vec<types::epoll_event>,
    flags: u32,
}

impl Operation for EpollWait {
    type Output = Result<(usize, Vec<types::epoll_event>)>;

    fn sqe(&mut self) -> Sqe {
        io_uring::opcode::EpollWait::new(
            types::Fd(self.epfd.as_raw_fd()),
            self.events.as_mut_ptr(),
            self.events.len() as u32,
        )
        .flags(self.flags)
        .build()
    }

    fn complete(self, c: CqeResult) -> Self::Output {
        let (result, _) = c.into_parts();
        let n = result.map_err(Error::from).attach("EpollWait")?;
        Ok((n, self.events))
    }

    fn error(self, e: Report<Error>) -> Self::Output {
        Err(e)
    }
}

impl Op<EpollWait> {
    pub(crate) fn epoll_wait(epfd: &SharedFd, capacity: usize, flags: u32) -> Self {
        let mut events = Vec::with_capacity(capacity);
        // TODO: Initialize entries before set_len and truncate to the CQE event count.
        // The current length is the requested capacity, even before the kernel writes
        // any events. After success only the returned event count is initialized.
        unsafe {
            events.set_len(capacity);
        }
        Op::submit(EpollWait {
            epfd: epfd.clone(),
            events,
            flags,
        })
    }
}
