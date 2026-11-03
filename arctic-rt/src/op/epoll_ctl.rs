use std::os::fd::AsRawFd;

use error_stack::{Report, ResultExt};
use io_uring::{squeue::Entry as Sqe, types};

use crate::io::SharedFd;
use crate::op::{CqeResult, Op, Operation};
use crate::{Error, Result};

pub(crate) struct EpollCtl {
    epfd: SharedFd,
    fd: i32,
    op: i32,
    ev: types::epoll_event,
}

impl Operation for EpollCtl {
    type Output = Result<()>;

    fn sqe(&mut self) -> Sqe {
        // TODO: Keep ev at a stable address across moves until the kernel consumes it.
        io_uring::opcode::EpollCtl::new(
            types::Fd(self.epfd.as_raw_fd()),
            types::Fd(self.fd),
            self.op,
            &self.ev as *const _,
        )
        .build()
    }

    fn complete(self, c: CqeResult) -> Self::Output {
        let (result, _) = c.into_parts();
        let _ = result.map_err(Error::from).attach("EpollCtl")?;
        Ok(())
    }

    fn error(self, e: Report<Error>) -> Self::Output {
        Err(e)
    }
}

impl Op<EpollCtl> {
    pub(crate) fn epoll_ctl(epfd: &SharedFd, fd: i32, op: i32, ev: types::epoll_event) -> Self {
        Op::submit(EpollCtl {
            epfd: epfd.clone(),
            fd,
            op,
            ev,
        })
    }
}
