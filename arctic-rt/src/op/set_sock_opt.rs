use std::os::fd::AsRawFd;

use error_stack::{Report, ResultExt};
use io_uring::{squeue::Entry as Sqe, types};

use crate::io::SharedFd;
use crate::op::{CqeResult, Op, Operation};
use crate::{Error, Result};

pub struct SetSockOpt {
    fd: SharedFd,
    level: u32,
    optname: u32,
    optval: Box<libc::c_int>,
    optlen: u32,
    flags: u32,
}

unsafe impl Send for SetSockOpt {}
unsafe impl Sync for SetSockOpt {}

impl Operation for SetSockOpt {
    type Output = Result<()>;

    fn sqe(&mut self) -> Sqe {
        io_uring::opcode::SetSockOpt::new(
            types::Fd(self.fd.as_raw_fd()),
            self.level,
            self.optname,
            self.optval.as_ref() as *const _ as *const libc::c_void,
            self.optlen,
        )
        .flags(self.flags)
        .build()
    }

    fn complete(self, c: CqeResult) -> Self::Output {
        let (result, _) = c.into_parts();
        result.map_err(Error::from).attach("SetSockOpt")?;
        Ok(())
    }

    fn error(self, e: Report<Error>) -> Self::Output {
        Err(e)
    }
}

impl Op<SetSockOpt> {
    pub fn set_sock_opt(
        fd: &SharedFd,
        level: u32,
        optname: u32,
        optval: Box<libc::c_int>,
        optlen: u32,
        flags: u32,
    ) -> Self {
        Op::submit(SetSockOpt {
            fd: fd.clone(),
            level,
            optname,
            optval,
            optlen,
            flags,
        })
    }
}
