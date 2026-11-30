use std::ffi::CString;
use std::io;
use std::os::fd::AsRawFd;

use io_uring::squeue::Entry as Sqe;
use io_uring::types::{self, Fd};

use crate::io::SharedFd;
use crate::op::{CqeResult, Op, Operation};

pub struct Statx {
    dirfd: Fd,
    pathname: CString,
    statxbuf: *mut types::statx,
    flags: i32,
    mask: u32,
}

impl Operation for Statx {
    type Output = io::Result<()>;

    fn sqe(&mut self) -> Sqe {
        io_uring::opcode::Statx::new(self.dirfd, self.pathname.as_ptr(), self.statxbuf)
            .flags(self.flags)
            .mask(self.mask)
            .build()
    }

    fn complete(self, c: CqeResult) -> Self::Output {
        let (result, _) = c.into_parts();
        result?;
        Ok(())
    }

    fn error(self, e: io::Error) -> Self::Output {
        Err(e)
    }
}

impl Op<Statx> {
    pub fn statx(
        dirfd: &SharedFd,
        pathname: &str,
        statxbuf: *mut types::statx,
        flags: i32,
        mask: u32,
    ) -> io::Result<Self> {
        let cpath = CString::new(pathname)
            .map_err(|error| io::Error::new(io::ErrorKind::InvalidInput, error))?;

        Ok(Op::submit(Statx {
            dirfd: Fd(dirfd.as_raw_fd()),
            pathname: cpath,
            statxbuf,
            flags,
            mask,
        }))
    }
}
