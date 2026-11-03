use std::ffi::CString;

use std::os::fd::AsRawFd;

use error_stack::{Report, ResultExt};
use io_uring::squeue::Entry as Sqe;
use io_uring::types::Fd;

use crate::io::SharedFd;
use crate::op::{CqeResult, Op, Operation};
use crate::{Error, Result};

pub struct UnlinkAt {
    dfd: Fd,
    path: CString,
    flags: i32,
}

impl Operation for UnlinkAt {
    type Output = Result<()>;

    fn sqe(&mut self) -> Sqe {
        io_uring::opcode::UnlinkAt::new(self.dfd, self.path.as_ptr())
            .flags(self.flags)
            .build()
    }

    fn complete(self, c: CqeResult) -> Self::Output {
        let (result, _) = c.into_parts();
        result.map_err(Error::from).attach("UnlinkAt")?;
        Ok(())
    }

    fn error(self, e: Report<Error>) -> Self::Output {
        Err(e)
    }
}

impl Op<UnlinkAt> {
    pub fn unlink_at(dir: &SharedFd, path: &str, flags: i32) -> Result<Self> {
        Ok(Op::submit(UnlinkAt {
            dfd: Fd(dir.as_raw_fd()),
            path: CString::new(path)
                .change_context(Error::CString)
                .attach("Path")?,
            flags,
        }))
    }
}
