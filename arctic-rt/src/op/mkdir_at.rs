use std::ffi::CString;

use std::os::fd::AsRawFd;

use error_stack::{Report, ResultExt};
use io_uring::squeue::Entry as Sqe;
use io_uring::types::Fd;

use crate::io::SharedFd;
use crate::op::{CqeResult, Op, Operation};
use crate::{Error, Result};

pub struct MkDirAt {
    dfd: Fd,
    path: CString,
    mode: libc::mode_t,
}

impl Operation for MkDirAt {
    type Output = Result<()>;

    fn sqe(&mut self) -> Sqe {
        io_uring::opcode::MkDirAt::new(self.dfd, self.path.as_ptr())
            .mode(self.mode)
            .build()
    }

    fn complete(self, c: CqeResult) -> Self::Output {
        let (result, _) = c.into_parts();
        result.map_err(Error::from).attach("MkDirAt")?;
        Ok(())
    }

    fn error(self, e: Report<Error>) -> Self::Output {
        Err(e)
    }
}

impl Op<MkDirAt> {
    pub fn mkdir_at(dir: &SharedFd, path: &str, mode: libc::mode_t) -> Result<Self> {
        Ok(Op::submit(MkDirAt {
            dfd: Fd(dir.as_raw_fd()),
            path: CString::new(path)
                .change_context(Error::CString)
                .attach("Path")?,
            mode,
        }))
    }
}
