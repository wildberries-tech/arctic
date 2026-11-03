use std::ffi::CString;
use std::os::fd::AsRawFd;

use error_stack::{Report, ResultExt};
use io_uring::squeue::Entry as Sqe;
use io_uring::types::Fd;

use crate::io::SharedFd;
use crate::op::{CqeResult, Op, Operation};
use crate::{Error, Result};

pub struct SymlinkAt {
    target: CString,
    new_dfd: Fd,
    new_path: CString,
}

impl Operation for SymlinkAt {
    type Output = Result<()>;

    fn sqe(&mut self) -> Sqe {
        io_uring::opcode::SymlinkAt::new(self.new_dfd, self.target.as_ptr(), self.new_path.as_ptr())
            .build()
    }

    fn complete(self, c: CqeResult) -> Self::Output {
        let (result, _) = c.into_parts();
        result.map_err(Error::from).attach("SymlinkAt")?;
        Ok(())
    }

    fn error(self, e: Report<Error>) -> Self::Output {
        Err(e)
    }
}

impl Op<SymlinkAt> {
    pub fn symlink_at(target: &str, new_dir: &SharedFd, new_path: &str) -> Result<Self> {
        Ok(Op::submit(SymlinkAt {
            target: CString::new(target)
                .change_context(Error::CString)
                .attach("Target")?,
            new_dfd: Fd(new_dir.as_raw_fd()),
            new_path: CString::new(new_path)
                .change_context(Error::CString)
                .attach("New path")?,
        }))
    }
}
