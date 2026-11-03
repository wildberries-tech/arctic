use std::ffi::CString;

use std::os::fd::AsRawFd;

use error_stack::{Report, ResultExt};
use io_uring::squeue::Entry as Sqe;
use io_uring::types::Fd;

use crate::io::SharedFd;
use crate::op::{CqeResult, Op, Operation};
use crate::{Error, Result};

pub struct RenameAt {
    old_dfd: Fd,
    old_path: CString,
    new_dfd: Fd,
    new_path: CString,
    flags: u32,
}

impl Operation for RenameAt {
    type Output = Result<()>;

    fn sqe(&mut self) -> Sqe {
        io_uring::opcode::RenameAt::new(
            self.old_dfd,
            self.old_path.as_ptr(),
            self.new_dfd,
            self.new_path.as_ptr(),
        )
        .flags(self.flags)
        .build()
    }

    fn complete(self, c: CqeResult) -> Self::Output {
        let (result, _) = c.into_parts();
        result.map_err(Error::from).attach("RenameAt")?;
        Ok(())
    }

    fn error(self, e: Report<Error>) -> Self::Output {
        Err(e)
    }
}

impl Op<RenameAt> {
    pub fn rename_at(
        old_dir: &SharedFd,
        old_path: &str,
        new_dir: &SharedFd,
        new_path: &str,
        flags: u32,
    ) -> Result<Self> {
        Ok(Op::submit(RenameAt {
            old_dfd: Fd(old_dir.as_raw_fd()),
            old_path: CString::new(old_path)
                .change_context(Error::CString)
                .attach("Old path")?,
            new_dfd: Fd(new_dir.as_raw_fd()),
            new_path: CString::new(new_path)
                .change_context(Error::CString)
                .attach("New path")?,
            flags,
        }))
    }
}
