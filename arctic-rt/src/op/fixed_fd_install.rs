use error_stack::{Report, ResultExt};
use io_uring::squeue::Entry as Sqe;
use io_uring::types::Fixed;

use crate::op::{CqeResult, Op, Operation};
use crate::{Error, Result};

pub struct FixedFdInstall {
    fd: Fixed,
    file_flags: u32,
}

impl Operation for FixedFdInstall {
    type Output = Result<()>;

    fn sqe(&mut self) -> Sqe {
        io_uring::opcode::FixedFdInstall::new(self.fd, self.file_flags).build()
    }

    fn complete(self, c: CqeResult) -> Self::Output {
        let (result, _) = c.into_parts();
        result.map_err(Error::from).attach("FixedFdInstall")?;
        Ok(())
    }

    fn error(self, e: Report<Error>) -> Self::Output {
        Err(e)
    }
}

impl Op<FixedFdInstall> {
    pub fn fixed_fd_install(fd: Fixed, file_flags: u32) -> Self {
        Op::submit(FixedFdInstall { fd, file_flags })
    }
}
