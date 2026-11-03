use error_stack::{Report, ResultExt};
use io_uring::squeue::Entry as Sqe;

use crate::op::{CqeResult, Op, Operation};
use crate::{Error, Result};

pub struct FilesUpdate {
    fds: Vec<i32>,
    offset: i32,
}

impl Operation for FilesUpdate {
    type Output = Result<()>;

    fn sqe(&mut self) -> Sqe {
        io_uring::opcode::FilesUpdate::new(self.fds.as_ptr(), self.fds.len() as u32)
            .offset(self.offset)
            .build()
    }

    fn complete(self, c: CqeResult) -> Self::Output {
        let (result, _) = c.into_parts();
        result.map_err(Error::from).attach("FilesUpdate")?;
        Ok(())
    }

    fn error(self, e: Report<Error>) -> Self::Output {
        Err(e)
    }
}

impl Op<FilesUpdate> {
    pub fn files_update(fds: impl Into<Vec<i32>>, offset: i32) -> Self {
        Op::submit(FilesUpdate {
            fds: fds.into(),
            offset,
        })
    }
}
