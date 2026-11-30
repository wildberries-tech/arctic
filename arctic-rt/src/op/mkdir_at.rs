use std::ffi::CString;
use std::io;

use std::os::fd::AsRawFd;

use io_uring::squeue::Entry as Sqe;
use io_uring::types::Fd;

use crate::io::SharedFd;
use crate::op::{CqeResult, Op, Operation};

pub struct MkDirAt {
    dfd: Fd,
    path: CString,
    mode: libc::mode_t,
}

impl Operation for MkDirAt {
    type Output = io::Result<()>;

    fn sqe(&mut self) -> Sqe {
        io_uring::opcode::MkDirAt::new(self.dfd, self.path.as_ptr())
            .mode(self.mode)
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

impl Op<MkDirAt> {
    pub fn mkdir_at(dir: &SharedFd, path: &str, mode: libc::mode_t) -> io::Result<Self> {
        Ok(Op::submit(MkDirAt {
            dfd: Fd(dir.as_raw_fd()),
            path: CString::new(path)
                .map_err(|error| io::Error::new(io::ErrorKind::InvalidInput, error))?,
            mode,
        }))
    }
}
