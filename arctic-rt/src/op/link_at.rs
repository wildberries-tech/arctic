use std::ffi::CString;
use std::io;

use std::os::fd::AsRawFd;

use io_uring::squeue::Entry as Sqe;
use io_uring::types::Fd;

use crate::io::SharedFd;
use crate::op::{CqeResult, Op, Operation};

pub struct LinkAt {
    old_dfd: Fd,
    old_path: CString,
    new_dfd: Fd,
    new_path: CString,
    flags: i32,
}

impl Operation for LinkAt {
    type Output = io::Result<()>;

    fn sqe(&mut self) -> Sqe {
        io_uring::opcode::LinkAt::new(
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
        result.map(|_| ())
    }

    fn error(self, e: io::Error) -> Self::Output {
        Err(e)
    }
}

impl Op<LinkAt> {
    pub fn link_at(
        old_dir: &SharedFd,
        old_path: &str,
        new_dir: &SharedFd,
        new_path: &str,
        flags: i32,
    ) -> io::Result<Self> {
        Ok(Op::submit(LinkAt {
            old_dfd: Fd(old_dir.as_raw_fd()),
            old_path: CString::new(old_path)
                .map_err(|error| io::Error::new(io::ErrorKind::InvalidInput, error))?,
            new_dfd: Fd(new_dir.as_raw_fd()),
            new_path: CString::new(new_path)
                .map_err(|error| io::Error::new(io::ErrorKind::InvalidInput, error))?,
            flags,
        }))
    }
}
