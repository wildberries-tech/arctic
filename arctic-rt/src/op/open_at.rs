use std::ffi::CString;

use std::os::fd::{OwnedFd, RawFd};
use std::os::unix::io::FromRawFd;

use error_stack::{Report, ResultExt};
use io_uring::opcode;
use io_uring::squeue::Entry as Sqe;
use io_uring::types::Fd;

use crate::io::SharedFd;
use crate::op::{CqeResult, Op, Operation};
use crate::{Error, Result};

pub struct OpenAt {
    dfd: Fd,
    path: CString,
    flags: libc::c_int,
    mode: libc::mode_t,
}

impl OpenAt {
    pub fn new(dfd: Fd, path: CString, flags: libc::c_int, mode: libc::mode_t) -> Self {
        Self {
            dfd,
            path,
            flags,
            mode,
        }
    }
}

impl Operation for OpenAt {
    type Output = Result<SharedFd>;

    fn sqe(&mut self) -> Sqe {
        opcode::OpenAt::new(self.dfd, self.path.as_c_str().as_ptr())
            .flags(self.flags)
            .mode(self.mode)
            .build()
    }

    fn complete(self, cqe: CqeResult) -> Self::Output {
        let (result, _) = cqe.into_parts();
        result
            .map(|fd| {
                // SAFETY: successful opening returns a valid fd
                SharedFd::from(unsafe { OwnedFd::from_raw_fd(fd as RawFd) })
            })
            .map_err(Error::from)
            .attach("OpenAt")
    }

    fn error(self, err: Report<Error>) -> Self::Output {
        Err(err)
    }
}

impl Op<OpenAt> {
    pub fn open_at(dfd: Fd, path: &str, flags: libc::c_int, mode: libc::mode_t) -> Result<Self> {
        let cstr = CString::new(path)
            .change_context(Error::CString)
            .attach("Path")?;

        Ok(Op::submit(OpenAt::new(dfd, cstr, flags, mode)))
    }
}
