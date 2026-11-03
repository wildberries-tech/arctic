use std::os::fd::AsRawFd;

use error_stack::{Report, ResultExt};
use io_uring::{squeue::Entry as Sqe, types::Fd};

use crate::io::SharedFd;
use crate::op::{CqeResult, Op, Operation};
use crate::{Error, Result};

pub struct FGetXattr {
    fd: SharedFd,
    name: *const libc::c_char,
    value: *mut libc::c_void,
    size: u32,
}

unsafe impl Send for FGetXattr {}
unsafe impl Sync for FGetXattr {}

impl Operation for FGetXattr {
    type Output = Result<usize>;

    fn sqe(&mut self) -> Sqe {
        io_uring::opcode::FGetXattr::new(Fd(self.fd.as_raw_fd()), self.name, self.value, self.size)
            .build()
    }

    fn complete(self, c: CqeResult) -> Self::Output {
        let (result, _) = c.into_parts();
        result.map_err(Error::from).attach("FGetXattr")
    }

    fn error(self, e: Report<Error>) -> Self::Output {
        Err(e)
    }
}

impl Op<FGetXattr> {
    pub fn fget_xattr(
        fd: &SharedFd,
        name: *const libc::c_char,
        value: *mut libc::c_void,
        size: u32,
    ) -> Self {
        Op::submit(FGetXattr {
            fd: fd.clone(),
            name,
            value,
            size,
        })
    }
}
