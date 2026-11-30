use std::io;
use std::os::fd::AsRawFd;

use io_uring::{squeue::Entry as Sqe, types::Fd};

use crate::io::SharedFd;
use crate::op::{CqeResult, Op, Operation};

pub struct FGetXattr {
    fd: SharedFd,
    name: *const libc::c_char,
    value: *mut libc::c_void,
    size: u32,
}

unsafe impl Send for FGetXattr {}
unsafe impl Sync for FGetXattr {}

impl Operation for FGetXattr {
    type Output = io::Result<usize>;

    fn sqe(&mut self) -> Sqe {
        io_uring::opcode::FGetXattr::new(Fd(self.fd.as_raw_fd()), self.name, self.value, self.size)
            .build()
    }

    fn complete(self, c: CqeResult) -> Self::Output {
        let (result, _) = c.into_parts();
        result
    }

    fn error(self, e: io::Error) -> Self::Output {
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
