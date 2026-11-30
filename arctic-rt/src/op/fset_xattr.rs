use std::io;
use std::os::fd::AsRawFd;

use io_uring::{squeue::Entry as Sqe, types::Fd};

use crate::io::SharedFd;
use crate::op::{CqeResult, Op, Operation};

pub struct FSetXattr {
    fd: SharedFd,
    name: *const libc::c_char,
    value: *const libc::c_void,
    len: u32,
    flags: i32,
}

unsafe impl Send for FSetXattr {}
unsafe impl Sync for FSetXattr {}

impl Operation for FSetXattr {
    type Output = io::Result<usize>;

    fn sqe(&mut self) -> Sqe {
        io_uring::opcode::FSetXattr::new(Fd(self.fd.as_raw_fd()), self.name, self.value, self.len)
            .flags(self.flags)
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

impl Op<FSetXattr> {
    pub fn fset_xattr(
        fd: &SharedFd,
        name: *const libc::c_char,
        value: *const libc::c_void,
        len: u32,
        flags: i32,
    ) -> Self {
        Op::submit(FSetXattr {
            fd: fd.clone(),
            name,
            value,
            len,
            flags,
        })
    }
}
