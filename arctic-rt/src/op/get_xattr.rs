use std::ffi::CString;
use std::io;

use io_uring::squeue::Entry as Sqe;

use crate::op::{CqeResult, Op, Operation};

pub struct GetXattr {
    name: *const libc::c_char,
    value: *mut libc::c_void,
    path: CString,
    size: u32,
}

unsafe impl Send for GetXattr {}
unsafe impl Sync for GetXattr {}

impl Operation for GetXattr {
    type Output = io::Result<usize>;

    fn sqe(&mut self) -> Sqe {
        io_uring::opcode::GetXattr::new(self.name, self.value, self.path.as_ptr(), self.size)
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

impl Op<GetXattr> {
    pub fn get_xattr(
        path: &str,
        name: *const libc::c_char,
        value: *mut libc::c_void,
        size: u32,
    ) -> io::Result<Self> {
        let c_path = CString::new(path)
            .map_err(|error| io::Error::new(io::ErrorKind::InvalidInput, error))?;

        Ok(Op::submit(GetXattr {
            name,
            value,
            path: c_path,
            size,
        }))
    }
}
