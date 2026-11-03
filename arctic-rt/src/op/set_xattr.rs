use std::ffi::CString;

use error_stack::{Report, ResultExt};
use io_uring::squeue::Entry as Sqe;

use crate::op::{CqeResult, Op, Operation};
use crate::{Error, Result};

pub struct SetXattr {
    name: *const libc::c_char,
    value: *const libc::c_void,
    path: CString,
    len: u32,
    flags: i32,
}

unsafe impl Send for SetXattr {}
unsafe impl Sync for SetXattr {}

impl Operation for SetXattr {
    type Output = Result<usize>;

    fn sqe(&mut self) -> Sqe {
        io_uring::opcode::SetXattr::new(self.name, self.value, self.path.as_ptr(), self.len)
            .flags(self.flags)
            .build()
    }

    fn complete(self, c: CqeResult) -> Self::Output {
        let (result, _) = c.into_parts();
        result.map_err(Error::from).attach("SetXattr")
    }

    fn error(self, e: Report<Error>) -> Self::Output {
        Err(e)
    }
}

impl Op<SetXattr> {
    pub fn set_xattr(
        path: &str,
        name: *const libc::c_char,
        value: *const libc::c_void,
        len: u32,
        flags: i32,
    ) -> Result<Self> {
        let c_path = CString::new(path)
            .change_context(Error::CString)
            .attach("Path")?;

        Ok(Op::submit(SetXattr {
            name,
            value,
            path: c_path,
            len,
            flags,
        }))
    }
}
