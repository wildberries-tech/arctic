use std::ffi::CString;

use error_stack::{Report, ResultExt};
use io_uring::squeue::Entry as Sqe;

use crate::op::{CqeResult, Op, Operation};
use crate::{Error, Result};

pub struct GetXattr {
    name: *const libc::c_char,
    value: *mut libc::c_void,
    path: CString,
    size: u32,
}

unsafe impl Send for GetXattr {}
unsafe impl Sync for GetXattr {}

impl Operation for GetXattr {
    type Output = Result<usize>;

    fn sqe(&mut self) -> Sqe {
        io_uring::opcode::GetXattr::new(self.name, self.value, self.path.as_ptr(), self.size)
            .build()
    }

    fn complete(self, c: CqeResult) -> Self::Output {
        let (result, _) = c.into_parts();
        result.map_err(Error::from).attach("GetXattr")
    }

    fn error(self, e: Report<Error>) -> Self::Output {
        Err(e)
    }
}

impl Op<GetXattr> {
    pub fn get_xattr(
        path: &str,
        name: *const libc::c_char,
        value: *mut libc::c_void,
        size: u32,
    ) -> Result<Self> {
        let c_path = CString::new(path)
            .change_context(Error::CString)
            .attach("Path")?;

        Ok(Op::submit(GetXattr {
            name,
            value,
            path: c_path,
            size,
        }))
    }
}
