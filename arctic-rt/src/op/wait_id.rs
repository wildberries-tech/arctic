use std::mem::MaybeUninit;

use error_stack::{Report, ResultExt};
use io_uring::squeue::Entry as Sqe;

use crate::op::{CqeResult, Op, Operation};
use crate::{Error, Result};

pub(crate) struct WaitId {
    idtype: u32,
    id: u64,
    options: i32,
    flags: u32,
    infop: MaybeUninit<libc::siginfo_t>,
}

impl Operation for WaitId {
    // Return the siginfo_t supplied by the kernel after checking the CQE for errors.
    type Output = Result<libc::siginfo_t>;

    fn sqe(&mut self) -> Sqe {
        let ptr = self.infop.as_mut_ptr();

        io_uring::opcode::WaitId::new(self.idtype as _, self.id as _, self.options as _)
            .flags(self.flags)
            .infop(ptr)
            .build()
    }

    fn complete(self, c: CqeResult) -> Self::Output {
        let (result, _) = c.into_parts();
        result.map_err(Error::from).attach("WaitId")?;
        // TODO: Use initialized, stable output storage before assume_init. A successful
        // status alone, especially with WNOHANG, does not establish valid output,
        // inline infop also moves after sqe is built.
        let info = unsafe { self.infop.assume_init() };
        Ok(info)
    }

    fn error(self, e: Report<Error>) -> Self::Output {
        Err(e)
    }
}

impl Op<WaitId> {
    pub(crate) fn wait_id(idtype: u32, id: u64, options: i32, flags: u32) -> Self {
        Op::submit(WaitId {
            idtype,
            id,
            options,
            flags,
            infop: MaybeUninit::uninit(),
        })
    }
}
