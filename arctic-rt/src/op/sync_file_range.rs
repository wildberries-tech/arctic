use std::io;
use std::os::fd::AsRawFd;

use io_uring::squeue::Entry as Sqe;
use io_uring::types::Fd;

use crate::io::SharedFd;
use crate::op::{CqeResult, Op, Operation};

pub struct SyncFileRange {
    fd: SharedFd,
    len: u32,
    offset: u64,
    flags: u32,
}

impl Operation for SyncFileRange {
    type Output = io::Result<()>;

    fn sqe(&mut self) -> Sqe {
        io_uring::opcode::SyncFileRange::new(Fd(self.fd.as_raw_fd()), self.len)
            .offset(self.offset)
            .flags(self.flags)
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

impl Op<SyncFileRange> {
    pub fn sync_file_range(fd: &SharedFd, len: u32, offset: u64, flags: u32) -> Self {
        Op::submit(SyncFileRange {
            fd: fd.clone(),
            len,
            offset,
            flags,
        })
    }
}
