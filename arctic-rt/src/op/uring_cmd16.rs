use std::io;
use std::os::fd::AsRawFd;

use io_uring::{squeue::Entry as Sqe, types};

use crate::io::SharedFd;
use crate::op::{CqeResult, Op, Operation};

pub struct UringCmd16 {
    fd: SharedFd,
    cmd_op: u32,
    cmd: [u8; 16],
    buf_index: Option<u16>,
}

impl Operation for UringCmd16 {
    type Output = io::Result<usize>;

    fn sqe(&mut self) -> Sqe {
        let mut builder =
            io_uring::opcode::UringCmd16::new(types::Fd(self.fd.as_raw_fd()), self.cmd_op);

        builder = builder.buf_index(self.buf_index);
        builder.cmd(self.cmd).build()
    }

    fn complete(self, c: CqeResult) -> Self::Output {
        let (result, _) = c.into_parts();
        result
    }

    fn error(self, e: io::Error) -> Self::Output {
        Err(e)
    }
}

impl Op<UringCmd16> {
    pub fn uring_cmd16(fd: &SharedFd, cmd_op: u32, cmd: [u8; 16], buf_index: Option<u16>) -> Self {
        Op::submit(UringCmd16 {
            fd: fd.clone(),
            cmd_op,
            cmd,
            buf_index,
        })
    }
}
