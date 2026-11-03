use std::net::SocketAddr;
use std::os::fd::AsRawFd;

use error_stack::{Report, ResultExt};
use io_uring::opcode;
use io_uring::squeue::Entry as Sqe;
use io_uring::types::Fd;
use socket2::SockAddr;

use crate::io::SharedFd;
use crate::op::{CqeResult, Op, Operation};
use crate::{Error, Result};

pub struct Connect {
    fd: SharedFd,
    addr: Box<SockAddr>,
}

impl Operation for Connect {
    type Output = Result<()>;

    fn sqe(&mut self) -> Sqe {
        let ptr = self.addr.as_ptr() as *const libc::sockaddr;
        opcode::Connect::new(Fd(self.fd.as_raw_fd()), ptr, self.addr.len()).build()
    }

    fn complete(self, cqe: CqeResult) -> Self::Output {
        let (result, _) = cqe.into_parts();
        let _ = result.map_err(Error::from).attach("Connect")?;
        Ok(())
    }

    fn error(self, err: Report<Error>) -> Self::Output {
        Err(err)
    }
}

impl Op<Connect> {
    pub fn connect(fd: &SharedFd, addr: SocketAddr) -> Self {
        Op::submit(Connect {
            fd: fd.clone(),
            addr: Box::new(addr.into()),
        })
    }
}
