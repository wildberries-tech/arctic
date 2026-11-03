use std::net::SocketAddr;

use crate::Result;
use crate::io::SharedFd;
use crate::io::socket::Socket;
use crate::op::{Op, poll_add::PollAdd};

pub trait Device: Unpin {
    fn fd(&self) -> &SharedFd;

    fn wants_read(&self) -> Op<PollAdd> {
        Op::poll_add(self.fd(), libc::EPOLLIN as u32)
    }

    fn wants_write(&self) -> Op<PollAdd> {
        Op::poll_add(self.fd(), libc::EPOLLOUT as u32)
    }
}

pub trait SocketDevice: Device {
    fn as_socket(&self) -> &Socket;

    fn local_addr(&self) -> Result<SocketAddr> {
        self.as_socket().local_addr()
    }
}
