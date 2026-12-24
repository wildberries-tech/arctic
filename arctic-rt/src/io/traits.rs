//! Common access to file descriptors, readiness events, and IP socket addresses.
//!
//! [`Device::fd`] works with both files and sockets. [`SocketDevice`] also
//! exposes the underlying IP socket and its local address.
//!
//! # Wait for a readiness event
//!
//! Use [`Device::wants_read`] or [`Device::wants_write`] when you need the
//! event mask itself. Readiness does not reserve data or buffer space. For
//! ordinary reads and writes, await the I/O operation directly instead.
//!
//! ```
//! use arctic_rt::Result;
//! use arctic_rt::io::UdpSocket;
//! use arctic_rt::io::traits::Device;
//!
//! fn main() -> Result<()> {
//!     arctic_rt::block_on(async {
//!         let socket = UdpSocket::bind(([127, 0, 0, 1], 0).into()).await?;
//!         let events = socket.wants_write().await??;
//!         assert_ne!(events & libc::EPOLLOUT as u32, 0);
//!         Ok(())
//!     })?
//! }
//! ```

use std::io;
use std::net::SocketAddr;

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

    fn local_addr(&self) -> io::Result<SocketAddr> {
        self.as_socket().local_addr()
    }
}
