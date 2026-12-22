//! File and socket I/O on an Arctic runtime.
//!
//! Run asynchronous operations inside [`crate::block_on`] or a spawned task.
//! Start with the module that matches your transport:
//!
//! - [`mod@file`] reads and writes a file at explicit byte offsets.
//! - [`tcp`] and [`unix_socket`] echo a byte stream until the peer closes it.
//! - [`udp`] echoes a datagram between two local sockets.
//! - [`socket`] configures a socket before binding it.
//! - [`iovec`] and [`msg`] assemble a message from multiple buffers.
//!
//! # Descriptors and operations
//!
//! Import [`traits::Device`] to pass `device.fd()` to operations such as
//! [`Op::read`](crate::op::Op::read) and [`Op::send`](crate::op::Op::send).
//! [`SharedFd`] keeps the descriptor alive while an operation is in flight.
//! Cloning it shares ownership of the same descriptor rather than opening a
//! new file or connection. Usually you can await the operation directly
//! without waiting for readiness first.
//!
//! # Owned buffers and completion results
//!
//! Pass buffers by value so the kernel can access their memory until the
//! operation completes. For a read into a `Vec<u8>`, use `vec![0; size]`.
//! `Vec::with_capacity(size)` alone has zero initialized bytes.
//!
//! A typical call looks like `let (result, buffer) = Op::recv(fd, buffer, 0).await?`.
//! The first `?` handles errors from driving the operation. Once it completes,
//! you get the buffer back even if the I/O itself failed. Use `let n = result?`
//! to check the I/O result before working with the bytes.
//!
//! Stream reads and writes can be short. Use [`SliceTrait`](crate::buffer::SliceTrait)
//! to pass just the received bytes or the unwritten suffix to the next operation
//! without copying. Call `into_inner()` on the slice to reuse the original buffer.

pub mod file;
pub mod iovec;
pub mod msg;
pub mod socket;
pub mod tcp;
pub mod traits;
pub mod udp;
pub mod unix_socket;

pub use self::file::File;
pub use self::tcp::{TcpListener, TcpStream};
pub use self::udp::{SendDatagram, Transmit, UdpSocket};

use std::fmt;
use std::os::fd::{AsFd, AsRawFd, BorrowedFd, OwnedFd, RawFd};
use std::sync::Arc;

#[derive(Clone, Debug)]
pub struct SharedFd {
    /// Shared descriptor ownership, including eventfd wakeups across threads.
    fd: Arc<OwnedFd>,
}

impl fmt::Display for SharedFd {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "{}", self.fd.as_raw_fd())
    }
}

impl From<OwnedFd> for SharedFd {
    fn from(value: OwnedFd) -> Self {
        Self {
            fd: Arc::new(value),
        }
    }
}

impl AsFd for SharedFd {
    fn as_fd(&self) -> BorrowedFd<'_> {
        self.fd.as_fd()
    }
}

impl AsRawFd for SharedFd {
    fn as_raw_fd(&self) -> RawFd {
        self.fd.as_raw_fd()
    }
}
