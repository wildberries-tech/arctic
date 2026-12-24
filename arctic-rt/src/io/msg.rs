//! Socket messages with owned buffers, an optional peer address, and ancillary data.
//!
//! # Send two buffers as one UDP datagram
//!
//! Set the destination on the message instead of connecting the sender.
//! [`UdpSocket::send_msg`](crate::io::UdpSocket::send_msg) returns the message
//! so you can recover both buffers after the send.
//!
//! ```
//! use arctic_rt::Result;
//! use arctic_rt::io::UdpSocket;
//! use arctic_rt::io::msg::MsgHdr;
//!
//! fn main() -> Result<()> {
//!     arctic_rt::block_on(async {
//!         let addr = ([127, 0, 0, 1], 0).into();
//!         let sender = UdpSocket::bind(addr).await?;
//!         let receiver = UdpSocket::bind(addr).await?;
//!
//!         let mut message = MsgHdr::new();
//!         message.set_addr(Some(receiver.local_addr()?));
//!         message.add_buffer(b"id: ".to_vec());
//!         message.add_buffer(b"123".to_vec());
//!
//!         let (sent, mut message) = sender.send_msg(message, 0, 0).await?;
//!         assert_eq!(sent?, 7);
//!         assert_eq!(message.take_buffers().len(), 3);
//!
//!         let (received, bytes) = receiver.recv(vec![0; 7]).await?;
//!         assert_eq!(received?, 7);
//!         assert_eq!(bytes, b"id: 123");
//!         Ok(())
//!     })?
//! }
//! ```

use std::{net::SocketAddr, pin::Pin, ptr};

use socket2::{SockAddr, SockAddrStorage};

use crate::{buffer::BufferView, io::iovec::IOVecs};

#[derive(Debug)]
pub struct MsgHdr<T> {
    inner: Pin<Box<Inner<T>>>,
}

#[derive(Debug)]
struct Inner<T> {
    /// Optional socket address for the message.
    addr: Option<SockAddr>,

    /// Ancillary data storage, empty when no control messages are needed.
    control: Vec<usize>,

    /// Number of control bytes populated for an outgoing message.
    control_used: usize,

    iovecs: IOVecs<T>,

    msghdr: libc::msghdr,
}

impl<T: BufferView> Default for MsgHdr<T> {
    fn default() -> Self {
        Self::new()
    }
}

impl<T: BufferView> MsgHdr<T> {
    pub fn new() -> Self {
        let inner = Box::pin(Inner {
            addr: None,
            control: vec![],
            control_used: 0,
            iovecs: IOVecs::with_capacity(8),
            msghdr: unsafe { std::mem::zeroed() },
        });

        Self { inner }
    }

    pub fn flags(&self) -> u32 {
        self.inner.msghdr.msg_flags as u32
    }

    pub fn take_iovecs(&mut self) -> IOVecs<T> {
        let iovecs = std::mem::take(&mut self.inner.iovecs);
        self.inner.msghdr.msg_iov = self.inner.iovecs.as_mut_ptr();
        self.inner.msghdr.msg_iovlen = self.inner.iovecs.len();
        iovecs
    }

    pub fn set_iovecs(&mut self, iovecs: IOVecs<T>) {
        self.inner.iovecs = iovecs;
        self.inner.msghdr.msg_iov = self.inner.iovecs.as_mut_ptr();
        self.inner.msghdr.msg_iovlen = self.inner.iovecs.len();
    }

    pub fn len(&self) -> usize {
        self.inner.iovecs.len()
    }

    pub fn is_empty(&self) -> bool {
        self.inner.iovecs.len() == 0
    }

    pub fn set_buffers(&mut self, buffers: Vec<T>) {
        self.inner.iovecs.set_buffers(buffers);
        self.inner.msghdr.msg_iov = self.inner.iovecs.as_mut_ptr();
        self.inner.msghdr.msg_iovlen = self.inner.iovecs.len();
    }

    pub fn take_buffers(&mut self) -> Vec<T> {
        let buffers = self.inner.iovecs.take_buffers();
        self.inner.msghdr.msg_iov = self.inner.iovecs.as_mut_ptr();
        self.inner.msghdr.msg_iovlen = self.inner.iovecs.len();
        buffers
    }

    pub fn add_buffer(&mut self, buffer: T) {
        self.inner.iovecs.add_buffer(buffer);
        self.inner.msghdr.msg_iov = self.inner.iovecs.as_mut_ptr();
        self.inner.msghdr.msg_iovlen = self.inner.iovecs.len();
    }

    pub fn pop_buffer(&mut self) -> Option<T> {
        let pop = self.inner.iovecs.pop_buffer();
        self.inner.msghdr.msg_iov = self.inner.iovecs.as_mut_ptr();
        self.inner.msghdr.msg_iovlen = self.inner.iovecs.len();
        pop
    }

    pub fn set_control(&mut self, byte_capacity: usize) {
        let word_size = size_of::<usize>();
        let words = byte_capacity.div_ceil(word_size);

        self.inner.control.resize(words, 0);
        self.reset_control();
    }

    pub fn reset_control(&mut self) {
        let word_size = size_of::<usize>();
        self.inner.control_used = 0;

        if self.inner.control.is_empty() {
            self.inner.msghdr.msg_control = std::ptr::null_mut();
            self.inner.msghdr.msg_controllen = 0;
        } else {
            self.inner.msghdr.msg_control = self.inner.control.as_mut_ptr() as *mut libc::c_void;
            self.inner.msghdr.msg_controllen = self.inner.control.len() * word_size;
        }
    }

    pub fn push_cmsg<C: Copy>(&mut self, level: i32, kind: i32, value: C) {
        let data_len = size_of::<C>() as libc::c_uint;
        // SAFETY: These macros only calculate lengths from the supplied payload size.
        let (space, cmsg_len) = unsafe {
            (
                libc::CMSG_SPACE(data_len) as usize,
                libc::CMSG_LEN(data_len) as usize,
            )
        };

        let used = self.inner.control_used;
        let new_used = used
            .checked_add(space)
            .expect("control buffer length overflow");

        let word_size = size_of::<usize>();
        self.inner.control.resize(new_used.div_ceil(word_size), 0);

        let control = self.inner.control.as_mut_ptr().cast::<u8>();
        // SAFETY: `control` comes from `Vec<usize>`, which provides the alignment required by
        // `cmsghdr`, and every preceding entry occupies a `CMSG_SPACE`-aligned region. The resize
        // above allocates at least `new_used` bytes, so the header, padding, and `C` payload fit in
        // the allocation. The payload is written unaligned and `C: Copy` can be copied bytewise.
        unsafe {
            let cmsg = control.add(used).cast::<libc::cmsghdr>();

            // Zero the header and alignment padding before copying the payload.
            ptr::write_bytes(control.add(used), 0, space);

            (*cmsg).cmsg_len = cmsg_len as libc::size_t;
            (*cmsg).cmsg_level = level;
            (*cmsg).cmsg_type = kind;

            ptr::write_unaligned(libc::CMSG_DATA(cmsg).cast::<C>(), value);
        }

        self.inner.msghdr.msg_control = control.cast();
        self.inner.msghdr.msg_controllen = new_used;
        self.inner.control_used = new_used;
    }

    pub fn control_len(&self) -> usize {
        self.inner.msghdr.msg_controllen
    }

    pub fn prepare_recv_addr(&mut self) {
        let placeholder = SocketAddr::V6(std::net::SocketAddrV6::new(
            std::net::Ipv6Addr::UNSPECIFIED,
            0,
            0,
            0,
        ));

        self.inner.addr = Some(SockAddr::from(placeholder));

        let addr = self
            .inner
            .addr
            .as_ref()
            .expect("received address was initialized above");

        self.inner.msghdr.msg_name = addr.as_ptr() as *mut libc::c_void;
        self.inner.msghdr.msg_namelen = size_of::<SockAddrStorage>() as libc::socklen_t;
        self.inner.msghdr.msg_flags = 0;
    }

    pub fn recv_addr(&mut self) -> Option<SocketAddr> {
        let len = self.inner.msghdr.msg_namelen as usize;

        if len == 0 || len > size_of::<SockAddrStorage>() {
            return None;
        }

        let addr = self.inner.addr.as_mut()?;

        // SAFETY: The returned length is bounded by SockAddrStorage above. The
        // stored address starts fully initialized, and recvmsg may overwrite it.
        unsafe {
            addr.set_length(len as libc::socklen_t);
        }

        addr.as_socket()
    }

    /// Reads a control message payload as `C`.
    ///
    /// # Safety
    ///
    /// `msg_control` must reference readable storage for `msg_controllen` bytes,
    /// with valid ancillary headers throughout traversal. `C` must match the
    /// requested payload layout, and its bytes must be a valid value of `C`.
    pub unsafe fn cmsg<C: Copy>(&self, level: i32, kind: i32) -> Option<C> {
        core::assert!(
            size_of::<C>() <= libc::c_uint::MAX as usize,
            "Type size exceeds the limit of 4 bytes (libc::c_uint)"
        );

        let msg = &self.inner.msghdr;

        if msg.msg_control.is_null() || msg.msg_controllen == 0 {
            return None;
        }

        // Traverse the kernel-style ancillary headers and read a matching payload.
        // The caller supplies the payload type and guarantees its validity.
        unsafe {
            let required = libc::CMSG_LEN(size_of::<C>() as libc::c_uint) as usize;

            let mut current = libc::CMSG_FIRSTHDR(msg);

            while !current.is_null() {
                let header = &*current;

                if header.cmsg_level == level
                    && header.cmsg_type == kind
                    && header.cmsg_len >= required
                {
                    let data = ptr::read_unaligned(libc::CMSG_DATA(current).cast::<C>());
                    return Some(data);
                }

                current = libc::CMSG_NXTHDR(msg, current);
            }

            None
        }
    }

    pub fn set_addr(&mut self, addr: Option<impl Into<SockAddr>>) {
        self.inner.addr = addr.map(Into::into);

        // Point msghdr at the optional stored socket address.
        self.inner.msghdr.msg_name =
            self.inner
                .addr
                .as_ref()
                .map_or_else(std::ptr::null, SockAddr::as_ptr) as *mut libc::c_void;
        self.inner.msghdr.msg_namelen = self.inner.addr.as_ref().map_or(0, SockAddr::len)
    }

    pub fn set_flags(&mut self, flags: libc::c_int) {
        self.inner.msghdr.msg_flags = flags;
    }

    pub fn msghdr(&self) -> &libc::msghdr {
        &self.inner.msghdr
    }
}

impl<T: Unpin> AsMut<libc::msghdr> for MsgHdr<T> {
    fn as_mut(&mut self) -> &mut libc::msghdr {
        &mut self.inner.as_mut().get_mut().msghdr
    }
}

impl<T: Unpin> AsRef<libc::msghdr> for MsgHdr<T> {
    fn as_ref(&self) -> &libc::msghdr {
        &self.inner.as_ref().get_ref().msghdr
    }
}
