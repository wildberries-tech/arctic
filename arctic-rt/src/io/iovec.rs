//! Owned buffer lists for scatter/gather I/O.
//!
//! Keep a header and body in separate allocations and pass them to a
//! [`MsgHdr`](crate::io::msg::MsgHdr) in wire order. [`IOVecs::len`] counts
//! buffers, not bytes.
//!
//! ```
//! use arctic_rt::io::iovec::IOVecs;
//! use arctic_rt::io::msg::MsgHdr;
//!
//! let mut parts = IOVecs::with_capacity(2);
//! parts.add_buffer(b"id: ".to_vec());
//! parts.add_buffer(b"123".to_vec());
//!
//! let mut message = MsgHdr::new();
//! message.set_iovecs(parts);
//! assert_eq!(message.len(), 2);
//!
//! let mut parts = message.take_iovecs();
//! let buffers = parts.take_buffers();
//! assert_eq!(buffers[1], b"123");
//! assert!(parts.is_empty());
//! ```

use crate::buffer::BufferView;

#[derive(Debug)]
pub struct IOVecs<T> {
    buffers: Vec<T>,
    iovecs: Vec<libc::iovec>,
}

impl<T> Default for IOVecs<T> {
    fn default() -> Self {
        Self {
            buffers: Vec::default(),
            iovecs: Vec::default(),
        }
    }
}

impl<T: BufferView> IOVecs<T> {
    pub fn with_capacity(n: usize) -> Self {
        Self {
            buffers: Vec::with_capacity(n),
            iovecs: Vec::with_capacity(n),
        }
    }

    pub fn set_buffers(&mut self, buffers: Vec<T>) {
        self.iovecs.clear();
        for buffer in buffers.iter() {
            self.iovecs.push(libc::iovec {
                iov_base: buffer.as_ptr() as *mut libc::c_void,
                iov_len: buffer.init(),
            });
        }

        self.buffers = buffers;
    }

    pub fn take_buffers(&mut self) -> Vec<T> {
        self.iovecs.clear();
        std::mem::take(&mut self.buffers)
    }

    pub fn add_buffer(&mut self, buffer: T) {
        let ptr = buffer.as_ptr() as *mut libc::c_void;
        let len = buffer.init();

        self.buffers.push(buffer);

        self.iovecs.push(libc::iovec {
            iov_base: ptr,
            iov_len: len,
        });
    }

    pub fn pop_buffer(&mut self) -> Option<T> {
        self.iovecs.pop();
        self.buffers.pop()
    }

    pub fn as_ptr(&self) -> *const libc::iovec {
        self.iovecs.as_ptr()
    }

    pub fn as_mut_ptr(&mut self) -> *mut libc::iovec {
        self.iovecs.as_mut_ptr()
    }

    pub fn len(&self) -> usize {
        self.iovecs.len()
    }

    pub fn is_empty(&self) -> bool {
        self.iovecs.is_empty()
    }
}
