//! Buffers and views used by runtime I/O operations.
//!
//! I/O operations use the addresses, initialized lengths and capacities supplied
//! by `IOBuffer` and `IOBufferMut`. Implementations must keep those addresses valid
//! across moves. `BufferView` and `Slice` expose ranges within a retained buffer
//! `crate::op` retains operation-owned resources until completion.
//!
//! `Bytes` and `BytesMut` use application-owned memory. `FixedBuffersPool` creates
//! anonymous mappings and exposes chunks for registration with io_uring. Each
//! `FixedBuffer` refers to a logical range in a chunk and returns to the pool when
//! its last split or cloned handle is dropped.
//!
//! `ProvidedBufferPool` manages groups of `SharedBufferRing` descriptors from which
//! the kernel selects receive buffers. A `ProvidedBuffer` covers the bytes reported
//! by one completion. Incremental mode can produce several disjoint views with the
//! same buffer ID. The payload is recycled only after application references and
//! the kernel's hold have both been released.
//!
//! Buffer registration and selection do not by themselves eliminate data copying
//! zero-copy behavior depends on the operation and the underlying I/O support.

mod fixed;
mod provided;
mod slice;

use bytes::{Bytes, BytesMut};
use std::ptr::NonNull;

pub(crate) use fixed::FixedBuffersPool;
pub use fixed::{Error as FixedBufferError, FixedBuffer};
pub use provided::{BufferRing, Error as ProvidedBufferError, ProvidedBuffer, SharedBufferRing};
pub(crate) use provided::{DEFAULT_MIN_AVAILABLE_BUFFERS, ProvidedBufferPool};
pub use slice::{Slice, SliceError, SliceTrait};

fn as_slice<'a>(ptr: NonNull<u8>, start: usize, end: usize) -> &'a [u8] {
    let ptr = unsafe { ptr.as_ptr().add(start) };
    let len = end - start;
    unsafe { std::slice::from_raw_parts(ptr, len) }
}

fn as_mut_slice<'a>(ptr: NonNull<u8>, start: usize, end: usize) -> &'a mut [u8] {
    let ptr = unsafe { ptr.as_ptr().add(start) };
    let len = end - start;
    unsafe { std::slice::from_raw_parts_mut(ptr, len) }
}

// TODO: Make raw-buffer and view contracts unsafe or seal their implementations
// safe slice helpers and I/O submission currently trust their pointers and lengths.
/// Contiguous byte storage that an I/O operation can take by value.
///
/// Every `IOBuffer` automatically implements [`BufferView`] over the whole
/// buffer. Use [`IOBufferMut`] for storage that can also receive data.
///
/// # Implementation requirements
///
/// Arctic trusts the pointer and lengths when constructing slices and submitting
/// I/O. Moving the buffer must not move its bytes. The initialized prefix must
/// stay readable at the reported address while an operation holds the buffer,
/// and its length must never exceed the total capacity.
///
/// ```
/// use arctic_rt::buffer::IOBuffer;
///
/// let mut buffer = Vec::<u8>::with_capacity(4096);
/// assert_eq!(buffer.init(), 0);
/// assert!(buffer.total() >= 4096);
///
/// buffer.extend_from_slice(b"ping");
/// assert_eq!(buffer.init(), 4);
/// ```
pub trait IOBuffer: Unpin + 'static {
    /// A non-null pointer to the start of the buffer, even when it is empty.
    fn as_ptr(&self) -> *const u8;

    /// The number of initialized bytes starting at [`Self::as_ptr`].
    fn init(&self) -> usize;

    /// The buffer's capacity in bytes, including any uninitialized space.
    fn total(&self) -> usize;
}

/// An [`IOBuffer`] that permits exclusive writes to its initialized bytes.
///
/// Every `IOBufferMut` automatically implements [`BufferViewMut`]. Operations
/// such as [`Op::recv`](crate::op::Op::recv) use [`IOBuffer::init`] as the
/// destination length. Use `vec![0; size]` rather than `Vec::with_capacity(size)`
/// to make `size` bytes available for a receive.
pub trait IOBufferMut: IOBuffer {
    /// A writable pointer to the same start address as [`IOBuffer::as_ptr`].
    ///
    /// Implementations must prevent conflicting access to the destination
    /// while a mutable slice or an in-flight operation can write to it.
    fn as_mut_ptr(&mut self) -> *mut u8;
}

/// An owned buffer that can split into two buffers of the same type.
///
/// Views implement `BufferView` separately and need not support splitting.
pub trait SplitBuffer: IOBuffer {
    /// Retains the prefix in `self` and returns the suffix starting at `at`.
    ///
    /// The valid split range and allocation behavior depend on the implementation.
    /// For example, `Vec<u8>` splits within its length and can allocate, while
    /// `BytesMut` also permits splitting within spare capacity.
    ///
    /// # Panics
    ///
    /// Panics if `at` is outside the implementation's supported split range.
    fn split_off(&mut self, at: usize) -> Self;

    /// Returns the prefix ending at `at` and retains the suffix in `self`.
    ///
    /// The default implementation calls `split_off` and swaps the two buffers.
    /// Its bounds and allocation behavior are those of `split_off`.
    ///
    /// # Panics
    ///
    /// Panics if `split_off(at)` rejects the split point.
    fn split_to(&mut self, at: usize) -> Self
    where
        Self: Sized,
    {
        let mut new_buffer = self.split_off(at);
        std::mem::swap(self, &mut new_buffer);
        new_buffer
    }
}

/// A contiguous range of a backing [`IOBuffer`].
///
/// Accept `BufferView` in code that reads from either a whole buffer or a
/// [`Slice`]. The view's pointer and lengths describe only the selected range.
/// The backing buffer remains accessible for metadata such as a fixed buffer's
/// registration index.
///
/// Implementations must keep the backing storage alive across moves and ensure
/// the view's initialized bytes lie within the buffer's initialized range.
///
/// ```
/// use arctic_rt::buffer::{BufferView, SliceError, SliceTrait, as_slice_from_view};
///
/// fn main() -> Result<(), SliceError> {
///     let body = b"HDR:hello".to_vec().slice(4..)?;
///     assert_eq!(as_slice_from_view(&body), b"hello");
///     assert_eq!(body.init(), 5);
///     assert_eq!(body.buffer().len(), 9);
///     Ok(())
/// }
/// ```
pub trait BufferView: Unpin + 'static {
    /// The storage type underlying this view, such as `Vec<u8>` or [`FixedBuffer`].
    type Buffer: IOBuffer;

    /// A non-null pointer to the start of the view, including any byte offset.
    fn as_ptr(&self) -> *const u8;

    /// The number of initialized bytes readable from [`Self::as_ptr`].
    fn init(&self) -> usize;

    /// The capacity exposed by the view, in bytes. For a [`Slice`] this is
    /// the slice length, even if the backing buffer has spare capacity.
    fn total(&self) -> usize;

    /// Borrow the backing buffer without restricting it to the view's range.
    fn buffer(&self) -> &Self::Buffer;
}

/// A [`BufferView`] that permits writes within the selected range.
///
/// Use this bound for read and receive destinations. A mutable [`Slice`] lets
/// an operation fill part of a buffer without overwriting the surrounding bytes.
///
/// ```
/// use arctic_rt::buffer::{SliceError, SliceTrait, as_slice_mut_from_view};
///
/// fn main() -> Result<(), SliceError> {
///     let mut field = b"id: 00".to_vec().slice(4..)?;
///     as_slice_mut_from_view(&mut field).copy_from_slice(b"42");
///     assert_eq!(field.into_inner(), b"id: 42");
///     Ok(())
/// }
/// ```
pub trait BufferViewMut: BufferView<Buffer = Self::BufferMut> {
    /// The same backing type as [`BufferView::Buffer`], with mutable access.
    type BufferMut: IOBufferMut;

    /// A writable pointer to the same start address as [`BufferView::as_ptr`].
    ///
    /// The first [`BufferView::init`] bytes must be exclusively writable for
    /// the duration of a mutable borrow or an in-flight write to the view.
    fn as_mut_ptr(&mut self) -> *mut u8;
}

impl<T: IOBuffer> BufferView for T {
    type Buffer = Self;

    fn as_ptr(&self) -> *const u8 {
        IOBuffer::as_ptr(self)
    }

    fn init(&self) -> usize {
        IOBuffer::init(self)
    }

    fn total(&self) -> usize {
        IOBuffer::total(self)
    }

    fn buffer(&self) -> &Self::Buffer {
        self
    }
}

impl<T: IOBufferMut> BufferViewMut for T {
    type BufferMut = Self;

    fn as_mut_ptr(&mut self) -> *mut u8 {
        IOBufferMut::as_mut_ptr(self)
    }
}

pub fn as_slice_from_view(buffer: &impl BufferView) -> &[u8] {
    unsafe { std::slice::from_raw_parts(buffer.as_ptr(), buffer.init()) }
}

pub fn as_slice_mut_from_view(buffer: &mut impl BufferViewMut) -> &mut [u8] {
    unsafe { std::slice::from_raw_parts_mut(buffer.as_mut_ptr(), buffer.init()) }
}

impl SplitBuffer for Vec<u8> {
    fn split_off(&mut self, at: usize) -> Self {
        Vec::split_off(self, at)
    }
}

impl IOBuffer for Vec<u8> {
    fn as_ptr(&self) -> *const u8 {
        self.as_slice().as_ptr()
    }

    fn init(&self) -> usize {
        self.len()
    }

    fn total(&self) -> usize {
        self.capacity()
    }
}

impl IOBufferMut for Vec<u8> {
    fn as_mut_ptr(&mut self) -> *mut u8 {
        self.as_mut_slice().as_mut_ptr()
    }
}

impl IOBuffer for &'static [u8] {
    fn as_ptr(&self) -> *const u8 {
        (*self).as_ptr()
    }

    fn init(&self) -> usize {
        self.len()
    }

    fn total(&self) -> usize {
        self.len()
    }
}

impl SplitBuffer for &'static [u8] {
    fn split_off(&mut self, at: usize) -> Self {
        let (left, right) = self.split_at(at);

        *self = left;
        right
    }
}

impl IOBuffer for &'static str {
    fn as_ptr(&self) -> *const u8 {
        self.as_bytes().as_ptr()
    }

    fn init(&self) -> usize {
        self.len()
    }

    fn total(&self) -> usize {
        self.len()
    }
}

impl IOBuffer for Bytes {
    fn as_ptr(&self) -> *const u8 {
        self.as_ref().as_ptr()
    }

    fn init(&self) -> usize {
        self.len()
    }

    fn total(&self) -> usize {
        self.len()
    }
}

impl SplitBuffer for BytesMut {
    fn split_off(&mut self, at: usize) -> Self {
        BytesMut::split_off(self, at)
    }
}

impl IOBuffer for BytesMut {
    fn as_ptr(&self) -> *const u8 {
        self.as_ref().as_ptr()
    }

    fn init(&self) -> usize {
        self.len()
    }

    fn total(&self) -> usize {
        self.capacity()
    }
}

impl IOBufferMut for BytesMut {
    fn as_mut_ptr(&mut self) -> *mut u8 {
        self.as_mut().as_mut_ptr()
    }
}

impl SplitBuffer for Bytes {
    fn split_off(&mut self, at: usize) -> Self {
        Bytes::split_off(self, at)
    }
}
