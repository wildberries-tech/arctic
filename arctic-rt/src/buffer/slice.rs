use std::ops::{Bound, RangeBounds};

use bytes::Buf;

use crate::buffer::{BufferView, BufferViewMut};

/// An owned view of a byte range within a buffer.
///
/// Unlike a borrowed `&[u8]`, a `Slice<T>` owns its backing buffer. Pass it
/// to an I/O operation to send only the bytes received, skip a protocol header,
/// or retry a short write without copying the payload. Creating a slice keeps
/// the entire buffer alive, including any slot it holds in a buffer pool.
///
/// Import [`SliceTrait`] to create the first view. Further calls to
/// [`slice`](Self::slice) use offsets relative to the current view and keep
/// the type `Slice<T>` rather than nesting views.
///
/// # Retry a partial send
///
/// ```
/// use arctic_rt::buffer::{SliceError, SliceTrait};
///
/// fn main() -> Result<(), SliceError> {
///     let buffer = b"HDR:hello".to_vec();
///     let payload = buffer.slice(4..)?;
///     assert_eq!(payload.as_ref(), b"hello");
///
///     // The first send consumed two bytes of the payload.
///     let remaining = payload.slice(2..)?;
///     assert_eq!(remaining.as_ref(), b"llo");
///
///     let buffer = remaining.into_inner();
///     assert_eq!(buffer, b"HDR:hello");
///     Ok(())
/// }
/// ```
///
/// See the [TCP echo example](crate::io::tcp) for a complete send loop.
#[derive(Clone, Debug)]
pub struct Slice<T> {
    buffer: T,
    start: usize,
    end: usize,
}

impl<T> Slice<T> {
    fn new(buffer: T, start: usize, end: usize) -> Self {
        Self { buffer, start, end }
    }

    /// Recover the entire backing buffer, including bytes outside this view.
    pub fn into_inner(self) -> T {
        self.buffer
    }

    /// The number of bytes visible through this view.
    pub fn len(&self) -> usize {
        self.end - self.start
    }

    /// Whether this view contains no bytes, regardless of the backing buffer size.
    pub fn is_empty(&self) -> bool {
        self.start == self.end
    }
}

/// Create an owned [`Slice`] from the initialized bytes of any [`BufferView`].
///
/// Import this trait to call `.slice()` on a buffer. If the buffer type has
/// its own `slice` method, use `SliceTrait::slice(buffer, range)` explicitly.
/// Use [`Slice::into_inner`] to recover the original buffer after I/O.
///
/// ```
/// use arctic_rt::buffer::{SliceError, SliceTrait};
///
/// fn main() -> Result<(), SliceError> {
///     let mut buffer = Vec::with_capacity(1024);
///     buffer.extend_from_slice(b"ping");
///     let payload = buffer.slice(..)?;
///     assert_eq!(payload.len(), 4);
///     Ok(())
/// }
/// ```
pub trait SliceTrait: Sized + BufferView {
    /// Consume the view and select a byte range without copying it.
    ///
    /// Offsets are relative to the start of the view. An omitted end means
    /// [`BufferView::init`], not [`BufferView::total`]. Empty ranges are valid.
    ///
    /// # Errors
    ///
    /// Returns [`SliceError`] if the bounds overflow, are reversed, or extend
    /// past the initialized length. On error the view is dropped.
    fn slice(self, range: impl RangeBounds<usize>) -> Result<Slice<Self>, SliceError>;
}

impl<T: BufferView> AsRef<[u8]> for Slice<T> {
    fn as_ref(&self) -> &[u8] {
        &super::as_slice_from_view(&self.buffer)[self.start..self.end]
    }
}

impl<T: BufferViewMut> AsMut<[u8]> for Slice<T> {
    fn as_mut(&mut self) -> &mut [u8] {
        &mut super::as_slice_mut_from_view(&mut self.buffer)[self.start..self.end]
    }
}

fn slice_bounds(range: impl RangeBounds<usize>, len: usize) -> Result<(usize, usize), SliceError> {
    let start = match range.start_bound() {
        Bound::Included(&n) => n,
        Bound::Excluded(&n) => n.checked_add(1).ok_or(SliceError::BoundOverflow)?,
        Bound::Unbounded => 0,
    };

    let end = match range.end_bound() {
        Bound::Included(&n) => n.checked_add(1).ok_or(SliceError::BoundOverflow)?,
        Bound::Excluded(&n) => n,
        Bound::Unbounded => len,
    };
    if end > len {
        return Err(SliceError::EndOutOfBounds { end, len });
    }
    if start > end {
        return Err(SliceError::ReversedRange { start, end });
    }

    Ok((start, end))
}

impl<T: BufferView> SliceTrait for T {
    fn slice(self, range: impl RangeBounds<usize>) -> Result<Slice<Self>, SliceError> {
        let (start, end) = slice_bounds(range, BufferView::init(&self))?;
        Ok(Slice::new(self, start, end))
    }
}

impl<T: BufferView> Slice<T> {
    /// Narrow this view using byte offsets relative to its current start.
    ///
    /// The range must fit within this view, not just the backing buffer.
    /// Invalid bounds consume the view and return [`SliceError`].
    pub fn slice(self, range: impl RangeBounds<usize>) -> Result<Slice<T>, SliceError> {
        let (start, end) = slice_bounds(range, self.len())?;
        Ok(Slice::new(
            self.buffer,
            self.start + start,
            self.start + end,
        ))
    }
}

impl<T: BufferView> BufferView for Slice<T> {
    type Buffer = T::Buffer;

    fn as_ptr(&self) -> *const u8 {
        super::as_slice_from_view(&self.buffer)[self.start..self.end].as_ptr()
    }

    fn buffer(&self) -> &Self::Buffer {
        BufferView::buffer(&self.buffer)
    }

    fn init(&self) -> usize {
        self.end - self.start
    }

    fn total(&self) -> usize {
        self.end - self.start
    }
}

impl<T: BufferViewMut> BufferViewMut for Slice<T> {
    type BufferMut = T::BufferMut;

    fn as_mut_ptr(&mut self) -> *mut u8 {
        super::as_slice_mut_from_view(&mut self.buffer)[self.start..self.end].as_mut_ptr()
    }
}

impl<T> Buf for Slice<T>
where
    T: Buf,
{
    fn remaining(&self) -> usize {
        self.end - self.start
    }

    fn chunk(&self) -> &[u8] {
        &self.buffer.chunk()[self.start..self.end]
    }

    fn advance(&mut self, cnt: usize) {
        self.start += cnt;
    }
}

#[derive(Debug, thiserror::Error)]
#[non_exhaustive]
pub enum SliceError {
    #[error("Slice bound exceeds usize::MAX")]
    BoundOverflow,
    #[error("Slice end {end} exceeds length {len}")]
    EndOutOfBounds { end: usize, len: usize },
    #[error("Slice start {start} exceeds end {end}")]
    ReversedRange { start: usize, end: usize },
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::buffer::as_slice_from_view;

    #[test]
    fn buf_slice() {
        let buf = vec![1, 2, 3, 4, 5];
        let slice = buf.slice(1..4).expect("slice");
        assert!(as_slice_from_view(&slice) == [2, 3, 4]);

        let slice = slice.slice(1..3).expect("slice");
        assert_eq!(as_slice_from_view(&slice), &[3, 4]);
    }

    #[test]
    fn slice_of_other_view() {
        struct CustomVecView<T> {
            data: T,
        }

        impl<T: BufferView> BufferView for CustomVecView<T> {
            type Buffer = T::Buffer;

            fn as_ptr(&self) -> *const u8 {
                self.data.as_ptr()
            }

            fn init(&self) -> usize {
                BufferView::init(&self.data)
            }

            fn total(&self) -> usize {
                BufferView::total(&self.data)
            }

            fn buffer(&self) -> &Self::Buffer {
                BufferView::buffer(&self.data)
            }
        }

        let data = vec![1, 2, 3, 4, 5, 6, 7, 8, 9, 10];
        let view = CustomVecView { data };

        let slice1 = view.slice(1..9).expect("slice"); // Values 2 through 9, inclusive.
        assert_eq!(as_slice_from_view(&slice1), &[2, 3, 4, 5, 6, 7, 8, 9]);

        let view_of_slice = CustomVecView { data: slice1 };
        let slice2 = view_of_slice.slice(1..6).expect("slice"); // Values 3 through 7, inclusive.
        assert_eq!(as_slice_from_view(&slice2), &[3, 4, 5, 6, 7]);

        let slice3 = slice2.slice(3..5).expect("slice"); // The resulting values are 6 and 7.
        assert_eq!(as_slice_from_view(&slice3), &[6, 7]);
    }
}
