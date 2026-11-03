use bytes::Buf;
use error_stack::ResultExt;

use crate::buffer::{BufferView, BufferViewMut};
use crate::{Error, Result};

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

    pub fn into_inner(self) -> T {
        self.buffer
    }

    pub fn len(&self) -> usize {
        self.end - self.start
    }

    pub fn is_empty(&self) -> bool {
        self.start == self.end
    }
}

pub trait SliceTrait: Sized + BufferView {
    fn slice(self, range: impl std::ops::RangeBounds<usize>) -> Result<Slice<Self>>;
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

impl<T: BufferView> SliceTrait for T {
    fn slice(self, range: impl std::ops::RangeBounds<usize>) -> Result<Slice<Self>> {
        use std::ops::Bound;

        let start = match range.start_bound() {
            Bound::Included(&n) => n,
            Bound::Excluded(&n) => match n.checked_add(1) {
                Some(n) => n,
                None => return Err(Error::Internal).attach("Out of range"),
            },
            Bound::Unbounded => 0,
        };

        let len = BufferView::init(&self);

        if start > len {
            return Err(Error::Internal)
                .attach_with(|| format!("Start = {start} must be <= len = {len}"));
        }

        let end = match range.end_bound() {
            Bound::Included(&n) => match n.checked_add(1) {
                Some(n) => n,
                None => return Err(Error::Internal).attach("Out of range"),
            },
            Bound::Excluded(&n) => n,
            Bound::Unbounded => len,
        };

        if end > len {
            return Err(Error::Internal)
                .attach_with(|| format!("End = {end} must be <= len = {len}"));
        }

        if start > end {
            return Err(Error::Internal).attach(format!(
                "Start = {} must be <= end = {}; {:?}..{:?}",
                start,
                end,
                range.start_bound(),
                range.end_bound()
            ));
        }

        Ok(Slice::new(self, start, end))
    }
}

// Flatten a subslice into the original buffer by translating relative offsets.
impl<T: BufferView> Slice<T> {
    pub fn slice(self, range: impl std::ops::RangeBounds<usize>) -> Result<Slice<T>> {
        use std::ops::Bound;

        let rel_start = match range.start_bound() {
            Bound::Included(&n) => n,
            Bound::Excluded(&n) => match n.checked_add(1) {
                Some(n) => n,
                None => return Err(Error::Internal).attach("Out of range"),
            },
            Bound::Unbounded => 0,
        };

        let (tstart, tend) = (self.start, self.end);
        let rel_len = self.init();

        if rel_start > rel_len {
            return Err(Error::Internal)
                .attach_with(|| format!("Rel_start = {rel_start} must be <= rel_len = {rel_len}"));
        }

        let rel_end = match range.end_bound() {
            Bound::Included(&n) => match n.checked_add(1) {
                Some(n) => n,
                None => return Err(Error::Internal).attach("Out of range"),
            },
            Bound::Excluded(&n) => n,
            Bound::Unbounded => rel_len,
        };

        if rel_end > rel_len {
            return Err(Error::Internal).attach(format!(
                "Rel_end = {rel_end} must be <= rel_len = {rel_len}"
            ));
        }

        if rel_start > rel_end {
            return Err(Error::Internal).attach(format!(
                "Rel_start = {rel_start} must be <= rel_end = {rel_end}"
            ));
        }

        let start = tstart + rel_start;
        let end = tstart + rel_end;

        // Keep the translated range within the original slice.
        if end > tend {
            return Err(Error::Internal).attach(format!("End = {end} must be <= tend = {tend}"));
        }

        Ok(Slice::new(self.into_inner(), start, end))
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
