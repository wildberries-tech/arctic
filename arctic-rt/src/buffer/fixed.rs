use std::cell::{Cell, RefCell};
use std::fmt::Debug;
use std::ptr::{self, NonNull};
use std::rc::Rc;

use bytes::buf::UninitSlice;
use bytes::{Buf, BufMut};
use rustix::mm::{MapFlags, ProtFlags, mmap_anonymous, munmap};

use crate::buffer::{IOBuffer, IOBufferMut, SplitBuffer, as_mut_slice, as_slice};

#[derive(Clone, Debug)]
pub(crate) struct FixedBuffersPool {
    inner: Rc<FixedBufferPoolInner>,
}

struct FixedBufferPoolInner {
    /// Bytes per logical buffer.
    size: usize,
    /// Number of logical buffers.
    count: usize,
    /// Logical buffers per chunk of at most 1 GiB.
    bufs_per_chunk: usize,
    /// Mappings, each at most 1 GiB.
    chunks: Vec<ChunkMapping>,
    /// Chunks exposed for io_uring registration.
    iovecs: Vec<libc::iovec>,
    refcnt: Vec<Cell<u32>>,
    /// Stack of free logical-buffer indices.
    free: RefCell<Vec<usize>>,
}

impl FixedBufferPoolInner {
    fn try_acquire_index(&self) -> Option<usize> {
        let mut free = self.free.borrow_mut();
        let i = free.pop()?;
        self.refcnt[i].set(1);
        Some(i)
    }

    fn inc_ref(&self, i: usize) {
        let v = self.refcnt[i].get();
        self.refcnt[i].set(v + 1);
    }

    fn free(&self, i: usize) {
        let v = self.refcnt[i].get();
        debug_assert!(v > 0);
        let nv = v - 1;
        self.refcnt[i].set(nv);
        if nv == 0 {
            self.free.borrow_mut().push(i);
        }
    }
}

impl Debug for FixedBufferPoolInner {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("FixedBufferPoolInner")
            .field("size", &self.size)
            .field("count", &self.count)
            .field("bufs_per_chunk", &self.bufs_per_chunk)
            .finish()
    }
}

struct ChunkMapping {
    ptr: NonNull<u8>,
    len: usize,
}

impl Drop for ChunkMapping {
    fn drop(&mut self) {
        if let Err(err) = unsafe { munmap(self.ptr.as_ptr().cast(), self.len) } {
            error!("Failed to unmap fixed buffer chunk: {err:#}");
        }
    }
}

impl FixedBuffersPool {
    /// Allocate logical buffers in anonymous mappings.
    pub(crate) fn new(size: usize, count: usize) -> Result<Self, Error> {
        // Keep each registered mapping at or below 1 GiB.
        if size > (1 << 30) {
            return Err(Error::BufferSizeTooLarge);
        }

        if size == 0 {
            return Err(Error::BufferSizeIsZero);
        }

        // Number of whole logical buffers that fit in a 1 GiB chunk.
        let bufs_per_chunk = (1 << 30) / size;
        let mut chunks = Vec::new();
        let mut iovecs = Vec::new();

        // Allocate chunks until every logical buffer has backing memory.
        let mut remaining = count;
        while remaining > 0 {
            let nbufs = remaining.min(bufs_per_chunk);
            let len = nbufs * size;

            let ptr = unsafe {
                mmap_anonymous(
                    ptr::null_mut(),
                    len,
                    ProtFlags::READ | ProtFlags::WRITE,
                    MapFlags::PRIVATE,
                )
            }
            .map_err(Error::CanNotAllocate)?;

            let ptr = unsafe { NonNull::new_unchecked(ptr.cast()) };
            let chunk = ChunkMapping { ptr, len };

            iovecs.push(libc::iovec {
                iov_base: ptr.as_ptr().cast(),
                iov_len: len,
            });

            chunks.push(chunk);
            remaining -= nbufs;
        }

        let free = (0..count).rev().collect::<Vec<_>>();

        let inner = FixedBufferPoolInner {
            size,
            count,
            bufs_per_chunk,
            chunks,
            iovecs,

            refcnt: vec![Cell::new(0); count],
            free: RefCell::new(free),
        };

        Ok(Self {
            inner: Rc::new(inner),
        })
    }

    pub(crate) fn acquire(&self) -> Option<FixedBuffer> {
        let free = self.inner.try_acquire_index()?;
        let (idx, offset) = self.locate(free);
        let chunk = self.inner.chunks[idx as usize].ptr;
        let end = offset + self.inner.size;

        Some(FixedBuffer {
            buffer: chunk,
            start: offset,
            end,
            logical_idx: free,
            idx,
            pool: Rc::clone(&self.inner),
        })
    }

    pub(crate) fn iovecs(&self) -> &[libc::iovec] {
        &self.inner.iovecs
    }

    /// Return the registration index and byte offset of a logical buffer within its chunk.
    fn locate(&self, i: usize) -> (u16, usize) {
        debug_assert!(i < self.inner.count);
        let chunk = i / self.inner.bufs_per_chunk;
        let offset = (i % self.inner.bufs_per_chunk) * self.inner.size;
        (chunk as u16, offset)
    }
}

#[derive(Debug)]
pub struct FixedBuffer {
    buffer: NonNull<u8>,
    start: usize,
    end: usize,
    logical_idx: usize,
    idx: u16,
    pool: Rc<FixedBufferPoolInner>,
}

impl FixedBuffer {
    pub fn idx(&self) -> u16 {
        self.idx
    }

    pub fn is_empty(&self) -> bool {
        self.as_ref().is_empty()
    }

    pub fn len(&self) -> usize {
        self.as_ref().len()
    }

    // TODO: Separate immutable and mutable fixed-buffer types, like Bytes/BytesMut.
    /// Clone this byte range, retaining the same pool allocation.
    ///
    /// # Safety
    ///
    /// The clone aliases the same byte range. The caller must prevent overlapping
    /// mutable access and any reads that conflict with writes through another handle.
    pub unsafe fn clone(&self) -> Self {
        self.pool.inc_ref(self.logical_idx);

        Self {
            buffer: self.buffer,
            start: self.start,
            end: self.end,
            logical_idx: self.logical_idx,
            idx: self.idx,
            pool: Rc::clone(&self.pool),
        }
    }
}

impl AsRef<[u8]> for FixedBuffer {
    fn as_ref(&self) -> &[u8] {
        as_slice(self.buffer, self.start, self.end)
    }
}

impl AsMut<[u8]> for FixedBuffer {
    fn as_mut(&mut self) -> &mut [u8] {
        as_mut_slice(self.buffer, self.start, self.end)
    }
}

impl Drop for FixedBuffer {
    fn drop(&mut self) {
        self.pool.free(self.logical_idx);
    }
}

impl IOBuffer for FixedBuffer {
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

impl IOBufferMut for FixedBuffer {
    fn as_mut_ptr(&mut self) -> *mut u8 {
        self.as_mut().as_mut_ptr()
    }
}

impl Buf for FixedBuffer {
    fn advance(&mut self, cnt: usize) {
        self.start += cnt;
    }

    fn remaining(&self) -> usize {
        self.end - self.start
    }

    fn chunk(&self) -> &[u8] {
        as_slice(self.buffer, self.start, self.end)
    }
}

unsafe impl BufMut for FixedBuffer {
    unsafe fn advance_mut(&mut self, cnt: usize) {
        self.advance(cnt);
    }

    fn remaining_mut(&self) -> usize {
        self.remaining()
    }

    fn chunk_mut(&mut self) -> &mut UninitSlice {
        UninitSlice::new(self.as_mut())
    }
}

impl SplitBuffer for FixedBuffer {
    fn split_off(&mut self, at: usize) -> Self {
        assert!(
            at <= self.len(),
            "split_off out of bounds: {:?} <= {:?}",
            at,
            self.len(),
        );

        self.pool.inc_ref(self.logical_idx);
        let new_end = self.start + at;

        let new_buffer = Self {
            buffer: self.buffer,
            start: new_end,
            end: self.end,
            logical_idx: self.logical_idx,
            idx: self.idx,
            pool: self.pool.clone(),
        };

        self.end = new_end;
        new_buffer
    }
}

#[derive(Debug, thiserror::Error)]
pub enum Error {
    #[error("Allocation error: {0}")]
    CanNotAllocate(#[source] rustix::io::Errno),

    #[error("Buffer size must be at most 1 Gb")]
    BufferSizeTooLarge,

    #[error("Buffer size must be > 0")]
    BufferSizeIsZero,

    #[error("Fixed buffer count must be > 0")]
    BufferCountIsZero,
}

#[cfg(test)]
mod tests {
    use std::{env, fs, process::Command, thread};

    use super::*;

    #[test]
    fn failed_chunk_allocation_releases_previous_mapping() {
        const CHILD: &str = "ARCTIC_FIXED_MMAP_TEST_CHILD";
        const CHUNK_SIZE: usize = (1 << 29) + 4096;

        if env::var_os(CHILD).is_none() {
            let thread = thread::current();
            let name = thread.name().expect("test name");
            let output = Command::new(env::current_exe().expect("test executable"))
                .args(["--exact", name, "--nocapture"])
                .env(CHILD, "1")
                .output()
                .expect("run mmap test in a child process");
            assert!(
                output.status.success(),
                "{}\n{}",
                String::from_utf8_lossy(&output.stdout),
                String::from_utf8_lossy(&output.stderr),
            );
            return;
        }

        let status = fs::read_to_string("/proc/self/status").expect("process status");
        let virtual_kib: libc::rlim_t = status
            .lines()
            .find_map(|line| line.strip_prefix("VmSize:"))
            .and_then(|value| value.split_whitespace().next())
            .expect("VmSize")
            .parse()
            .expect("VmSize in KiB");
        // A logical buffer of this size occupies one chunk. Leave room for only one.
        let limit = virtual_kib * 1024 + (CHUNK_SIZE + (64 << 20)) as libc::rlim_t;
        let limits = libc::rlimit {
            rlim_cur: limit,
            rlim_max: limit,
        };
        assert_eq!(unsafe { libc::setrlimit(libc::RLIMIT_AS, &limits) }, 0);

        drop(FixedBuffersPool::new(CHUNK_SIZE, 1).expect("one chunk fits"));
        assert!(matches!(
            FixedBuffersPool::new(CHUNK_SIZE, 2),
            Err(Error::CanNotAllocate(rustix::io::Errno::NOMEM)),
        ));
        drop(FixedBuffersPool::new(CHUNK_SIZE, 1).expect("the failed pool released its chunk"));
    }
}
