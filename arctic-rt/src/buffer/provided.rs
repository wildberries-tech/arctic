//! Provided-buffer pools backed by io_uring buffer rings.
//!
//! Each group has a descriptor ring and separately allocated payload buffers. The
//! SQE selects a group ID, a CQE with `IORING_CQE_F_BUFFER` supplies a buffer ID
//! within that group. `SharedBufferRing::take` creates a view of that CQE's bytes.
//!
//! For each ID, `RawBuffer` tracks the consumed byte offset, application reference
//! count and the kernel hold reported through `IORING_CQE_F_BUF_MORE`. Incremental
//! completions advance the offset and expose disjoint ranges. The free counter is
//! used when selecting a ring and deciding whether to recycle released buffers.
//!
//! A view may be dropped while the kernel retains the unused part of its buffer.
//! The normal release path recycles or deallocates only after both the application
//! reference count and the kernel hold are clear. Recycling resets the consumed
//! offset. Refcounts must not underflow, and a buffer ID must never be published
//! twice concurrently.
//!
//! Normal completion handling must account for selected buffers even if the task
//! has abandoned the operation. `ProvidedBuffer::drop` releases an application
//! reference. `BufferRing::drop` attempts to unregister the descriptor ring and
//! then unmaps it, even if deregistration failed.
//! Incremental registration is requested through `SharedRing`, which falls back to
//! ordinary registration when capability probing reports no support.

use std::cell::{Cell, RefCell};
use std::fmt::Debug;
use std::io;
use std::ops::Deref;
use std::ptr::{self, NonNull};
use std::rc::Rc;
use std::slice;
use std::sync::atomic::{AtomicU16, Ordering};

use bytes::Buf;
use io_uring::types::BufRingEntry;
use rustix::io::Errno;
use rustix::mm::{MapFlags, ProtFlags, mmap_anonymous, munmap};
use slab::Slab;

use crate::buffer::{IOBuffer, IOBufferMut, SplitBuffer, as_mut_slice, as_slice};
use crate::ring::SharedRing;

pub(crate) const DEFAULT_MIN_AVAILABLE_BUFFERS: u16 = 128;
const MAX_RINGS: u16 = u16::MAX;
const MAX_BUFFERS_PER_RING: u16 = 32768;
const MAX_CAPACITY_EXPONENT: usize = 64;

fn allocate(size: usize) -> Result<NonNull<u8>, Errno> {
    let ptr = unsafe {
        mmap_anonymous(
            ptr::null_mut(),
            size,
            ProtFlags::READ | ProtFlags::WRITE,
            MapFlags::PRIVATE,
        )
    }?;

    // SAFETY: ptr is a valid pointer
    Ok(unsafe { NonNull::new_unchecked(ptr.cast()) })
}

fn deallocate(address: NonNull<u8>, len: usize) {
    if let Err(err) = unsafe { munmap(address.as_ptr() as *mut libc::c_void, len) } {
        error!("Failed to unmap ring memory: {err}")
    }
}

/// A group of receive buffers that `io_uring` can select from.
///
/// The ring holds descriptors, not the received bytes. Each descriptor points
/// to a separate allocation and identifies it within the group. A receive
/// names the group by [`id`](Self::id). When the kernel selects a buffer,
/// Arctic uses its ID and the completion length to build a [`ProvidedBuffer`].
///
/// The runtime registers the ring, adds storage on demand, and recycles
/// released buffers. Applications access the ring through a [`SharedBufferRing`]
/// returned by [`crate::acquire_provided_group`].
#[derive(Debug)]
pub struct BufferRing {
    /// Buffer group ID associated with this ring, used for SQE selection
    gid: u16,

    /// Base address of the ring memory (descriptor array + tail field as defined by io_uring)
    ptr: NonNull<BufRingEntry>,

    /// Size of the ring memory mapping in bytes
    size: usize,

    /// Number of ring entries (always a power of two)
    entries: u16,

    /// Size of one buffer in bytes. All buffers in the ring have the same size
    buffer_size: usize,

    /// Whether incremental registration was requested, not whether the kernel accepted it.
    /// `SharedRing` can fall back to ordinary registration.
    incremental: bool,

    /// Buffers owned by the ring, indexed by `bid`
    buffers: RefCell<Slab<RawBuffer>>,

    /// Available-buffer accounting used for ring selection and recycling.
    free: Cell<usize>,

    /// Descriptor entries written but not yet published by advancing the tail.
    uncommited: Cell<u16>,

    min_available: u16,

    /// Shared handle to the `io_uring` instance for (un)registration.
    uring: SharedRing,
}

impl BufferRing {
    /// Allocate and register a ring with `MAX_BUFFERS_PER_RING` descriptor entries.
    ///
    /// The ring uses zero-initialized anonymous memory. Payload buffers are allocated
    /// separately by `allocate`. Mapping and registration failures are returned as errors.
    /// Failed registration drops the ring and releases its mapping.
    fn register(
        uring: &SharedRing,
        gid: u16,
        buffer_size: usize,
        incremental: bool,
        min_available: u16,
    ) -> Result<Self, Error> {
        let entries = MAX_BUFFERS_PER_RING;
        let size = entries as usize * size_of::<io_uring::types::BufRingEntry>();
        let ptr = allocate(size).map_err(Error::MapRing)?.cast();

        let this = Self {
            gid,
            ptr,
            size,
            entries,
            buffer_size,
            incremental,
            buffers: RefCell::new(Slab::with_capacity(entries as usize)),
            free: Cell::new(0),
            uncommited: Cell::new(0),
            min_available,
            uring: uring.clone(),
        };
        this.atomic_tail().store(0, Ordering::Relaxed);

        // Register the descriptor mapping after initializing its tail.
        // If registration fails, the ring will be dropped and its memory unmapped.
        uring
            .register_buffer_ring(&this)
            .map_err(Error::RegisterRing)?;

        Ok(this)
    }

    /// Returns the raw pointer to the first ring entry.
    ///
    /// This pointer is suitable to be passed to `io_uring` registration APIs
    /// that expect a `struct io_uring_buf_ring`-compatible layout.
    pub(crate) fn as_ptr(&self) -> *mut BufRingEntry {
        self.ptr.as_ptr()
    }

    /// Returns the number of entries in this ring (power of two)
    pub(crate) fn entries(&self) -> u16 {
        self.entries
    }

    /// Return the current available-buffer count used for ring selection.
    pub(crate) fn free(&self) -> usize {
        self.free.get()
    }

    /// Returns whether the ring has free capacity for at least one more buffer.
    pub(crate) fn has_slot(&self) -> bool {
        self.entries as usize > self.buffers.borrow().len()
    }

    #[cfg(all(test, not(loom)))]
    pub(crate) fn allocated_buffers(&self) -> usize {
        self.buffers.borrow().len()
    }

    /// Borrow the entire registered descriptor mapping mutably.
    ///
    /// # Access requirements
    ///
    /// The producer must update only unpublished slots and serialize its own writes.
    /// The kernel can still read published slots, and the tail has atomic aliases.
    /// This whole-slice borrow is therefore stronger than the protocol requires.
    #[allow(clippy::mut_from_ref)]
    fn as_slice_mut(&self) -> &mut [BufRingEntry] {
        // TODO: Use per-slot raw writes instead of borrowing the entire mapping
        // mutably while the kernel and atomic tail can access other parts of it.
        unsafe { slice::from_raw_parts_mut(self.ptr.as_ptr().cast(), self.entries as usize) }
    }

    /// Returns an atomic view of the ring tail field.
    ///
    /// The tail is used to publish newly written entries to the kernel.
    /// Writers must store entry data first and only then advance the tail
    /// with `Release` semantics. Readers (or subsequent writers) may load the
    /// tail with `Acquire` semantics when computing indices.
    ///
    /// # Invariants
    ///
    /// The memory location returned by `BufRingEntry::tail(...)` must be
    /// properly aligned for `AtomicU16`, and all accesses to this tail must
    /// go through atomic operations (no non-atomic aliasing).
    fn atomic_tail(&self) -> &AtomicU16 {
        // The mapped tail has AtomicU16 alignment.
        unsafe { AtomicU16::from_ptr(BufRingEntry::tail(self.ptr.as_ptr()).cast_mut()) }
    }

    /// Adds a buffer descriptor to the buffer ring.
    ///
    /// `commit` specifies whether to immediately publish uncommitted buffers to the kernel.
    /// If `commit` is `false`, the buffer will be added to the ring but not yet
    /// visible to the kernel. The caller must subsequently call [`Self::commit`]
    /// or [`Self::add_buffer`] with commit `true` to publish the buffer.
    ///
    /// Conceptually, the buffer is written to:
    ///
    /// ```text
    /// index = (tail + uncommited) & mask
    /// ```
    ///
    /// # Invariants
    ///
    /// Internal callers must ensure that:
    ///
    /// - The ring has enough free capacity for buffer.
    /// - No other buffer is written to the same ring index before the tail is
    ///   advanced.
    /// - The memory pointed to by `buf` remains valid and accessible until the
    ///   kernel releases the buffer.
    /// - The bid is unique among all buffers currently in the ring and not yet reclaimed.
    fn add_buffer(&self, buf: NonNull<u8>, len: usize, bid: u16, commit: bool) {
        let tail = self.atomic_tail();
        let mask = self.entries - 1;
        let index = ((tail.load(Ordering::Acquire) + self.uncommited.get()) & mask) as usize;

        // Write an unused descriptor before publishing it through the tail.
        let buf_ring_entry = &mut self.as_slice_mut()[index];

        buf_ring_entry.set_addr(buf.as_ptr() as _);
        buf_ring_entry.set_len(len as _);
        buf_ring_entry.set_bid(bid);

        self.uncommited.update(|v| v + 1);

        if commit {
            self.commit();
        }
    }

    /// Publishes pending entries to the kernel by advancing the tail.
    fn commit(&self) {
        let to_commit = self.uncommited.get();
        if to_commit > 0 {
            self.uncommited.set(0);
            self.free.update(|v| v + to_commit as usize);
            self.atomic_tail().fetch_add(to_commit, Ordering::Release);
            trace!(entries = to_commit, "commited");
        }
    }

    pub(crate) fn incremental(&self) -> bool {
        self.incremental
    }

    /// The group ID on this runtime's `io_uring` instance.
    ///
    /// [`ProvidedBuffer::idx`] identifies a buffer within this group.
    pub fn id(&self) -> u16 {
        self.gid
    }

    /// Returns a buffer back to the ring of available buffers or releases it.
    fn release(&self, idx: u16) {
        let mut buffers = self.buffers.borrow_mut();
        let raw = &mut buffers[idx as usize];
        if raw.dec_refs() != 0 || raw.kernel_hold {
            trace!(bid = idx, address = ?raw.address, r = raw.owner_refs, k = raw.kernel_hold, "release hold");
            return;
        }

        // Reset the offset before recycling the payload or releasing its slot.
        raw.offset = 0;

        if self.free.get() < self.min_available as usize {
            // Recycle immediately while availability is below the configured threshold.
            self.add_buffer(raw.address, raw.len as _, idx as _, true);
            trace!(bid = idx, address = ?raw.address, r = raw.owner_refs, k = raw.kernel_hold, "buffer recycled");
        } else {
            // Release buffer and free the slot for future allocations.
            buffers.remove(idx as usize);
        }
    }

    pub(crate) fn allocate(&self) -> Result<u16, Error> {
        let mut buffers = self.buffers.borrow_mut();
        if buffers.len() >= self.entries as usize {
            return Err(Error::NoVacantSlots);
        }

        let address = allocate(self.buffer_size).map_err(Error::MapBuffer)?;

        let entry = buffers.vacant_entry();
        let key = entry.key();
        entry.insert(RawBuffer {
            address,
            len: self.buffer_size,
            owner_refs: 0,
            kernel_hold: false,
            offset: 0,
        });

        self.add_buffer(address, self.buffer_size as _, key as _, true);
        trace!(bid = key, address = ?address, "allocated");
        Ok(key as u16)
    }
}

impl Drop for BufferRing {
    fn drop(&mut self) {
        // Attempt to unregister before unmapping the descriptors.
        if let Err(err) = self.uring.unregister_buffers_ring(self.gid) {
            error!(
                "Failed to unregister provided buffer ring gid={}: {err}",
                self.gid
            );
        }

        // The address and size identify our mmap allocation.
        // TODO: If unregistering fails, preserve the mapping until the ring can no
        // longer access it. Allocation ownership alone does not prove that here.
        let _ = unsafe { munmap(self.ptr.as_ptr().cast(), self.size) };
    }
}

pub(crate) struct ProvidedBufferPool {
    uring: SharedRing,

    /// Buffer ring sets registered with `io_uring`.
    ///
    /// The outer index is `buffer_size.next_power_of_two().trailing_zeros()`.
    /// Rings in the same bucket can have different exact payload sizes.
    /// The bucket does not prove that an existing ring can satisfy a larger size request.
    rings: Vec<Vec<SharedBufferRing>>,

    free_gid: Vec<u16>,

    min_available: u16,
}

impl Debug for ProvidedBufferPool {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("ProvidedBufferPool")
            .field("groups", &self.rings)
            .field("free_gid", &self.free_gid)
            .finish()
    }
}

impl ProvidedBufferPool {
    pub(crate) fn with(uring: SharedRing, min_available: u16) -> Self {
        Self {
            uring,
            rings: vec![vec![]; MAX_CAPACITY_EXPONENT],
            free_gid: (0..MAX_RINGS).rev().collect(),
            min_available,
        }
    }

    pub(crate) fn add_ring(
        &mut self,
        buffer_size: usize,
        incremental: bool,
    ) -> Result<SharedBufferRing, Error> {
        let Some(gid) = self.free_gid.pop() else {
            return Err(Error::NoFreeGroupIds);
        };

        trace!(
            gid = gid,
            size = buffer_size,
            inc = incremental,
            "Register buffer ring"
        );
        let ring = match BufferRing::register(
            &self.uring,
            gid,
            buffer_size,
            incremental,
            self.min_available,
        ) {
            Ok(ring) => ring,
            Err(err) => {
                // Return the group ID to the pool when registration fails.
                self.free_gid.push(gid);
                return Err(err);
            }
        };

        let group = SharedBufferRing(Rc::new(ring));

        let groupc = group.clone();
        let power = buffer_size.next_power_of_two().trailing_zeros() as usize;
        self.rings[power].push(group);
        Ok(groupc)
    }

    pub(crate) fn rings(&self, size: usize) -> &[SharedBufferRing] {
        let power = size.next_power_of_two().trailing_zeros() as usize;
        if power >= self.rings.len() {
            return &[];
        }

        &self.rings[power]
    }
}

/// A shared handle to a receive buffer group on the current runtime.
///
/// This handle dereferences to [`BufferRing`]. Clone it to pass the same group
/// to several receive operations on one worker. Cloning neither copies the
/// buffers nor reserves one for each operation. The handle is local to the
/// runtime thread and cannot be sent to another worker.
///
/// ```
/// use arctic_rt::buffer::BufferRing;
/// use arctic_rt::{Result, acquire_provided_group, block_on};
///
/// fn main() -> Result<()> {
///     block_on(async {
///         let group = acquire_provided_group(4096)?;
///         let shared = group.clone();
///         let ring: &BufferRing = &shared;
///         assert_eq!(ring.id(), group.id());
///
///         drop(group);
///         println!("Still using group {}", shared.id());
///         Ok(())
///     })?
/// }
/// ```
///
/// A live handle does not guarantee that the group has a free buffer. See
/// [`ProvidedBuffer`] for receive examples and how to handle buffer pressure.
#[derive(Debug, Clone)]
pub struct SharedBufferRing(Rc<BufferRing>);

#[derive(Debug)]
struct RawBuffer {
    /// Base address of the buffer memory.
    address: NonNull<u8>,

    /// Size of the buffer in bytes.
    len: usize,

    /// Number of outstanding `ProvidedBuffer` views currently owned by the application.
    owner_refs: usize,

    /// Whether the kernel may still hold this buffer for completion (i.e. `IORING_CQE_F_BUF_MORE` observed for the current chunk).
    kernel_hold: bool,

    /// Bytes accounted for since the last allocation or recycle. Updated on every
    /// selected-buffer completion. Successive incremental CQEs use it as an offset.
    offset: usize,
}

impl RawBuffer {
    fn add_offset(&mut self, offset: usize) -> usize {
        let old = self.offset;
        self.offset += offset;
        old
    }

    fn dec_refs(&mut self) -> usize {
        let old = self.owner_refs;
        debug_assert!(old > 0, "owner_refs underflow: double release");
        self.owner_refs = old.saturating_sub(1);
        self.owner_refs
    }

    fn inc_refs(&mut self) {
        self.owner_refs += 1;
    }
}

impl Drop for RawBuffer {
    fn drop(&mut self) {
        deallocate(self.address, self.len);
        trace!(address = ?self.address, r = self.owner_refs, k = self.kernel_hold, "buffer released");
    }
}

impl SharedBufferRing {
    /// Create a view for a selected buffer ID and the byte count reported by a CQE.
    ///
    /// `kernel` is the CQE's `BUF_MORE` flag. The new range starts at the buffer's
    /// previous consumed offset. The ID and byte range must correspond to an
    /// allocated buffer selected by the kernel.
    ///
    /// Dropping the last application view recycles or releases the payload only
    /// once the kernel hold is clear.
    pub(crate) fn take(&self, idx: u16, len: usize, kernel: bool) -> ProvidedBuffer {
        // TODO: Validate the selected ID and checked offset + len against the
        // allocation before pointer arithmetic. This completion path trusts them.
        let mut buffers = self.buffers.borrow_mut();
        let raw = &mut buffers[idx as usize];
        raw.kernel_hold = kernel;
        raw.inc_refs();

        let start = raw.add_offset(len);
        let address = unsafe { raw.address.add(start) };
        if start == 0 {
            self.free.update(|v| v.saturating_sub(1));
        }

        trace!(id = idx, original = ?raw.address, address = ?address, r = raw.owner_refs, k = raw.kernel_hold, "hold");
        ProvidedBuffer {
            bid: idx,
            address,
            len,
            ring: self.clone(),
        }
    }
}

impl Deref for SharedBufferRing {
    type Target = BufferRing;

    fn deref(&self) -> &Self::Target {
        &self.0
    }
}

/// An owned view of the bytes received into a buffer selected by the kernel.
///
/// Call [`crate::acquire_provided_group`] to get a [`SharedBufferRing`]. Pass
/// the group to a receive operation instead of supplying a destination buffer.
/// When data arrives, `io_uring` selects an available buffer from the group.
/// The resulting view covers only the bytes reported by that completion.
///
/// # When to use provided buffers
///
/// - **Many idle TCP connections.** Pending receives can share a group instead
///   of reserving a full receive buffer for every connection. Memory demand
///   depends more on concurrent traffic and how long you retain received data.
/// - **Proxies and protocol parsers.** Forward a view directly or split it with
///   [`SplitBuffer::split_off`] to process a header and body without copying.
///   A TCP receive is a byte range, not necessarily a complete protocol frame.
/// - **Busy sockets.** A multishot receive can deliver several buffers from
///   one submission, reducing the need to submit a new receive for each chunk.
///
/// Unlike [`FixedBuffer`](crate::buffer::FixedBuffer), this mechanism registers
/// a ring of descriptors, not the payload pages as fixed memory. It optimizes
/// buffer selection and reuse, not page pinning. It does not make receives
/// zero-copy. Use a fixed buffer when you need to choose the memory up front
/// and submit an operation that uses its registration index.
///
/// # Echo a UDP datagram
///
/// [`Op::recv_provided`](crate::op::Op::recv_provided) returns a byte count
/// and an optional view. A zero-byte completion may have no selected buffer.
/// On TCP, zero bytes indicate EOF. On UDP, an empty datagram is valid.
/// This example sends a known, nonempty datagram that fits in the buffer.
///
/// ```
/// use arctic_rt::io::UdpSocket;
/// use arctic_rt::io::traits::Device;
/// use arctic_rt::op::Op;
/// use arctic_rt::{Result, acquire_provided_group, block_on};
///
/// fn main() -> Result<()> {
///     block_on(async {
///         let addr = ([127, 0, 0, 1], 0).into();
///         let server = UdpSocket::bind(addr).await?;
///         let client = UdpSocket::bind(addr).await?;
///         server.connect(client.local_addr()?).await?;
///         client.connect(server.local_addr()?).await?;
///
///         let group = acquire_provided_group(2048)?;
///         let (sent, _) = client.send(b"ping".to_vec()).await?;
///         assert_eq!(sent?, 4);
///
///         let (n, selected) = Op::recv_provided(server.fd(), group).await??;
///         let payload = selected.expect("nonempty datagram");
///         assert_eq!(payload.len(), n);
///         let (sent, payload) = server.send(payload).await?;
///         assert_eq!(sent?, n);
///         drop(payload);
///
///         let (received, reply) = client.recv(vec![0; 4]).await?;
///         assert_eq!(received?, 4);
///         assert_eq!(reply, b"ping");
///         Ok(())
///     })?
/// }
/// ```
///
/// # Receive multiple TCP chunks with one submission
///
/// [`Op::recv_multi`](crate::op::Op::recv_multi) returns a stream. This server
/// counts bytes from one client until that submission ends. Each iteration
/// drops its view before waiting for the next chunk.
///
/// ```no_run
/// use arctic_rt::io::TcpListener;
/// use arctic_rt::io::traits::Device;
/// use arctic_rt::op::Op;
/// use arctic_rt::{Result, Runtime, acquire_provided_group};
/// use futures::StreamExt;
///
/// fn main() -> Result<()> {
///     let runtime = Runtime::builder().provided_buffers_min_available(32).build()?;
///
///     runtime.block_on(async {
///         let listener = TcpListener::bind(([127, 0, 0, 1], 8080).into(), 128).await?;
///         let (stream, _) = listener.accept().await?;
///         let group = acquire_provided_group(16 * 1024)?;
///         let mut chunks = Op::recv_multi(stream.fd(), group, 0)?;
///         let mut total = 0_u64;
///
///         while let Some(result) = chunks.next().await {
///             let chunk = result??;
///             total += chunk.len() as u64;
///         }
///
///         println!("Received {total} bytes");
///         Ok(())
///     })?
/// }
/// ```
///
/// # Incremental provided buffers
///
/// Linux 6.12 introduced incremental buffer consumption (`IOU_PBUF_RING_INC`).
/// Arctic probes for support and enables it automatically when registering a
/// group. If the probe reports no support, Arctic registers an ordinary buffer
/// ring instead. No builder option or change to the receive call is needed.
///
/// Normally, a short receive consumes a whole ring entry. In incremental mode,
/// the kernel can keep the unused suffix for later receives. For example, two
/// reads of 100 and 60 bytes can yield views of `0..100` and `100..160` in
/// the same 4 KiB allocation. `IORING_CQE_F_BUF_MORE` tells Arctic that the
/// kernel still holds the suffix. Each view exposes only its own bytes.
///
/// This works well for small, frequent TCP reads such as heartbeats, RPC
/// requests, and telemetry records. More completions can fit in the same
/// storage, so Arctic needs to replenish ring entries less often. The benefit
/// is smaller when most reads fill a buffer. Keeping a small view for a long
/// time can also delay recycling the entire allocation.
///
/// Incremental and multishot receives are independent. Incremental mode lets
/// multiple completions share an allocation. Multishot mode lets one submission
/// produce multiple completions. You can use either optimization or both.
///
/// ## Observe two short reads on one TCP connection
///
/// Send the second byte only after receiving the first so TCP cannot deliver
/// both in one read. Acquire the group before each receive so Arctic can add
/// storage if the first view still occupies the only ordinary buffer.
///
/// ```
/// use arctic_rt::io::traits::Device;
/// use arctic_rt::io::{TcpListener, TcpStream};
/// use arctic_rt::op::Op;
/// use arctic_rt::{Result, acquire_provided_group, block_on};
///
/// fn main() -> Result<()> {
///     block_on(async {
///         let listener = TcpListener::bind(([127, 0, 0, 1], 0).into(), 16).await?;
///         let client = TcpStream::connect(listener.local_addr()?).await?;
///         let (server, _) = listener.accept().await?;
///         let mut views = Vec::new();
///
///         for byte in [b'A', b'B'] {
///             let (sent, _) = Op::send(client.fd(), vec![byte], libc::MSG_NOSIGNAL).await?;
///             assert_eq!(sent?, 1);
///
///             let group = acquire_provided_group(4096)?;
///             let (n, selected) = Op::recv_provided(server.fd(), group).await??;
///             assert_eq!(n, 1);
///             views.push(selected.expect("one byte received"));
///         }
///
///         let first = &views[0];
///         let second = &views[1];
///         assert_eq!(first.as_ref(), b"A");
///         assert_eq!(second.as_ref(), b"B");
///
///         if first.ring().id() == second.ring().id() && first.idx() == second.idx() {
///             println!("Both reads used different ranges of the same buffer");
///         }
///
///         Ok(())
///     })?
/// }
/// ```
///
/// Both views remain live during the comparison. Once a view is dropped, its
/// ID can be recycled, so matching IDs alone would not prove incremental use.
/// Correctness must not depend on the kernel selecting the same buffer twice.
///
/// # Recycling and buffer pressure
///
/// You can drop a view while the kernel still holds the unused suffix. Arctic
/// recycles or frees the allocation only after the kernel and all application
/// views release it.
///
/// [`Builder::provided_buffers_min_available`](crate::Builder::provided_buffers_min_available)
/// controls recycling, not preallocation. When fewer than the configured number
/// of buffers are available, Arctic returns a released buffer to the ring.
/// Otherwise it frees the allocation. The default threshold is 128.
///
/// If the kernel cannot select a buffer, a receive can fail with `ENOBUFS`.
/// Bound queues of pending views and release processed data promptly. If a
/// multishot receive ends because the group ran dry, acquire a group with
/// available storage and submit a new receive.
#[derive(Debug)]
pub struct ProvidedBuffer {
    /// Index of the buffer within its group.
    bid: u16,

    /// Start of this view within the payload allocation.
    address: NonNull<u8>,

    /// Number of bytes in this view.
    len: usize,

    /// Owning buffer group.
    ring: SharedBufferRing,
}

impl ProvidedBuffer {
    /// The buffer ID within this group. Incremental views can share an ID.
    #[inline]
    pub fn idx(&self) -> u16 {
        self.bid
    }

    /// The group from which the kernel selected this buffer.
    #[inline]
    pub fn ring(&self) -> &SharedBufferRing {
        &self.ring
    }

    pub fn is_empty(&self) -> bool {
        self.as_ref().is_empty()
    }

    pub fn len(&self) -> usize {
        self.as_ref().len()
    }

    // TODO: Separate immutable and mutable provided buffers, like Bytes/BytesMut.
    /// Clone this exact byte range, sharing the underlying payload allocation.
    ///
    /// The kernel may still hold a disjoint, unused region of the payload. Cloning
    /// does not extend the view to include bytes from later completions.
    ///
    /// # Safety
    ///
    /// The caller must prevent overlapping mutable access and reads that conflict
    /// with writes through another view of the same bytes.
    pub unsafe fn clone(&self) -> ProvidedBuffer {
        self.ring.buffers.borrow_mut()[self.bid as usize].inc_refs();
        ProvidedBuffer {
            bid: self.bid,
            address: self.address,
            len: self.len,
            ring: self.ring.clone(),
        }
    }
}

impl Drop for ProvidedBuffer {
    fn drop(&mut self) {
        self.ring.release(self.bid);
    }
}

impl AsRef<[u8]> for ProvidedBuffer {
    fn as_ref(&self) -> &[u8] {
        as_slice(self.address, 0, self.len)
    }
}

impl AsMut<[u8]> for ProvidedBuffer {
    fn as_mut(&mut self) -> &mut [u8] {
        as_mut_slice(self.address, 0, self.len)
    }
}

impl IOBuffer for ProvidedBuffer {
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

impl IOBufferMut for ProvidedBuffer {
    fn as_mut_ptr(&mut self) -> *mut u8 {
        self.as_mut().as_mut_ptr()
    }
}

impl Buf for ProvidedBuffer {
    fn advance(&mut self, cnt: usize) {
        self.address = unsafe { self.address.add(cnt) };
        self.len -= cnt;
    }

    fn remaining(&self) -> usize {
        self.len
    }

    fn chunk(&self) -> &[u8] {
        as_slice(self.address, 0, self.len)
    }
}

impl SplitBuffer for ProvidedBuffer {
    fn split_off(&mut self, at: usize) -> Self {
        assert!(
            at <= self.len(),
            "split_off out of bounds: {:?} <= {:?}",
            at,
            self.len(),
        );

        self.ring.buffers.borrow_mut()[self.bid as usize].inc_refs();

        let len = self.len - at;
        self.len = at;

        ProvidedBuffer {
            bid: self.bid,
            address: unsafe { self.address.add(at) },
            len,
            ring: self.ring.clone(),
        }
    }
}

#[derive(Debug, thiserror::Error)]
pub enum Error {
    #[error("Failed to map provided buffer ring: {0}")]
    MapRing(#[source] Errno),
    #[error("Failed to allocate provided buffer: {0}")]
    MapBuffer(#[source] Errno),
    #[error("Failed to register provided buffer ring: {0}")]
    RegisterRing(#[source] io::Error),
    #[error("No vacant slots to allocate a provided buffer")]
    NoVacantSlots,
    #[error("No free provided buffer group IDs")]
    NoFreeGroupIds,
}
