use std::alloc::{GlobalAlloc, Layout, System};
use std::cell::Cell;
use std::time::{Duration, Instant};

#[derive(Clone, Copy, Default)]
struct Heap {
    calls: usize,
    bytes: usize,
    live: isize,
    peak: isize,
}

thread_local! {
    // Keep thread-local storage const-initialized and free of destructors
    // to avoid recursive allocations inside the global allocator.
    static ACTIVE: Cell<Option<Heap>> = const { Cell::new(None) };
}

fn record(old: usize, new: usize) {
    ACTIVE.with(|slot| {
        if let Some(mut heap) = slot.get() {
            heap.calls += usize::from(new != 0);
            heap.bytes += new;

            // Frees can refer to objects allocated before the measurement.
            heap.live += new as isize - old as isize;
            heap.peak = heap.peak.max(heap.live);
            slot.set(Some(heap));
        }
    });
}

#[global_allocator]
static ALLOCATOR: Tracking = Tracking;
struct Tracking;

// SAFETY: all operations forward the original pointer and layout to System.
unsafe impl GlobalAlloc for Tracking {
    unsafe fn alloc(&self, layout: Layout) -> *mut u8 {
        let ptr = unsafe { System.alloc(layout) };

        if !ptr.is_null() {
            record(0, layout.size());
        }

        ptr
    }

    unsafe fn alloc_zeroed(&self, layout: Layout) -> *mut u8 {
        let ptr = unsafe { System.alloc_zeroed(layout) };

        if !ptr.is_null() {
            record(0, layout.size());
        }

        ptr
    }

    unsafe fn dealloc(&self, ptr: *mut u8, layout: Layout) {
        unsafe { System.dealloc(ptr, layout) };
        record(layout.size(), 0);
    }

    unsafe fn realloc(&self, ptr: *mut u8, layout: Layout, size: usize) -> *mut u8 {
        let result = unsafe { System.realloc(ptr, layout, size) };

        if !result.is_null() {
            record(layout.size(), size);
        }

        result
    }
}

#[derive(Default)]
pub struct Sample {
    elapsed: Duration,
    heap: Heap,
}

pub struct Measurement(Option<Instant>);

impl Measurement {
    pub fn start(memory: bool) -> Self {
        if memory {
            ACTIVE.with(|slot| slot.set(Some(Heap::default())));
            Self(None)
        } else {
            Self(Some(Instant::now()))
        }
    }

    pub fn finish(self) -> Sample {
        match self.0 {
            Some(start) => Sample {
                elapsed: start.elapsed(),
                ..Sample::default()
            },
            None => Sample {
                heap: ACTIVE.with(Cell::take).unwrap(),
                ..Sample::default()
            },
        }
    }
}

pub async fn report<F: Future<Output = Sample>>(
    name: &str,
    scenario: &str,
    ops: usize,
    mut batch: impl FnMut(bool) -> F,
) {
    for _ in 0..5 {
        batch(false).await;
    }

    let mut times = [Duration::ZERO; 31];

    for time in &mut times {
        *time = batch(false).await.elapsed;
    }

    times.sort_unstable();
    let heap = batch(true).await.heap;
    let ops = ops as f64;
    let ns = times[times.len() / 2].as_secs_f64() * 1e9 / ops;

    println!(
        "{name:<12} {scenario:<15} {ns:>10.2} {:>14.0} {:>12.4} {:>12.2} {:>12}",
        1e9 / ns,
        heap.calls as f64 / ops,
        heap.bytes as f64 / ops,
        heap.peak
    );
}
