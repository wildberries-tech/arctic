use std::alloc::{GlobalAlloc, Layout, System};
use std::cell::{Cell, RefCell};
use std::fs;
use std::time::{Duration, Instant};

use crate::artifacts::{criterion_home, runtime_version};
use crate::results::{Batch, Metric, ResultRow, series};

#[derive(Clone, Copy, Default)]
struct Heap {
    calls: usize,
    bytes: usize,
    live: isize,
    peak: isize,
}

thread_local! {
    // Keep thread-local storage const-initialized and free of destructors to avoid recursive
    // allocations inside the global allocator.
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
    pub elapsed: Duration,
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

thread_local! {
    static ROWS: RefCell<Vec<ResultRow>> = const { RefCell::new(Vec::new()) };
}

// Publish only completed runs. Keep file I/O outside the executor and measured batches.
pub fn save(name: &str) {
    let batch = Batch {
        suite: env!("CARGO_CRATE_NAME").into(),
        profile: crate::profile::Profile::from_env().name().into(),
        runtime: name.into(),
        runtime_version: runtime_version(name).map(str::to_owned),
        results: ROWS.with(RefCell::take),
    };

    let dir = criterion_home()
        .join("arctic-data")
        .join(&batch.profile)
        .join(&batch.suite);

    fs::create_dir_all(&dir).expect("create benchmark data directory");
    let tmp = dir.join(format!("{name}.{}.tmp", std::process::id()));
    fs::write(&tmp, serde_json::to_vec_pretty(&batch).unwrap()).expect("write benchmark results");
    fs::rename(tmp, dir.join(format!("{name}.json"))).expect("publish benchmark results");
}

#[allow(dead_code)] // Only the timer benchmark records signed errors.
pub fn accuracy(name: &str, ms: u64, errors: &[i128; 10]) {
    let median_us = (errors[4] + errors[5]) as f64 / 2000.;
    let min_us = errors[0] as f64 / 1000.;
    let max_us = errors[9] as f64 / 1000.;
    let early = errors.iter().filter(|&&e| e < 0).count();
    let samples = errors.len();

    println!(
        "{name:<12} accuracy/{ms}ms  error (µs): min={min_us:.2} median={median_us:.2} max={max_us:.2} early={early}/{samples}"
    );

    ROWS.with_borrow_mut(|rows| {
        rows.push(ResultRow {
            scenario: format!("accuracy/{ms}ms"),
            metric: Metric::Accuracy {
                median_us,
                min_us,
                max_us,
                early,
                samples,
            },
        })
    });
}

pub fn header() {
    println!(
        "{:<13} {:<20} {:>10} {:>14} {:>12} {:>12} {:>12}",
        "runtime", "scenario/count", "ns/op", "ops/sec", "allocs/op", "bytes/op", "peak Δ B"
    );
}

pub fn print(name: &str, scenario: &str, ops: usize, elapsed: Duration, memory: Sample) {
    let heap = memory.heap;
    let ops = ops as f64;
    let ns = elapsed.as_secs_f64() * 1e9 / ops;

    ROWS.with_borrow_mut(|rows| {
        rows.push(ResultRow {
            scenario: scenario.into(),
            metric: Metric::Timing {
                ns,
                allocs: heap.calls as f64 / ops,
                bytes: heap.bytes as f64 / ops,
                peak: heap.peak,
            },
        })
    });

    let (name, scenario) = series(name, scenario);

    println!(
        "{name:<13} {scenario:<20} {ns:>10.2} {:>14.0} {:>12.4} {:>12.2} {:>12}",
        1e9 / ns,
        heap.calls as f64 / ops,
        heap.bytes as f64 / ops,
        heap.peak
    );
}
