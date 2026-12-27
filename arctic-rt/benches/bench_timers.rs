//! # Timer microbenchmarks
//!
//! ```sh
//! cargo bench -p arctic-rt --bench bench_timers
//! RUNTIME_BENCH_RUNTIMES=arctic-wheel,tokio cargo bench -p arctic-rt --bench bench_timers
//! ```
//!
//! Each configuration runs in a separate process. `arctic` selects all three backends:
//! `arctic-uring` (IoUring), `arctic-btree` (BTreeMap), `arctic-wheel` (default TimeWheel,
//! including its overflow map). Other choices are `tokio`, `tokio-uring` (Tokio timers), `compio`,
//! `glommio`, `monoio` and `smol`.
//!
//! - `create/N`: construct and first-poll 1k, 10k, 100k or 1M timers in one pinned array,
//!   distributing deadlines over 1,000 millisecond slots starting at +2 s.
//! - `cancel/N`: drop the entire registered batch before the first deadline.
//!   This measures cancellation requests, not deferred cleanup or kernel completions.
//! - `expire/10000`: register 10k timers with one target deadline (+50 ms), then measure from that
//!   deadline until all futures complete. All timers share one task waker. No per-timer task
//!   spawning or network I/O is involved.
//! - `accuracy`: signed wake-up error in µs (actual minus requested delay) for ten sequential waits
//!   at each of 1 ms, 10 ms, 100 ms and 1 s. Negative means early.
//!
//! Batch timings are medians of five runs, normalized per timer. A separate pass counts Rust
//! allocations and requested bytes per timer, plus peak net live-byte increase per batch
//! on the executor thread. This includes the array for creation but excludes kernel memory,
//! other threads and previously allocated storage.

#[path = "support/metrics.rs"]
mod metrics;
#[path = "support/profile.rs"]
mod profile;

use std::future::poll_fn;
use std::pin::Pin;
use std::process::Command;
use std::task::Poll;
use std::time::{Duration, Instant};

use arctic_rt::time::{TimeoutBackendConfig, Timer};
use metrics::{Measurement, Sample};
use profile::Profile;

const RUNTIMES: &str = "arctic,tokio,tokio-uring,compio,glommio,monoio,smol";
const ARCTIC: [&str; 3] = ["arctic-uring", "arctic-btree", "arctic-wheel"];
const COUNTS: [usize; 4] = [1_000, 10_000, 100_000, 1_000_000];
const BURST: usize = 10_000;
const RUNS: usize = 5;

fn main() {
    if let Ok(name) = std::env::var("ARCTIC_TIMER_BENCH_CHILD") {
        return dispatch(&name);
    }

    Profile::from_env().describe();

    println!(
        "{:<12} {:<15} {:>10} {:>14} {:>12} {:>12} {:>12}",
        "runtime", "scenario/count", "ns/op", "ops/sec", "allocs/op", "bytes/op", "peak Δ B"
    );

    let names = std::env::var("RUNTIME_BENCH_RUNTIMES").unwrap_or_else(|_| RUNTIMES.into());
    let mut failed = false;

    for name in names.split(',').map(str::trim) {
        let variants = if name == "arctic" {
            &ARCTIC[..]
        } else {
            std::slice::from_ref(&name)
        };

        // Run each benchmark in isolated process.
        for variant in variants {
            let status = Command::new(std::env::current_exe().unwrap())
                .env("ARCTIC_TIMER_BENCH_CHILD", variant)
                .status()
                .expect("run timer benchmark");

            if !status.success() {
                eprintln!("{variant} failed: {status}");
                failed = true;
            }
        }
    }

    if failed {
        std::process::exit(1);
    }
}

fn dispatch(name: &str) {
    let profile = Profile::from_env();
    let tokio_timer = |at: Instant| tokio::time::sleep_until(at.into());

    match name {
        "arctic-uring" | "arctic-btree" | "arctic-wheel" => {
            let config = match name {
                "arctic-uring" => TimeoutBackendConfig::IoUring,
                "arctic-btree" => TimeoutBackendConfig::BtreeMap,
                _ => TimeoutBackendConfig::TimeWheel(Default::default()),
            };

            profile
                .arctic()
                .timeout_backend(config)
                .build()
                .expect("build arctic")
                .block_on(run(name, |at| async move {
                    Timer::until(at)
                        .expect("create timer")
                        .await
                        .expect("timer failed");
                }))
                .expect("run arctic");
        }
        "tokio" => profile
            .tokio()
            .enable_time()
            .build()
            .expect("build tokio")
            .block_on(run(name, tokio_timer)),
        "tokio-uring" => profile.tokio_uring().start(run(name, tokio_timer)),
        "compio" => profile
            .compio()
            .block_on(run(name, compio::time::sleep_until)),
        "glommio" => profile
            .glommio()
            .make()
            .expect("build glommio")
            .run(run(name, |at| {
                glommio::timer::Timer::new(at.saturating_duration_since(Instant::now()))
            })),
        "monoio" => profile
            .monoio()
            .enable_timer()
            .build()
            .expect("build monoio")
            .block_on(run(name, |at| monoio::time::sleep_until(at.into()))),
        "smol" => smol::block_on(run(name, smol::Timer::at)),
        _ => panic!("unknown runtime {name:?}; expected {RUNTIMES} or {ARCTIC:?}"),
    }
}

async fn run<F: Future>(name: &str, timer: impl Fn(Instant) -> F) {
    timer(Instant::now() + Duration::from_millis(1)).await;

    for count in COUNTS {
        let (create_mem, cancel_mem) = lifecycle(&timer, count, true).await;
        let mut creation = [Duration::ZERO; RUNS];
        let mut cancellation = [Duration::ZERO; RUNS];

        for i in 0..RUNS {
            let (create, cancel) = lifecycle(&timer, count, false).await;
            creation[i] = create.elapsed;
            cancellation[i] = cancel.elapsed;
        }

        creation.sort_unstable();
        cancellation.sort_unstable();

        metrics::print(
            name,
            &format!("create/{count}"),
            count,
            creation[RUNS / 2],
            create_mem,
        );

        metrics::print(
            name,
            &format!("cancel/{count}"),
            count,
            cancellation[RUNS / 2],
            cancel_mem,
        );
    }

    let mut bursts = [Duration::ZERO; RUNS];

    for burst in &mut bursts {
        *burst = expiration(&timer, false).await.elapsed;
    }

    bursts.sort_unstable();
    let memory = expiration(&timer, true).await;

    metrics::print(
        name,
        &format!("expire/{BURST}"),
        BURST,
        bursts[RUNS / 2],
        memory,
    );

    for ms in [1, 10, 100, 1000] {
        accuracy(name, &timer, ms).await;
    }
}

// SAFETY: pinning the boxed slice fixes every element in place. Only pinned  references escape,
// and dropping the slice destroys all elements in place.
fn pinned<F>(timers: Pin<&mut [F]>) -> impl Iterator<Item = Pin<&mut F>> {
    unsafe {
        timers
            .get_unchecked_mut()
            .iter_mut()
            .map(|t| Pin::new_unchecked(t))
    }
}

async fn arm<F: Future>(mut timers: Pin<&mut [F]>) {
    poll_fn(|cx| {
        for timer in pinned(timers.as_mut()) {
            assert!(
                timer.poll(cx).is_pending(),
                "timer expired during registration"
            );
        }

        Poll::Ready(())
    })
    .await;
}

async fn lifecycle<F: Future>(
    timer: &impl Fn(Instant) -> F,
    count: usize,
    memory: bool,
) -> (Sample, Sample) {
    // Spread deadlines across 1000 slots inside the default Arctic wheel horizon.
    let first = Instant::now() + Duration::from_secs(2);
    let create = Measurement::start(memory);

    let mut timers = Box::into_pin(
        (0..count)
            .map(|i| timer(first + Duration::from_millis((i % 1000) as u64)))
            .collect::<Box<[_]>>(),
    );

    arm(timers.as_mut()).await;
    let create = create.finish();
    assert!(Instant::now() < first, "batch exceeded timer deadline");
    let cancel = Measurement::start(memory);
    drop(timers);
    let cancel = cancel.finish();
    assert!(Instant::now() < first, "timers expired during cancellation");

    // Let the driver process deferred cancellations outside both measurements.
    timer(Instant::now() + Duration::from_millis(1)).await;
    (create, cancel)
}

async fn expiration<F: Future>(timer: &impl Fn(Instant) -> F, memory: bool) -> Sample {
    let deadline = Instant::now() + Duration::from_millis(50);
    let mut timers = Box::into_pin((0..BURST).map(|_| timer(deadline)).collect::<Box<[_]>>());
    arm(timers.as_mut()).await;
    assert!(Instant::now() < deadline, "burst exceeded timer deadline");
    let measurement = Measurement::start(memory);

    for timer in pinned(timers.as_mut()) {
        timer.await;
    }

    let mut result = measurement.finish();
    result.elapsed = deadline.elapsed();
    result
}

async fn accuracy<F: Future>(name: &str, timer: &impl Fn(Instant) -> F, ms: u64) {
    let mut errors = [0i128; 10];
    let delay = Duration::from_millis(ms);

    for error in &mut errors {
        let start = Instant::now();
        timer(start + delay).await;
        *error = start.elapsed().as_nanos() as i128 - delay.as_nanos() as i128;
    }

    errors.sort_unstable();

    println!(
        "{name:<12} accuracy/{ms}ms  error (µs): min={:.2} median={:.2} max={:.2} early={}/{}",
        errors[0] as f64 / 1000.,
        (errors[4] + errors[5]) as f64 / 2000.,
        errors[9] as f64 / 1000.,
        errors.iter().filter(|&&e| e < 0).count(),
        errors.len()
    );
}
