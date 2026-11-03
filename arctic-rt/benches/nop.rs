use std::cell::RefCell;
use std::hint::black_box;
use std::num::NonZeroU32;
use std::rc::Rc;
use std::time::{Duration, Instant};

use arctic_rt::IoUringOptions;
use arctic_rt::op::Op;
use arctic_rt::runtime::{Builder, Runtime};
use criterion::async_executor::AsyncExecutor;
use criterion::{BenchmarkId, Criterion, criterion_group, criterion_main};
use tokio::sync::Barrier;

const TASK_COUNTS: &[usize] = &[1, 10, 100, 1000];
const TOTAL_NOPS: usize = 1_000_000;
const URING_BUFFER_ENTRIES: NonZeroU32 = NonZeroU32::new(1024).expect("non-zero");

struct RuntimeDecorator(Runtime);

impl RuntimeDecorator {
    fn new() -> Self {
        let rt = Builder::new()
            .io_uring(IoUringOptions {
                buffer_entries: URING_BUFFER_ENTRIES,
                ..Default::default()
            })
            .build()
            .expect("runtime");

        Self(rt)
    }
}

impl AsyncExecutor for &RuntimeDecorator {
    fn block_on<T>(&self, future: impl Future<Output = T>) -> T {
        self.0.block_on(future).expect("block on")
    }
}

fn bench_nop_arctic(c: &mut Criterion) {
    let rt = RuntimeDecorator::new();
    let mut group = c.benchmark_group("nop_arctic");

    for tasks_count in TASK_COUNTS.iter().copied() {
        group.bench_function(BenchmarkId::from_parameter(tasks_count), |b| {
            b.to_async(&rt).iter_custom(|iters| async move {
                let nops_per_task = TOTAL_NOPS / tasks_count;
                let total_duration = Rc::new(RefCell::new(Duration::ZERO));

                for _ in 0..iters {
                    let mut join_handles = Vec::with_capacity(tasks_count);
                    let barrier = Rc::new(Barrier::new(tasks_count));

                    for _ in 0..tasks_count {
                        let barrier = Rc::clone(&barrier);
                        let total_duration = Rc::clone(&total_duration);

                        let join_handle = arctic_rt::spawn(async move {
                            barrier.wait().await;

                            for _ in 0..nops_per_task {
                                let started_at = Instant::now();
                                black_box(Op::nop().await.expect("await nop").expect("nop"));
                                let elapsed = started_at.elapsed();
                                *total_duration.borrow_mut() += elapsed;
                            }
                        })
                        .expect("spawn");

                        join_handles.push(join_handle);
                    }

                    for join_handle in join_handles {
                        join_handle.await.expect("join");
                    }
                }

                Rc::into_inner(total_duration)
                    .expect("single reference")
                    .into_inner()
            });
        });
    }

    group.finish()
}

criterion_group!(benches, bench_nop_arctic);
criterion_main!(benches);
