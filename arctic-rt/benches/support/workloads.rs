use std::hint::black_box;
use std::time::{Duration, Instant};

use criterion::{BenchmarkGroup, BenchmarkId, Criterion, Throughput, measurement::WallTime};
use futures::channel::mpsc;
use futures::{SinkExt, StreamExt};

use super::{BenchRuntime, Profile, StartGate, for_each_runtime, spawn_gated, yield_once};

const TASK_COUNTS: &[usize] = &[1, 32, 256, 1024, 10_000];
const YIELDS: u64 = 32;
const ROUND_TRIPS: u64 = 1024;

pub fn tasks(c: &mut Criterion) {
    let profile = Profile::from_env().name();
    let mut group = c.benchmark_group(format!("spawn_join/{profile}"));
    for_each_runtime!(spawn_benches, &mut group);
    group.finish();

    let mut group = c.benchmark_group(format!("yield/{profile}"));
    for_each_runtime!(yield_benches, &mut group);
    group.finish();
}

fn spawn_benches<R: BenchRuntime>(group: &mut BenchmarkGroup<'_, WallTime>, runtime: &R, _: &str) {
    for &tasks in TASK_COUNTS {
        group.throughput(Throughput::Elements(tasks as u64));
        group.bench_with_input(BenchmarkId::new(R::NAME, tasks), &tasks, |b, &tasks| {
            b.iter_custom(|iters| {
                let started = Instant::now();
                runtime.block_on(async {
                    for _ in 0..iters {
                        let mut handles = Vec::with_capacity(tasks);
                        for i in 0..tasks {
                            handles.push(R::spawn(async move { black_box(i as u64) }));
                        }
                        let mut sum = 0;
                        for handle in handles {
                            sum += handle.await;
                        }
                        assert_eq!(sum, (tasks as u64) * (tasks as u64 - 1) / 2);
                        black_box(sum);
                    }
                });
                started.elapsed()
            });
        });
    }
}

fn yield_benches<R: BenchRuntime>(group: &mut BenchmarkGroup<'_, WallTime>, runtime: &R, _: &str) {
    for &tasks in TASK_COUNTS {
        group.throughput(Throughput::Elements(tasks as u64 * YIELDS));
        group.bench_with_input(BenchmarkId::new(R::NAME, tasks), &tasks, |b, &tasks| {
            b.iter_custom(|iters| runtime.block_on(yields::<R>(tasks, iters)));
        });
    }
}

async fn yields<R: BenchRuntime>(tasks: usize, iters: u64) -> Duration {
    let steps = YIELDS.checked_mul(iters).expect("iteration overflow");
    let mut gate = StartGate::default();
    let mut handles = Vec::with_capacity(tasks);
    for _ in 0..tasks {
        handles.push(spawn_gated::<R, _>(&mut gate, async move {
            for _ in 0..steps {
                yield_once().await;
            }
            steps
        }));
    }
    gate.ready().await;
    let started = Instant::now();
    gate.start();
    let mut completed = 0;
    for handle in handles {
        completed += handle.await;
    }
    let elapsed = started.elapsed();
    assert_eq!(completed, steps * tasks as u64);
    elapsed
}

pub fn handoff(c: &mut Criterion) {
    let profile = Profile::from_env().name();
    let mut group = c.benchmark_group(format!("handoff/{profile}"));
    group.throughput(Throughput::Elements(ROUND_TRIPS));
    for_each_runtime!(handoff_bench, &mut group);
    group.finish();
}

fn handoff_bench<R: BenchRuntime>(group: &mut BenchmarkGroup<'_, WallTime>, runtime: &R, _: &str) {
    group.bench_function(BenchmarkId::new(R::NAME, "2tasks"), |b| {
        b.iter_custom(|iters| runtime.block_on(ping_pong::<R>(iters)));
    });
}

async fn ping_pong<R: BenchRuntime>(iters: u64) -> Duration {
    let rounds = ROUND_TRIPS.checked_mul(iters).expect("iteration overflow");
    let (mut request_tx, mut request_rx) = mpsc::channel::<u64>(1);
    let (mut reply_tx, mut reply_rx) = mpsc::channel::<u64>(1);
    let mut gate = StartGate::default();
    let client = spawn_gated::<R, _>(&mut gate, async move {
        for i in 0..rounds {
            request_tx.send(i).await.expect("request channel closed");
            assert_eq!(reply_rx.next().await, Some(i));
        }
    });
    let server = spawn_gated::<R, _>(&mut gate, async move {
        for i in 0..rounds {
            assert_eq!(request_rx.next().await, Some(i));
            reply_tx.send(i).await.expect("reply channel closed");
        }
    });
    gate.ready().await;
    let started = Instant::now();
    gate.start();
    client.await;
    server.await;
    started.elapsed()
}
