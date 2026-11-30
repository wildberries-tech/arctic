use std::time::{Duration, Instant};

use arctic_rt::Runtime;
use arctic_rt::io_uring::types::TimeoutFlags;
use arctic_rt::op::Op;
use arctic_rt::time::{TimeWheelConfig, TimeoutBackendConfig, TimeoutExt, Timer};
use futures::FutureExt;
use test_case::test_case;
use testresult::TestResult;

#[arctic_macros::test]
async fn op_timeout_completes_on_expiry() -> TestResult<()> {
    for flags in [TimeoutFlags::empty(), TimeoutFlags::ETIME_SUCCESS] {
        Op::timeout(Duration::from_millis(1).into(), 0, flags).await??;
    }
    Ok(())
}

#[arctic_macros::test]
async fn one_sleep() -> TestResult<()> {
    let start = Instant::now();
    Timer::after(Duration::from_secs(1))?.await?;
    let elapsed = Instant::now() - start;
    assert!(elapsed >= Duration::from_millis(1000));
    assert!(elapsed <= Duration::from_millis(1100));
    Ok(())
}

#[arctic_macros::test]
async fn select_two_sleep() {
    let start = Instant::now();

    let sleep1 = Timer::after(Duration::from_secs(1)).expect("sleep");
    let sleep2 = Timer::after(Duration::from_secs(2)).expect("sleep");

    let res = futures::select! {
        _ = sleep1.fuse() => {1}
        _ = sleep2.fuse() => {2}
    };
    assert_eq!(res, 1);

    let elapsed = Instant::now() - start;
    assert!(elapsed >= Duration::from_millis(1000));
    assert!(elapsed <= Duration::from_millis(1100));
}

#[test_case(100, 500, true; "fut first")]
#[test_case(500, 100, false; "timeout first")]
#[arctic_macros::test]
async fn timeout_trait(a: u64, b: u64, is_some: bool) -> TestResult {
    let fut = async { Timer::after(Duration::from_millis(a))?.await };

    let start = Instant::now();
    let ret = fut.timeout(Duration::from_millis(b))?.await;

    assert!(start.elapsed() < Duration::from_millis(if is_some { b } else { a }));
    assert_eq!(ret.is_some(), is_some);

    Ok(())
}

#[test_case(TimeoutBackendConfig::IoUring; "io_uring")]
#[test_case(TimeoutBackendConfig::BtreeMap; "btree_map")]
#[test_case(TimeoutBackendConfig::TimeWheel(TimeWheelConfig::default()); "time_wheel")]
fn timer_completes_while_runtime_is_idle(backend: TimeoutBackendConfig) {
    let (tx, rx) = std::sync::mpsc::sync_channel(1);
    let worker = std::thread::spawn(move || {
        let result = Runtime::builder()
            .timeout_backend(backend)
            .build()
            .and_then(|runtime| {
                runtime
                    .block_on(async { Timer::after(Duration::from_millis(20))?.await })?
                    .map_err(arctic_rt::Error::from)
            });
        let _ = tx.send(result);
    });

    // Bound a broken runtime's wait without generating additional task wakeups.
    rx.recv_timeout(Duration::from_secs(5))
        .expect("idle timer must complete without another wakeup")
        .expect("timer completion");
    worker.join().expect("timer worker");
}
