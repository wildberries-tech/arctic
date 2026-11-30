use std::future::{Future, poll_fn};
use std::pin::Pin;
use std::time::Duration;

use arctic_rt::buffer::FixedBufferError;
use arctic_rt::time::{TimeWheelConfig, TimeoutBackendConfig, Timer};
use arctic_rt::{Builder, Error, acquire_fixed_buffer};
use test_case::test_case;

#[test]
fn fixed_buffers_are_disabled_by_default() {
    let runtime = Builder::new().build().expect("runtime");
    runtime
        .block_on(async {
            let error = acquire_fixed_buffer().expect_err("fixed buffers are disabled");
            assert!(matches!(error, Error::FixedBuffersDisabled));
        })
        .expect("block_on");
}

#[test]
fn configured_fixed_pool_has_requested_capacity_and_recycles_buffers() {
    let runtime = Builder::new()
        .fixed_buffers(2, 64)
        .provided_buffers_min_available(0)
        .build()
        .expect("runtime with fixed buffers");
    runtime
        .block_on(async {
            let first = acquire_fixed_buffer().expect("first buffer");
            let second = acquire_fixed_buffer().expect("second buffer");
            assert_eq!(first.len(), 64);
            assert_eq!(second.len(), 64);
            assert!(acquire_fixed_buffer().is_err(), "pool must be exhausted");
            drop(first);
            let recycled = acquire_fixed_buffer().expect("recycled buffer");
            assert_eq!(recycled.len(), 64);
            assert!(
                acquire_fixed_buffer().is_err(),
                "second buffer is still held"
            );
        })
        .expect("block_on");
}

#[test_case(0, 64; "zero count")]
#[test_case(1, 0; "zero size")]
#[test_case(1, (1 << 30) + 1; "oversized buffer")]
fn invalid_fixed_pool_returns_buffer_error(count: usize, size: usize) {
    let error = Builder::new()
        .fixed_buffers(count, size)
        .build()
        .err()
        .expect("invalid pool must fail");
    let Error::FixedBuffers(error) = error else {
        panic!("expected a fixed-buffer configuration error, got {error}");
    };
    let expected = match (count, size) {
        (0, _) => FixedBufferError::BufferCountIsZero,
        (_, 0) => FixedBufferError::BufferSizeIsZero,
        _ => FixedBufferError::BufferSizeTooLarge,
    };
    assert_eq!(
        std::mem::discriminant(&error),
        std::mem::discriminant(&expected)
    );
}

#[test_case(TimeoutBackendConfig::IoUring; "io_uring")]
#[test_case(TimeoutBackendConfig::BtreeMap; "btree_map")]
#[test_case(TimeoutBackendConfig::TimeWheel(TimeWheelConfig::default()); "time_wheel")]
fn configured_timer_backend_completes(backend: TimeoutBackendConfig) {
    let runtime = Builder::new()
        .timeout_backend(backend)
        .wake_batch_size(1)
        .build()
        .expect("runtime with timer backend");
    runtime
        .block_on(async {
            let mut timer = Timer::after(Duration::from_millis(3)).expect("timer");
            // Keep the event loop active while exercising each timer backend.
            poll_fn(|cx| {
                cx.waker().wake_by_ref();
                Pin::new(&mut timer).poll(cx)
            })
            .await
            .expect("timer completion");
        })
        .expect("block_on");
}
