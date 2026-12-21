# Arctic Runtime

[![Crates.io][crates-badge]][crates-url]
[![Documentation][docs-badge]][docs-url]
[![MIT licensed][mit-badge]][mit-url]
[![Build Status][actions-badge]][actions-url]

[crates-badge]: https://img.shields.io/crates/v/arctic-rt.svg
[crates-url]: https://crates.io/crates/arctic-rt
[docs-badge]: https://docs.rs/arctic-rt/badge.svg
[docs-url]: https://docs.rs/arctic-rt
[mit-badge]: https://img.shields.io/badge/license-MIT-blue.svg
[mit-url]: LICENSE
[actions-badge]: https://github.com/wildberries-tech/arctic/workflows/CI/badge.svg
[actions-url]: https://github.com/wildberries-tech/arctic/actions

`arctic-rt` is a single-threaded async Rust runtime for Linux built on
`io_uring`.

## Quick start

```bash
cargo add arctic-rt
```

```rust
use arctic_rt::{Result, block_on, spawn};

fn main() -> Result<()> {
    block_on(async {
        let task = spawn(async { "Hello from Arctic!" })?;
        println!("{}", task.await?);
        Ok(())
    })?
}
```

See the `examples` directory for more examples, including TCP and UDP echo.

## Advantages

### Completion-based model

- **Fewer system calls** through batching I/O operations with `io_uring`.
- **Multishot I/O.** A single operation can return multiple results without a new request after
  each event.

### Supported `io_uring` features

- **Provided buffers.** The kernel selects buffers from a shared pool as data arrives.
  This avoids the need to allocate a separate buffer for every idle connection.
- **Incremental provided buffers** allow the kernel to place the results of multiple read
  operations in different parts of the same buffer, filling it incrementally. This helps use memory
  more efficiently when dealing with a large number of small messages.
- **Fixed buffers.** Registered buffers help reduce memory preparation overhead during repeated
  I/O operations.
- **Zero-copy send.** The kernel can avoid intermediate data copying.

### Single-threaded design

- **Local `!Send` tasks.** You can use `Rc`, `RefCell`, and other non-thread-safe types in tasks,
  even across `.await`.
- **Less synchronization overhead** inside the runtime. Each worker thread has its own runtime
  instance with its own `io_uring` instance.
- **Cross-thread wakeups.** A task can be woken from another thread.

### Safety

- **Passing resources by value** to operations ensures they remain valid while the kernel is using
  them, even if the operation's future is dropped before completion.
- **Resource retention when an incomplete future is dropped.** The runtime keeps I/O resources
  alive until the kernel finishes using them, preventing use-after-free.

## Features

- I/O: TCP, UDP, Unix sockets, file system operations, vectored I/O, and a low-level API.
- Fixed and provided buffers, including incremental provided buffers.
- Multishot receive.
- Zero-copy send. Zero-copy receive is coming soon.
- Operation cancellation. The runtime holds resources until the kernel finishes using them.
- Timers for relative durations and specified deadlines.
- Three timer backends: `io_uring`, `BTreeMap`, and `TimeWheel`.
- An event API for synchronizing multiple runtime instances, using `eventfd` under the hood.
- Low-level `io_uring` settings, such as queue sizes, SQPOLL, and task work modes.
- Kernel capability detection and automatic operation fallbacks for older kernels.
- The `#[arctic_rt::test]` macro for async tests.
- Compatibility with the [futures] crate, [tokio::sync] primitives, and other runtime-independent
  crates.

[futures]: https://docs.rs/futures/latest/futures
[tokio::sync]: https://docs.rs/tokio/latest/tokio/sync/index.html

## Limitations

- Linux only. Requires kernel 5.1 or later.
- The availability of certain operations depends on the kernel version and settings.
- Some `io_uring` features introduced in Linux 6.12 or later are not yet implemented.
- No `epoll` fallback.
- Not a drop-in replacement for other runtimes because of its different API style.
- Not compatible with crates that depend on the Tokio runtime.

## Benchmarks

### TCP echo throughput

Two single-threaded servers on two machines running Debian 13 with kernel 6.12.113.

Load: 2,000 connections, 48 threads, 10 runs.

Values are in thousands of queries per second (QPS).

Buffer size, KiB | Tokio | Arctic | Arctic + SEND_ZC
---------------- | ----- | ------ | ----------------
 4               | 90.0  | 118.6  | 118.7
 8               | 49.3  |  56.7  |  64.1
16               | 28.5  |  31.0  |  32.6

## Maturity

Arctic has been in active development since summer 2025. It powers our border proxy in the
Wildberries AntiDDoS department and has been running in limited production since autumn 2026.
We are gradually increasing the share of production traffic it handles.

## AI usage

Arctic runtime is developed primarily by hand. We use AI tools to assist development, but all code
is thoroughly reviewed and tested by the team. This runtime is used in our production systems,
so correctness and reliability are essential.

## License

This project is licensed under the [MIT license](LICENSE).
