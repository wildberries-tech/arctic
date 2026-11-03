# Arctic Runtime

Arctic is an asynchronous Rust runtime for Linux built on io_uring.

- Local task scheduling with support for `!Send` futures.
- TCP, UDP and file I/O with owned buffers.
- Timers and timeouts.

Requires Linux with io_uring enabled.

## Quick start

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

Run an example from the workspace root:

```sh
cargo run -p arctic-rt --example basic
```

See [examples](arctic-rt/examples) for TCP echo, UDP, file copying and timers.

## License

MIT.
