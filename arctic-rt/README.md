# arctic-rt

An asynchronous Rust runtime for Linux based on io_uring.

Tasks run on a single thread and support `!Send` futures. The runtime provides
TCP, UDP, file I/O with owned buffers, timers and timeouts.

## Usage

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

## License

MIT.
