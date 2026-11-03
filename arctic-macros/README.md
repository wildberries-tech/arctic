# arctic-macros

Procedural macros for the Arctic asynchronous runtime.

The `test` macro is available through `arctic_rt::test`. It runs each async test
in a new runtime and returns its result to the standard Rust test harness.

## Usage

```rust
#[arctic_rt::test]
async fn task_returns_value() -> arctic_rt::Result<()> {
    let task = arctic_rt::spawn(async { 42 })?;
    assert_eq!(task.await?, 42);
    Ok(())
}
```

Running these tests requires Linux with io_uring enabled.

## License

MIT.
