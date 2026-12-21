# Examples

Run these from the root of the [repository](https://github.com/wildberries-tech/arctic) on Linux:

| Example | Command |
| --- | --- |
| Spawn and join local tasks | `cargo run -p arctic-rt --example basic` |
| Exchange UDP datagrams over loopback | `cargo run -p arctic-rt --example udp` |
| Wait on timers and time out a pending future | `cargo run -p arctic-rt --example tick` |
| Copy a file without overwriting the destination | `cargo run -p arctic-rt --example file_copy -- input.txt new-output.txt` |

For TCP echo, start the server in one terminal:

```sh
cargo run -p arctic-rt --example server
```

Then run the client in another:

```sh
cargo run -p arctic-rt --example tcp
```

Both default to `127.0.0.1:8080`.
