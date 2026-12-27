# Distributed network benchmarks

Run from `arctic-rt/net_benches` with stable Rust and OpenSSH. The runner builds only the binaries
needed by the configured runs. Workers support **x86-64 Linux with glibc only**
(`x86_64-unknown-linux-gnu`). Remote hosts need a compatible glibc but do not need Rust.

The simplest setup is to build on x86-64 Linux with a glibc version no newer than the oldest
one on the remote hosts. If cross-compiling, configure Cargo with the GNU target, a suitable
linker and a glibc sysroot.

```sh
cp example.toml bench.toml
# Edit bench.toml for your machines.
cargo run -- bench.toml
```

Use `cargo run -- bench.toml /path/to/results` to override `target/reports`.
Each invocation creates a timestamped directory. Open `index.html` there after the suite finishes.
The page contains inline SVG charts and tables grouped by run and message size. Runtime names link
to numbered JSON files. The runner also prints each JSON report to stdout. Build and SSH diagnostics
go to stderr. Failed measurements appear as errors, not zeroes. The runner finishes the remaining
measurements and writes the HTML report before returning a nonzero exit status.

## Machines and runs

- Each `[machines.NAME]` has a `role` (`loadgen`, `server` or `upstream`) and an `ssh` destination
  (`user@host` or an OpenSSH config alias). Optional `ssh_port` and `identity_file` are passed
  to `ssh -p` and `ssh -i`. Configure keys and known hosts first. SSH runs in batch mode with normal
  host key verification. Use an absolute key path or configure it in `~/.ssh/config`.
- `ip` is the data-plane address, independent of SSH. For TCP echo the server binds this address
  and the load generator connects to it directly. Allow the configured TCP port between machines.
  Use a private test network: the echo service does not authenticate clients.
- Repeat `[[runs]]` to benchmark different machine pairs or loads. `server` and `loadgen` refer
  to machine names. TCP echo does not use or contact an upstream. All runs are validated before building.
- Remote hosts need a POSIX-compatible login shell, standard Linux utilities
  (`mktemp`, `head`, `wc`, `chmod`, `rm`) and executable `/tmp`. Enable `io_uring` on the server
  for Arctic, Tokio Uring, Monoio, Glommio and Compio. Ensure file descriptor and thread limits
  allow the selected concurrency.

## TCP echo comparison

The following optional fields in each `[[runs]]` entry show the defaults.

```toml
runtimes = ["arctic", "tokio", "tokio-uring", "monoio", "glommio", "compio", "smol"]
payload_bytes = [4096, 8192, 16384]
```

Runs execute in TOML order. For each payload size (4, 8 and 16 KiB by default), the runner starts
one fresh server per runtime in the listed order. The default matrix produces 21 measurements.
Use a subset of runtimes or a single integer for `payload_bytes` to narrow the comparison.

The server uses the `Matched` profile from `../benches/support/profile.rs`. Each runtime runs
one local executor and one task per connection. Where supported, the main io_uring submission
queue has 1024 entries, completion queue sizing is automatic and optional setup flags are off.
Arctic's wake batch size and the Tokio and Compio event intervals are 61. Tokio uses a current-thread
runtime with a local task set. Smol uses a local executor. Neither uses io_uring. Glommio comes
from `github.com/glommio/glommio` at tag `0.12.0`.

All servers reuse a 16 KiB buffer per connection and enable TCP_NODELAY. The same load generator
uses one thread per connection with one outstanding request at a time. It verifies each response.
Connection and thread setup are outside the timed interval. Throughput includes verification and
counts payload in one direction. Mean and maximum RTT measure the time from the start of the write
to the complete read, before verification, using the generator's clock.

To exercise the full matrix locally on Linux, run `cargo test --features workers`. The integration
test substitutes native worker binaries and local pipes for the cross-build and SSH transport.
