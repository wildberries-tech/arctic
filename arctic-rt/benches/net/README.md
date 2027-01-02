# Distributed network benchmarks

Compare Rust runtimes over TCP and UDP, or measure the effect of individual `io_uring` features
in Arctic. The controller builds release binaries locally, uploads them over SFTP and coordinates
the workers over SSH.

This directory is a separate Cargo workspace. Run the commands below from `arctic-rt/benches/net`.

## Quick start

1. Copy [example.toml](example.toml) to `config.toml`.
2. Set `machines.server`, `machines.loadgen` to your SSH destinations and data-plane IP addresses.
3. Verify SSH host keys, key-based login and connectivity on the scenario ports.
4. Run the controller:

```sh
cargo run -- config.toml > measurements.jsonl
```

The example enables only TCP echo. It compares Arctic and Tokio at three concurrency levels and two
payload sizes, with three repetitions each. Enable additional sections with `enabled = true`.
TCP proxy scenario also requires `machine.upstream` setting.

## Command line examples

```sh
cargo run -- config.toml reports
cargo run -- config.toml --output-dir reports --no-progress > measurements.jsonl
cargo run -- --prepare-sysroot x86_64-unknown-linux-gnu.2.36
```

For all available options:

```sh
cargo run -- --help
```

## Machines and SSH

| Role | Direct traffic | TCP proxy |
| --- | --- | --- |
| `loadgen` | Peer of the server, using multi-threaded Tokio | Connects to the proxy |
| `server` | Runs the runtime or Arctic feature under test | Forwards traffic in both directions |
| `upstream` | Not deployed | Tokio backend reached by the proxy |

Roles are shared by all scenarios. The controller needs the OpenSSH `ssh` executable on `PATH`
and non-interactive SSH access to each participating host. It reuses a dedicated ControlMaster
connection for commands and SFTP on each role.
Workers do not need SSH access to each other or a Rust installation. The remote account needs SFTP,
SSH exec support, a writable home directory that permits execution, and a POSIX shell
with `mkdir`, `rm` and `rmdir`.

`ssh` is a host alias, hostname or `user@host`. `ip` is a literal address on the benchmark network,
which can differ from the SSH address. For example, if the server is `10.0.0.2`, run
`ip route get 10.0.0.2` on the load generator and check the `src` address for the return path.
Do not use a wildcard bind address. Allow the test ports between the participating machines.

```toml
ssh_config = true
attempt_timeout_ms = 60000

[machines.loadgen]
ssh = "bench@client.example.org"
ip = "10.0.0.1"

[machines.server]
ssh = "bench@server.example.org"
ssh_port = 22
ip = "10.0.0.2"
# identity_file = "~/.ssh/bench"

[machines.upstream]
ssh = "bench@backend.example.org"
ip = "10.0.0.3"
```

- `ssh_config = true` uses the standard OpenSSH configuration, including `~/.ssh/config`.
- Host keys must already be trusted. Verify the fingerprint before trusting a new host.
  The controller uses `StrictHostKeyChecking=yes` and `BatchMode=yes`.
- `ssh_port` and `identity_file` pass `-p` and `-i`. An explicit key enables `IdentitiesOnly=yes`.
  Load passphrase-protected keys into `ssh-agent` before running the controller.
- Relative paths for SSH config, identity files and custom sysroots in the TOML file resolve against
  its directory. SSH config and identity paths accept `~/`.

## Building for the workers

The controller detects each worker's Linux userspace architecture and ABI over SFTP.
For example, an ARM64 controller can build for x86-64 glibc servers. Use a current Rust toolchain
with the target standard library installed. To prepare the target and link inputs before connecting 
to any machines:

```sh
rustup target add x86_64-unknown-linux-gnu
cargo run -- --prepare-sysroot x86_64-unknown-linux-gnu.2.36
```

The first command installs Rust's standard library. The second generates versioned glibc link stubs
and startup objects with `cross-sysroot` and prints the cache path. It does not install glibc
on the controller or workers. The binaries link with `rust-lld` and use the worker's own glibc
at runtime.

Preparation is automatic during a normal run. The first build may need network access for Cargo
dependencies and Rust target components. The detected glibc version selects the ABI.
If the loader has no recognizable version banner, the fallback is glibc 2.28 or the architecture's
minimum, whichever is newer. `--prepare-sysroot` without an argument uses x86-64 GNU/Linux
and this fallback. Set `CARGO_PORTABLE_CACHE_DIR` to override the `cross-sysroot` cache location.

For a custom Linux sysroot, use `[sysroots]` in the TOML file. The role takes priority over the 
arget triple, then the controller checks `target/sysroot/<triple>` before generating a glibc sysroot.
A missing explicit path is an error. This is not the directory printed by `rustc --print sysroot`.

```toml
[sysroots]
x86_64-unknown-linux-gnu = "sysroots/amd64"
# server = "sysroots/older-server"
```

## Planning a run

```toml
[measurement]
repetitions = 3
warmup_ms = 1000
loadgen_threads = 4

[scenarios.tcp_echo]
port = 9000
connections = [1, 8, 32]
requests_per_connection = 1000
payload_bytes = [4096, 8192, 16384]
runtimes = ["arctic", "tokio"]
```

Omitted measurement settings default to one repetition, no warm-up and four load generator threads.
`tcp_proxy.upstream_threads` defaults to `loadgen_threads`. `attempt_timeout_ms` is a top-level
setting, not part of `[measurement]`. It defaults to one hour and covers one worker run, including
warm-up, idle time and UDP drain time.

A scenario is enabled when its section exists unless `enabled = false`
Use a single integer or an array for levels such as `connections`, `clients`, `streams` and `rates_pps`.
Each combination of levels, payload sizes, runtime or feature variants and repetitions adds work.
The controller runs measurements sequentially and rotates the first variant within each comparison
on successive repetitions. Warm-up is repeated for every measurement and excluded from the reported
performance metrics.

For runtime comparisons, omit `runtimes` to select all seven supported values: `arctic`, `tokio`,
`tokio-uring`, `monoio`, `glommio`, `compio` and `smol`. The server uses one executor thread.
The matched profile requests 1,024 main SQ entries where applicable, with automatic CQ sizing.
Arctic's wake batch and Tokio's and Compio's event intervals are 61. See **Runtime settings** in
the report for per-scenario differences. The expected CQ size is not a kernel measurement.

### Runtime comparisons — `index.html`

| Scenario | Workload |
| --- | --- |
| `tcp_echo` | One outstanding request per connection, verify each reply and measure RTT. |
| `tcp_streaming` | Continuous echo with concurrent reads and writes instead of waiting after each send. |
| `tcp_proxy` | Forward traffic from loadgen through the server to an upstream host. |
| `tcp_connection_churn` | Repeatedly connect and close. Set `payload_bytes = 0` to skip the echo. |
| `tcp_half_close` | Send a request and shut down writes. The peer responds after EOF. Measure time to first byte and cycle time. |
| `tcp_idle` | Hold verified connections idle, sample server CPU and RSS, then probe the original connections. |
| `tcp_abrupt` | Verify an echo, reset the connection and check that the server observed the reset. |
| `udp_echo` | Measure replies, RTT and loss with a per-request timeout and no retries. |
| `udp_send` | Server sends datagrams to the load generator. |
| `udp_receive` | Load generator sends datagrams to the server. |
| `udp_burst` | Load generator sends bursts to the server. Also measure complete bursts. |

**TCP proxy.** `profiles` accepts `small_packets` (64 B), `large_packets` (64 KiB), `full_duplex`,
`slow_client`, `slow_upstream` and `half_close`. `slow_read_us` controls the delay on the slow
reader. The half-close profile uses `half_close_cycles_per_client`, a 4 KiB request and a 64 KiB
response. The server connects to `machines.upstream.ip` on `upstream_port`.

**UDP scaling.** One-way UDP and UDP multishot require distinct loadgen and server IPs of the same
address family. Reserve consecutive ports starting at `port` on both hosts, one per stream
or multishot client. `datagrams` and `rates_pps` are totals across streams. A rate of zero means
unlimited. For bursts, `datagrams` must be divisible by `burst_size`, with at least one full burst
per stream. `gap_us` applies per stream. `drain_ms` lets the receiver collect packets still in flight
after the sender finishes.

### Arctic feature comparisons — `io-uring.html`

These scenarios select Arctic automatically. Do not set `runtimes` in their sections. Each compares
two variants under the same workload.

| Scenario | Baseline and alternative |
| --- | --- |
| `send_zc` | TCP `send` vs `send_zc` from server to loadgen. `bytes_per_connection` must be divisible by each payload size. |
| `tcp_recv_multi` | TCP `recv` vs multishot receive with ordinary send in both modes. |
| `udp_recv_multi` | Connected UDP `recv` vs multishot receive with ordinary send in both modes. |
| `tcp_provided_buffers` | Reusable receive buffer vs incremental provided buffers. Payloads must be smaller than `buffer_bytes`. |
| `tcp_fixed_buffers` | `read`/`write` vs `read_fixed`/`write_fixed`. One registered buffer per connection. |

Check that the kernel and security policy allow the requested operations. `send_zc` can fall back to
copying, especially on loopback. The benchmark does not measure the fallback rate. For fixed buffers,
budget at least `connections × buffer_bytes` of registered memory and check the locked-memory limit
on the server.

## Reading the results

Every run creates a directory named after its start time in Unix milliseconds.
Only enabled report groups produce HTML and statistics files.
Keep the JSON files beside the HTML if you move a report.

| File | Contents |
| --- | --- |
| `index.html` | Runtime scores, scenario tables and inline SVG charts. |
| `io-uring.html` | Arctic-only charts and changes relative to each baseline, without a score table. |
| `index.stats.json`, `io-uring.stats.json` | Per-variant quartiles, successful counts, runtime settings and links to attempts. |
| `001.json`, `001-r02.json`, … | First and second measurements of variant 1, published atomically as each finishes. |
| `results.json` | All plans and their measurements, grouped by variant at the end of the run. |
| `environment.json` | Participating machines, build metadata, runtime versions, network interfaces and kernel settings. |

The numeric filename identifies a variant, not chronological order.
Use `execution_order` for the actual sequence. Each numbered record includes the plan, worker reports,
measurement context, SSH retry count and either `summary` or `error`.
Review machine and network metadata before sharing these files.

Bars show medians of successful measurements. Whiskers show Q1–Q3, not confidence intervals.
RTT percentiles are computed within each measurement before aggregation.
Failed attempts are not counted as zero.
Incomplete series are excluded from ranking and pairwise comparisons.

The runtime summary compares each metric to the best result in the same row and combines the ratios
using a weighted geometric mean scaled to 100. A score of 100 means matching the best value on every
included metric. TCP request/reply uses requests/s (50%), P50 RTT (20%) and P99 RTT (30%).
Other scenarios use equal weights for their selected metrics. For UDP, compare actual send rate
with the target before attributing a plateau to the receiver.

## Development checks

```sh
cargo test --workspace --all-features
cargo clippy --workspace --all-targets --all-features -- -D warnings
./tests/loopback.sh
```

The regular test suite does not deploy to SSH hosts. To run the CLI integration
test against an existing local SSH setup instead of starting a temporary server:

```sh
cargo test -p net-benches --test loopback -- --include-ignored
```

Set `BENCH_SSH_CONFIG` to an SSH config file for that test if needed. The test
uses the `127.0.0.1` host entry. This variable does not override `ssh_config`
for normal CLI runs.
