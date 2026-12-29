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
Each invocation creates a timestamped directory. Open `index.html` for runtime comparisons
and `io-uring.html` for Arctic-only feature comparisons. Only enabled suites produce a page.
The page contains inline SVG charts and tables grouped by run and message size. Runtime names link
to numbered JSON files. The runner also prints each JSON report to stdout. Build and SSH diagnostics
go to stderr. Failed measurements appear as errors, not zeroes. The runner finishes the remaining
measurements and writes the HTML report before returning a nonzero exit status.

## Repetitions and statistics

```toml
[measurement]
repetitions = 5
warmup_ms = 3000
loadgen_threads = 4
```

`loadgen_threads` sets the worker count of the multi-thread Tokio runtime on the load generator
(default 4, range 1–256). This pool is independent of the number of connections and streams.
It also serves the receiving side of UDP send and TCP send/send_zc. The measured server still
uses a single-threaded executor. The proxy upstream uses its own multi-thread Tokio pool.
It inherits `loadgen_threads` unless `upstream_threads` is set in `[scenarios.tcp_proxy]` (1–256).
The pool starts before warm-up and measurement. A separate control thread can stop traffic on
SSH disconnect. Keep the worker count fixed across comparisons, and check that the generator
can sustain the target traffic. Results from the old thread-per-connection generator are not
directly comparable.

Set `repetitions` to 1–100 for both report types. Omitting it keeps a single run. For each
scenario, payload and profile the runner executes every runtime or operation once per round.
The first round follows the configured order. Later rounds rotate the starting position by one,
so a pair runs A/B, B/A, A/B and so on. Each attempt starts fresh processes and connections.
Repetitions multiply the total work and SSH launches.

`warmup_ms` sets the target warm-up time before **each** attempt in both reports (0–60000 ms,
default 0 for no warm-up). This uses the same processes and, for persistent workloads, the same
connections and sockets as the measurement. Workers finish in-flight exchanges or batches before
starting the timer, so the actual duration can be longer. Warm-up does not reduce the configured
workload or contribute to throughput, RTT samples, operation counts or scores.

- TCP streams drain warm-up data before measurement. UDP uses separate packet tags so delayed
  warm-up packets do not count as measured replies or deliveries. One-way UDP warm-up is paced.
- Churn, abrupt disconnects and half-close use fresh connections. Warm-up is paced to limit
  TIME_WAIT buildup, with a budget of 4096 connections or one per client if there are more clients.
- Idle connections settle for the configured time after their initial probes, before idle sampling.

Attempt JSON records `warmup_ms` and, where applicable, separate `warmup_blocks`, `warmup_bytes`,
`warmup_sent` or `warmup_connections` counters. For connection cycles, `total_accepted` and
`total_resets` include warm-up while `accepted` and `resets` cover only measured cycles.

`001.json` is the first attempt of the first variant. `001-r02.json` is its second attempt.
`execution_order` records the actual start order across all variants. The HTML links to every
attempt and to `index.stats.json` or `io-uring.stats.json`. Each bar shows the median of a metric
across successful attempts. Whiskers and table intervals show Q1–Q3, linearly interpolated at
25% and 75% of the sorted sample's index range. These are not confidence intervals. Failed
attempts are listed separately and never treated as zero. Only complete series contribute to
summary scores and pairwise percentage changes. A failed attempt still makes the suite exit nonzero.

TCP request/response runs measure P50, P95, P99 and P99.9 RTT using nearest ranks over all
requests across connections. Each percentile is calculated per attempt before taking its median
across repetitions. The load generator reserves up to 256 MiB for samples before timing and sorts
them afterwards. The TCP request/response score uses a weighted geometric mean of relative
requests/s (50%), P50 RTT (20%) and P99 RTT (30%). Other scores use equal weights.

## Cross-compiling on ARM64 Linux

The controller runs natively. Only the workers target x86-64 Linux. To build them locally with
Clang and LLD, run these commands from `arctic-rt/net_benches` on the controller. Preparation
uses `curl`, `sha256sum`, `ar`, `tar` and `xz`. No root access or cross-GCC installation is needed.

```sh
rustup target add x86_64-unknown-linux-gnu
cargo run --bin prepare-sysroot
mkdir -p .cargo
cp -n cross.toml .cargo/config.toml
```

If `.cargo/config.toml` already exists, `cp -n` leaves it untouched. Merge the target section
from `cross.toml` manually, replacing any previous x86-64 linker setting. Do not set a global
`build.target`. The local configuration also applies to Cargo invoked by the orchestrator.

The helper downloads four pinned Debian Bookworm amd64 packages from `deb.debian.org`, verifies
each SHA-256 digest and extracts the glibc 2.36 and GCC 12 link inputs under
`target/sysroot/bookworm-amd64`. It does not install packages or run package scripts. Subsequent
runs reuse this directory. After `cargo clean`, rerun `cargo run --bin prepare-sysroot`.
The servers use their own glibc and `libgcc_s.so.1` at runtime. Use glibc 2.36 or newer for a
matching or newer baseline.

To check the build without contacting any test machine, then run the suite normally:

```sh
cargo build --release --features workers --target x86_64-unknown-linux-gnu --bin tcp-echo-server
cargo run -- bench.toml
```

## Report context

Before traffic starts, the runner uploads `bench-info` and the selected workers once per SSH
destination (host alias, port and identity file). Roles with identical SSH settings share one
private directory under `/tmp` and one OpenSSH ControlMaster connection. The upload session
keeps the directory alive and removes it on exit. Probes and fresh worker processes use separate
channels over the same connection. Allow one session for the upload plus one per concurrent role
in the SSH server's `MaxSessions` setting.

If the master exits, the runner reconnects and uploads the binaries for that destination again.
On SSH transport failure it retries the interrupted operation after 1, 2 and 4 seconds. An interrupted
measurement restarts from warm-up with fresh workers and counts as one repetition. Its JSON records
`ssh_retries`. After exhausting retries, the runner marks that measurement failed and continues.
Unreachable hosts at startup are retried when needed. Worker errors are not retried and non-SSH
errors during initial deployment still stop the suite.

The runner executes `bench-info` once per participating role. No Rust installation or additional
host utilities are required. The HTML environment
panel compares machines and Linux kernel settings side by side. Each workload has a separate
socket panel. Each numbered JSON file includes `context` with the worker build, only the roles
in that measurement, their data-plane parameters, common and protocol-specific sysctls and the
socket settings requested by the benchmark. Times are Unix milliseconds on the orchestrator.

The worker build records the compiler identified by Cargo's `RUSTC -vV`, target, target features,
profile, optimization and debug settings, matched executor settings and runtime versions resolved
in `Cargo.lock`. These describe the worker build, not a compiler installed on the remote host.
Each results table also shows the worker's runtime version next to its name. The corresponding
JSON field is `runtime_version`. The full Git revision remains in the build details.

Linux snapshots include CPU topology and affinity, RAM, OS, kernel, glibc, NUMA, governor,
resource limits, cgroup v2 settings where visible and network interfaces. The probe reads driver,
PCI IDs, link speed, MTU, queues, RX/TX rings and offloads (including GRO, GSO and TSO) using
sysfs and read-only Linux ioctls. It does not require the `ethtool` command. Interface selection
uses configured IP addresses and route-selected source addresses, not the SSH connection.
Loopback is identified explicitly. Policy routing, tunnels, bonding and virtual networks can hide
the physical NIC. Missing files and unsupported values are marked unavailable. A failed probe is
reported without preventing the measurements. This is a pre-suite snapshot, not continuous
monitoring. Limits can differ between SSH sessions. Review the report before publishing it, as it
contains benchmark IPs and host configuration. SSH destinations and private key paths are omitted.

The `socket` object in a role's metrics contains a startup `getsockopt` sample when available.
This is a TCP listener on the server and upstream, a representative established client socket
for long-lived TCP workloads, or a UDP socket. For churn, half-close and abrupt clients, socket
creation is timed so the runner reports the configured options without probing those connections.
Listener values do not describe the buffers of accepted streams. Linux can autotune TCP buffers
and the reported socket buffer sizes include kernel accounting. No probes run in transfer loops.

## Machines and scenarios

One file defines the machines for the whole suite. `[machines.loadgen]` generates or receives traffic and
`[machines.server]` runs the TCP and UDP servers and the TCP proxy. `[machines.upstream]` is required
only when the proxy scenario is enabled. The section name assigns the role.

- Each machine has an `ssh` destination
  (`user@host` or an OpenSSH config alias). Optional `ssh_port` and `identity_file` are passed
  to `ssh -p` and `ssh -i`. Configure keys and known hosts first. SSH runs in batch mode with normal
  host key verification. Use an absolute key path or configure it in `~/.ssh/config`.
- `ip` is the data-plane address, independent of SSH. For TCP echo the server binds this address
  and the load generator connects to it directly. Allow the configured TCP port between machines.
  Use a private test network: the echo service does not authenticate clients.
- Configure workloads independently in `[scenarios.tcp_echo]`, `[scenarios.tcp_streaming]`,
  `[scenarios.tcp_proxy]`, `[scenarios.tcp_connection_churn]`, `[scenarios.tcp_half_close]`,
  `[scenarios.tcp_idle]`, `[scenarios.tcp_abrupt]`, `[scenarios.udp_echo]`, `[scenarios.udp_send]`
  `[scenarios.udp_receive]` and `[scenarios.udp_burst]`.
  A section is enabled by default. Set `enabled = false` or omit it to skip that scenario.
  At least one scenario must be enabled. The example runs echo, streaming, proxy, connection
  churn, half-close, idle, abrupt connections, UDP echo, UDP send, UDP receive and UDP burst in
  that order, producing 1,848 variants and 9,240 measurements with five repetitions.
    Warm-up alone takes about 7 hours 42 minutes. Start with fewer levels or disable unrelated
    sections for a short run. The runner validates the configuration before building.
- Remote hosts need `sh` on `PATH`, standard Linux utilities (`mktemp`, `head`, `wc`, `chmod`, `rm`)
  and executable `/tmp`. SSH invokes `sh` explicitly, so the login shell can be Fish.
  Enable `io_uring` on the server for Arctic, Tokio Uring, Monoio, Glommio and Compio.
  Ensure file descriptor and thread limits allow the selected concurrency.

## Concurrency levels

Use a single integer or an ordered list of distinct positive integers in each scenario.
The example uses `connections = [1, 8, 32, 128]` for TCP echo and
`clients = [1, 8, 32, 128]` for UDP echo and UDP multishot. For a shorter run, replace a list
with a single integer such as `connections = 8`. All TCP scenarios, including Arctic feature comparisons, support
`connections` lists. One-way UDP send, receive and burst use `streams` and `rates_pps`.

Each level runs every configured payload or profile. Runtime rotation, warm-up, repetitions,
statistics and scores are independent for each combination. Three levels × three payloads ×
seven runtimes × five repetitions give 315 measurements for TCP echo alone. The work **per
client** stays constant except in one-way UDP, where the total datagram count stays constant. For idle tests the
level is the number of open sockets, not the number of load generator threads.

Both HTML reports separate levels. Attempt and aggregate JSON include `concurrency` and the
selected scalar `connections`, `clients` or `streams` in the scenario settings. Check thread and file
limits for the largest level and reserve enough consecutive ports for UDP multishot and one-way UDP.

## Arctic io_uring features · send vs send_zc

Enable `[scenarios.send_zc]` in the same machine configuration. It is off in the example.
To run only the feature comparison, omit or disable the other scenario sections.

```toml
[scenarios.send_zc]
enabled = true
port = 9008
connections = 4
bytes_per_connection = 134217728
payload_bytes = [4096, 16384, 65536, 262144, 1048576]
```

For each chunk size the server streams the same number of bytes to the load generator,
first with `Op::send`, then with `Op::send_zc`. Both use a fresh single-threaded Arctic
matched executor, TCP_NODELAY, MSG_NOSIGNAL and one reusable, unregistered buffer per stream.
Both retry short sends. There is one outstanding send per stream. Arctic waits for kernel buffer
release on the zero-copy path, so concurrency and network RTT matter. Use 1–256 connections.
The byte count must be a positive multiple of every chunk size (1 byte to 1 MiB).

The receiver starts timing after connection, buffer and reader setup, when it sends the start
signal. It checks all bytes and requires EOF. Timing ends at the last verified byte. Sender
CPU is process CPU time from task launch through final completions, not total host CPU or NIC
work. The report compares delivered MiB/s and sender CPU ms/GiB. Positive throughput change
and negative CPU change favor send_zc. Elapsed time and actual send counts are diagnostic.
Each pair is a single observation. Repeat on quiet hosts to check variability.

Use separate physical machines with a fast link to evaluate copy savings. Linux 6.0 or newer
with `IORING_OP_SEND_ZC` support is required on the sender. Check the locked-memory limit
against concurrent buffers, including page rounding and headroom. Reduce concurrency if the
kernel returns ENOMEM. Unsupported operations are errors, not retries with ordinary send.
The kernel can still copy data, especially over loopback. Arctic does not expose per-send copy
notifications to this benchmark, so the report compares operations, not proven zero-copy rates.

## Arctic io_uring features · multishot

Enable any of the following sections in `example.toml` to add paired measurements to
`io-uring.html`. They are disabled by default and always run on Arctic. The first row uses
ordinary operations, the second uses multishot. No other runtime is involved.


- `[scenarios.tcp_recv_multi]` streams `requests_per_connection` chunks per TCP connection
  while reading and checking the echoed stream concurrently. `payload_bytes` sets both the
  application chunk size and the receive buffer size. TCP can split or combine writes.
- `[scenarios.udp_recv_multi]` sends `requests_per_client` datagrams per connected socket,
  one outstanding per client. Both machines need distinct data-plane IPs and `clients`
  consecutive UDP ports starting at `port`. Replies are checked for client, sequence and
  payload. `timeout_ms` limits each request. There are no retries.

Both echo comparisons require Linux 6.0 or newer with multishot receive and provided buffer
rings. They compare `recv` + `send` against `recv_multi` + `send`. Linux has no corresponding
multishot send opcode. Send bundles and zero-copy sends are different mechanisms. Both paths
use the same ordinary send loop, including short TCP writes. The baseline reuses a buffer per
socket. The multishot path uses provided buffers allocated on demand by Arctic, retains each
until the echo has been sent, and rearms the request on `ENOBUFS`. The report counts those events,
submissions and nonempty receives. These are operation counts, not syscall counts.
An outstanding request at shutdown counts as a submission. A reduction in submissions does
not necessarily improve end-to-end throughput.

## Arctic io_uring features · TCP receive buffers

Enable `[scenarios.tcp_provided_buffers]` to compare `Op::recv` with a reusable application
buffer (`plain`) against `Op::recv_provided` with Arctic-managed incremental buffers
(`provided`). Both modes use single-shot receives and the same `Op::send` loop. Each client
verifies its echo before sending another request.

Incremental consumption requires Linux 6.12 or newer. Before reporting READY, the `provided`
worker checks that two short reads return simultaneous views of the same provided buffer.
This probe runs outside the measurement in a separate buffer size class. If Arctic falls back
to ordinary provided buffers, the worker reports an error instead of timing the fallback.

Set `connections` to 1–64, `requests_per_connection` to at least 2, `buffer_bytes` to 2–1048576
and `payload_bytes` to one or more positive message sizes smaller than the buffer. The example
uses 64, 512 and 4096 B requests with a 16 KiB buffer. A message can span multiple receives.

## Arctic io_uring features · TCP fixed buffers

Enable `[scenarios.tcp_fixed_buffers]` to compare `Op::read` and `Op::write` on a reusable
`Vec<u8>` (`plain`) with `Op::read_fixed` and `Op::write_fixed` (`fixed`). Both modes use
one buffer per TCP connection and the same echo loop. Each client verifies the reply before
sending its next request. This measures steady-state echo, not registration cost or zero-copy send.

The server registers the fixed pool before reporting READY. Allow enough locked memory for
`connections × buffer_bytes` rounded up to pages. Registration failures do not fall back to plain I/O.
The settings have the same limits as TCP receive buffers except that messages can fill the entire
buffer. The example uses 4, 8 and 16 KiB requests with a 16 KiB buffer.
The report shows receive submissions, nonempty reads and `ENOBUFS` retries. Submissions include
the final EOF read on each stream.

## TCP echo comparison

The following optional fields in `[scenarios.tcp_echo]` show the defaults.

```toml
runtimes = ["arctic", "tokio", "tokio-uring", "monoio", "glommio", "compio", "smol"]
payload_bytes = [4096, 8192, 16384]
```

For each payload size (4, 8 and 16 KiB by default), the runner starts
one fresh server per runtime per round. The default matrix produces 21 variants.
Use a subset of runtimes or a single integer for `payload_bytes` to narrow the comparison.

The server uses the `Matched` profile from `../benches/support/profile.rs`. Each runtime runs
one local executor and one task per connection. Where supported, the main io_uring submission
queue has 1024 entries, completion queue sizing is automatic and optional setup flags are off.
Arctic's wake batch size and the Tokio and Compio event intervals are 61. Tokio uses a current-thread
runtime with a local task set. Smol uses a local executor. Neither uses io_uring. Glommio comes
from `github.com/glommio/glommio` at tag `0.12.0`.

All servers reuse a 16 KiB buffer per connection and enable TCP_NODELAY. The same load generator
uses one Tokio task per connection with one outstanding request at a time. It verifies each response.
Connection and task setup are outside the timed interval. Throughput includes verification and
counts payload in one direction. RTT measures the time from the start of the write
to the complete read, before verification, using the generator's clock.

## TCP streaming comparison

`[scenarios.tcp_streaming]` uses the same two machines, server and settings as TCP echo. The
load generator drives a reader and writer concurrently in each connection task. The writer sends
`requests_per_connection` consecutive blocks of `payload_bytes` bytes without waiting for replies.
Only TCP backpressure limits outstanding data. The reader concurrently verifies the echoed blocks
in order. After the last write, the generator closes the write half and drains the echo to EOF.

The report shows elapsed time, upload and download MiB/s, and the sum of both directions. The two
rates are equal because every byte is echoed over the same measured interval. Unlike the full-duplex
proxy profile, the server sends no independent data. There is no per-request RTT measurement.

## Three-machine TCP proxy comparison

Use `[scenarios.tcp_proxy]` in the same file. The load generator connects to the server on `port`.
The server opens one connection per client to the upstream on `upstream_port`. Allow both paths
on a private network. The remote services do not authenticate peers.

The runner starts the upstream first, then the proxy, then the load generator. Only the proxy
runtime varies. All seven runtimes use the same matched settings as TCP echo. The proxy forwards
both directions concurrently with one reusable 16 KiB buffer per direction and propagates TCP
half-closes. Except for `half_close`, each connection waits for a byte from the upstream before
timing begins. The `half_close` profile sends no upstream data until EOF.

| `profiles` entry | Application payload | Workload |
| --- | ---: | --- |
| `small_packets` | 64 B | One request at a time, echoed by the upstream |
| `large_packets` | 64 KiB | Same exchange across multiple proxy reads and writes |
| `full_duplex` | 16 KiB | Independent simultaneous streams in both directions |
| `slow_client` | 16 KiB | Upstream sends continuously, client pauses before each read |
| `slow_upstream` | 16 KiB | Client sends continuously, upstream pauses before each read |
| `half_close` | 4 KiB → 64 KiB | Upstream waits for EOF through the proxy, then sends the response |

These are application message sizes, not TCP segment sizes. Omitting `profiles` and `runtimes`
selects all 42 combinations. `requests_per_connection` counts round trips for the first two
profiles and chunks per active direction for streaming. The `half_close` profile uses
`half_close_cycles_per_client` (default 32) fresh connections per client instead. `slow_read_us` defaults to 1000 µs
per chunk. Use enough chunks to exceed socket buffering when testing backpressure. The example
transfers 16 MiB per active stream. Socket I/O at the endpoints has a 10-second inactivity timeout.

Request/response profiles report end-to-end RTT and throughput. Streaming profiles report upload,
download, combined MiB/s and elapsed time instead of RTT. The receiver verifies chunk contents
and order. Each upstream connection runs as one Tokio task with concurrent reads and writes
in full duplex. Timing includes the start signal, data verification and
the final acknowledgement from the upstream after it receives EOF. Control bytes are excluded
from the byte counts. An inactive direction contributes zero bytes.

## TCP connection churn

`[scenarios.tcp_connection_churn]` uses the load generator and the same server as TCP echo.
`connections` is the number of parallel clients. Each client performs `cycles_per_client` cycles
sequentially. A cycle opens a fresh TCP connection, sends and verifies one echo, closes the write
half, waits for EOF and drops the socket. `payload_bytes` defaults to 64. Set it to 0 to skip the
exchange and measure connection setup and teardown alone. The upstream is not used.

The timer starts after all client tasks have allocated their buffers. Connections/s counts
completed cycles per wall-clock second. Mean connect time covers the asynchronous connect only. Mean and
maximum cycle times include connection setup, socket configuration, optional echo verification and
close. The runner checks the completed count against the server's accepted count.

At the highest level the example opens 128 × 256 = 32,768 connections per attempt. The client
initiates close, so its ephemeral ports can remain in `TIME_WAIT` across measurements. If you
exhaust the available ports, reduce `cycles_per_client` or wait before repeating the suite.
Connection errors fail the measurement rather than being retried or counted as successes.

## TCP half-close

`[scenarios.tcp_half_close]` uses the load generator and server only. Each of `connections`
parallel clients opens a fresh connection for each of `cycles_per_client` cycles. It writes
`request_bytes`, shuts down its write half and keeps reading. The server verifies the request
and waits for EOF even after it has received the exact byte count. It then sends the response
in bounded chunks and shuts down its write half. The response byte is the complement of the
request byte so an ordinary echo cannot pass validation. The client checks the full response
and requires EOF with no trailing data.

`response_bytes` accepts one size or a list. Both request and response sizes must be between
1 byte and 1 MiB. The example tests a 4 KiB request with 4 KiB, 64 KiB and 1 MiB responses.
For the three-machine version, select `half_close` in the proxy profiles. The upstream performs
the same EOF check and the proxy must keep the reverse direction open after forwarding FIN.

Both modes report completed connections/s, response MiB/s, mean time to the first byte after
`shutdown(Write)` returns and mean cycle time including connect, transfer, validation and close.
The JSON records errors and incomplete responses (early EOF). Each client stops on its first
failure. Failed measurements are flagged rather than ranked. Keep the combined connection count
for churn and half-close within the load generator's ephemeral port budget.

## TCP idle

`[scenarios.tcp_idle]` uses the load generator and echo server. A single client future opens
`connections` sockets and verifies an 8-byte echo on each. Once all sockets are ready, the
orchestrator starts server sampling and waits `idle_ms` without sending application traffic.
The actual interval (`idle_s` in JSON) includes SSH control latency. After sampling stops,
the client sends a different probe on each original socket. A failed probe fails the run.
The client never reconnects.

The report shows server process CPU usage (100% is one core) and resident memory just before
the wake probes. RSS comes from `/proc/self/smaps_rollup` and excludes kernel socket memory.
Mean and P99 wake RTT measure individual sequential probes, not a simultaneous wake-up burst.

The example holds 100, 1,000, 10,000 and 50,000 connections for 5 seconds each. Check `ulimit -n` on both hosts
and the load generator's ephemeral port budget before running the larger levels.

## TCP abrupt connections

`[scenarios.tcp_abrupt]` uses the same two machines and parallel clients as connection churn.
Each client opens a new socket, verifies one echo, then closes with `SO_LINGER` enabled and
zero timeout. This sends RST instead of FIN. The echo ensures that the server has accepted the
connection before the reset. `payload_bytes` defaults to 64 and must be between 1 byte and 1 MiB.

The report shows resets per second, mean connect time and mean and maximum cycle times.
Timing ends on the client and does not include waiting for the server to process the final resets.
The server counts `ECONNRESET` separately from EOF and other errors. At shutdown it allows up to
two seconds for pending resets. The run fails unless accepted connections, observed resets and
completed client cycles all match. The highest level generates 128 × 256 resets per attempt.

## UDP echo

`[scenarios.udp_echo]` uses only the load generator and server. Allow the UDP port on the private
benchmark network. Do not expose the unauthenticated echo socket to the Internet. Each runtime
uses the matched profile, one server socket and one sequential receive/send loop with a reusable
buffer. The example compares 64, 512 and 1200 byte datagrams across all seven runtimes.
`payload_bytes` accepts one size or a list from 8 to 65507 bytes. Keep the IP and UDP headers
in mind when choosing sizes for the path MTU.

Each of `clients` Tokio tasks uses its own connected UDP socket and sends `requests_per_client`
datagrams, one at a time. The first eight bytes identify the client and request. The client checks
the entire reply and never retries. A missing echo or a round trip exceeding `timeout_ms` counts
as loss. Old sequence numbers are ignored without extending the deadline. Invalid replies, socket
errors, no successful replies or a client without replies for at least 10 seconds (or one timeout
if longer) fail the measurement.

The charts show verified replies/s, payload MiB/s per direction, mean RTT for successful replies
and round-trip loss percentage. Timeouts reduce throughput. Loss does not distinguish a dropped
request from a dropped or delayed reply. JSON also includes maximum RTT, sent, received, lost and
stale counts, and the server's completed echo count.

## One-way UDP send and receive

The direction is relative to the runtime under test on `server`. In `[scenarios.udp_send]` the
server sends and the load generator receives. In `[scenarios.udp_receive]` the load generator sends
and the server receives. Both machines need distinct `ip` addresses of the same family.
The following settings apply independently in `udp_send`, `udp_receive` and `udp_burst`.

```toml
streams = [1, 4, 16, 64]
rates_pps = [10000, 100000, 500000, 1000000, 0]
```

- `streams` selects 1–1024 independent connected socket pairs (default 1). Open consecutive
  UDP ports on both hosts starting at `port`. For example, 64 streams starting at 9005 use
  9005–9068 inclusive. Scenarios run sequentially and may reuse port ranges. The server runs
  one task per socket on the same single-threaded executor. The load generator runs one Tokio
  task per socket on its multi-threaded pool. All sockets are bound before the sender starts warming up.
- `rates_pps` sets the **aggregate** target in packets/s, not a rate per stream. Zero (default)
  means unlimited. Both settings accept a scalar or a list with no duplicates. The maximum
  target is 1,000,000,000 packets/s. Each stream takes alternating slots on the same monotonic
  schedule after warm-up. A late sender may catch up. This is not a guarantee of wire speed
  or uniform packet spacing. Warm-up traffic is paced separately and excluded.
- `datagrams` is shared across streams. The first streams take any remainder. Each stream needs
  at least one datagram, or one whole burst in `udp_burst`. JSON records `sent_per_stream` and
  `received_per_stream` in port order, plus `streams` and the selected `rate_pps` in run settings.

The receiver is ready before the sender starts. There are no acknowledgements or retries.
Each packet includes a four-byte run tag and a four-byte stream-local sequence number.
The receiver counts each sequence number once per socket, even out of order.
After the sender finishes, the orchestrator waits `drain_ms` before stopping the receiver over
SSH. No end marker needs to survive UDP loss. The example uses 100,000 datagrams and 100 ms
per drain. `datagrams` accepts 1 to 100,000,000 and `drain_ms` accepts 1 to 60,000. Payload sizes
follow the same limits as UDP echo.

Sent/s measures successful local sends. Delivered/s and delivered MiB/s count unique packets over
the longer of the send interval and the time between the first and last unique receive. The idle
part of the drain does not affect rates. The clocks need not be synchronized. Loss is the fraction
of sent packets not delivered by shutdown. A run with no deliveries fails. JSON includes both local
durations, counts, duplicates and a combined summary. Both hosts and the network can limit delivery.

The UDP scaling charts compare median Sent/s, Delivered/s and packet loss across stream counts
at a fixed target, and across positive targets at a fixed stream count. Each line is a runtime.
Unlimited runs have no numeric target and appear only on the stream axis. Incomplete series
leave gaps. Compare actual Sent/s with the target before interpreting a plateau in Delivered/s.
If the sender cannot generate the requested rate, the run does not establish receiver capacity.

## UDP burst

`[scenarios.udp_burst]` uses the same endpoints and socket setup as UDP receive. The load generator
assigns whole bursts round-robin to streams. Each stream sends `burst_size` datagrams back to
back, then waits at least `gap_us` microseconds before its next burst. A rate target schedules
burst starts, never individual packets within a burst. The minimum gap, send time and OS scheduling
can all limit the actual rate. There is no final pause. `drain_ms` still applies after the last burst.

`datagrams` is the total per measurement. It must be an exact multiple of `burst_size` with at least
two packets per burst, 2 to 1,000,000 bursts and a gap from 1 µs to 60 seconds. The example sends 200 bursts of
512 datagrams with a 1 ms gap for each payload size and runtime.

The additional chart shows the percentage of bursts delivered in full. Sequence numbers define
burst membership, not arrival times. Reordered packets count and duplicates cannot fill a gap.
Rates include the pauses between bursts. JSON also includes the number of complete bursts.

## Local checks

Run `cargo test --features workers` on Linux to exercise 21 echo, 21 streaming, 42 proxy,
7 connection churn, 21 half-close, 7 idle, 7 abrupt connection, 21 UDP echo, 21 UDP send and
21 UDP receive and 21 UDP burst variants, plus the io_uring comparisons, with two repetitions each.
The integration test substitutes native binaries and local pipes for the cross-build and SSH
transport. It uses real loopback sockets and shorter workloads, not separate benchmark hosts.
