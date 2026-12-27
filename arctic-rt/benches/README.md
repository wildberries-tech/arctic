# Runtime benchmarks

Run these commands from the repository root on Linux with `io_uring` enabled.
If you run in a container, make sure its security policy allows `io_uring` system calls.

## Quick start

Run all five suites, then build the HTML comparison report:

```sh
cargo bench -p arctic-rt
cargo bench -p arctic-rt --bench bench_report
```

Open `target/criterion/arctic/index.html` in a browser. The report generator is
excluded from the default `cargo bench` run. You can run it separately at any
time without repeating the measurements.

## Run individual suites

| Command | Scenarios |
| --- | --- |
| `cargo bench -p arctic-rt --bench tasks` | Spawn, spawn + join, yield, wakeup, ping-pong, cancellation and Arctic scoped cancellation |
| `cargo bench -p arctic-rt --bench bench_timers` | Create and cancel 1k–1M timers, expire 10k at once, check accuracy at 1 ms, 10 ms, 100 ms and 1 s |
| `cargo bench -p arctic-rt --bench nop` | One million `io_uring` NOPs across 1, 10, 100 or 1,000 tasks |
| `cargo bench -p arctic-rt --bench multi_task` | Criterion: spawn + join and yield at different task counts |
| `cargo bench -p arctic-rt --bench compare` | Criterion: two-task handoff and TCP echo over loopback |

Only `compare` uses the network. To run both Criterion suites without TCP,
filter `compare` to the handoff scenario:

```sh
cargo bench -p arctic-rt --bench multi_task
cargo bench -p arctic-rt --bench compare -- handoff
```

## Select runtimes and profiles

`RUNTIME_BENCH_RUNTIMES` selects runtimes in comma-separated execution order.
By default, each suite runs all the runtimes it supports.

| Suite | Supported runtimes |
| --- | --- |
| `tasks`, `bench_timers` | `arctic`, `tokio`, `tokio-uring`, `compio`, `glommio`, `monoio`, `smol` |
| `nop` | `arctic`, `tokio-uring`, `compio`, `glommio` |
| `multi_task`, `compare` | `arctic`, `compio`, `tokio` |

For `bench_timers`, `arctic` runs all three timer backends. Use `arctic-uring`,
`arctic-btree` or `arctic-wheel` to select individual backends.

```sh
RUNTIME_BENCH_RUNTIMES=arctic,compio cargo bench -p arctic-rt --bench nop
RUNTIME_BENCH_RUNTIMES=arctic-wheel,tokio cargo bench -p arctic-rt --bench bench_timers
RUNTIME_BENCH_PROFILE=defaults cargo bench -p arctic-rt --bench tasks
```

All suites use the [shared runtime profile](support/profile.rs):

- `matched` (default): target 1,024 SQ entries, kernel-selected CQ size (expected
  2,048) and zero setup flags on the main `io_uring` ring. Arctic's `wake_batch_size`
  and the `event_interval` of plain Tokio and Compio are set to 61. These controls
  are not equivalent; auxiliary rings and scheduling policies can still differ.
- `defaults`: keep the runtime's own ring and scheduler settings while retaining
  the selected driver and timer backend.

## Build an isolated report

The [report generator](support/bench_report/main.rs) reads Criterion's latest
`new/` estimates and the JSON files written by `tasks`, `nop` and `bench_timers`
under `arctic-data/`. It groups profiles and suites separately. A filtered run
only refreshes the selected results; older results remain in the report.

To compare just two runtimes without mixing in cached results, use a fresh
absolute `CRITERION_HOME` for both measurement and rendering:

```sh
export CRITERION_HOME="$PWD/target/tasks-only"
RUNTIME_BENCH_RUNTIMES=arctic,tokio cargo bench -p arctic-rt --bench tasks
cargo bench -p arctic-rt --bench bench_report
# Open $CRITERION_HOME/arctic/index.html
unset CRITERION_HOME
```

The HTML shows time (`ns/op`, lower is better) alongside throughput (`Mops/s`,
millions of operations per second, higher is better). Expand a table for `ops/sec`.
Parameterized scenarios use one line per runtime, with measured parameter values
on a logarithmic X axis and a linear Y axis. TCP echo groups connections by
payload size. Single-point comparisons use bars. Timer accuracy shows signed
error in µs instead. Links to Criterion's detailed
reports require the original directory tree. The system panel describes the
host that generated the report, not necessarily the host of cached measurements.
