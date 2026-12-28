# Runtime benchmarks

Run these commands from the repository root on Linux with `io_uring` enabled.
If you run in a container, make sure its security policy allows `io_uring` system calls.

## Quick start

Run all four suites, then build the HTML comparison report:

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
| `cargo bench -p arctic-rt --bench tasks` | Spawn, spawn + join, yield, wakeup, ping-pong and cancellation |
| `cargo bench -p arctic-rt --bench bench_timers` | Create and cancel 1k–1M timers, expire 10k at once, check accuracy at 1 ms, 10 ms, 100 ms and 1 s |
| `cargo bench -p arctic-rt --bench nop` | One million `io_uring` NOPs across 1, 10, 100 or 1,000 tasks |
| `cargo bench -p arctic-rt --bench compare` | TCP echo over loopback (Criterion) |

To run all microbenchmarks without TCP:

```sh
cargo bench -p arctic-rt --bench tasks --bench bench_timers --bench nop
```

`tasks` measures `spawn`, `spawn_join`, `yield`, `wakeup` and `cancellation`
at 1, 32, 256, 1,024 and 10,000 concurrent tasks. Yield counts individual
self-wakes across all workers, not batches. Wakeup includes joining parked workers.

The `cancellation` charts compare `Abortable` cancellation plus join on all
runtimes with an additional `arctic-scoped` series: synchronous handle drop
for parked `spawn_scoped` tasks, without a separate join.

`ping_pong_waker` and `ping_pong_channel` each measure 4,096 round trips between
two tasks after one warmup exchange, using local wakers or bounded `futures`
MPSC channels respectively. Task results use the median of 31 timed batches
after five warmups, with a separate allocation pass.

## Select runtimes and profiles

`RUNTIME_BENCH_RUNTIMES` selects runtimes in comma-separated execution order.
By default, each suite runs all the runtimes it supports.

| Suite | Supported runtimes |
| --- | --- |
| `tasks`, `bench_timers` | `arctic`, `tokio`, `tokio-uring`, `compio`, `glommio`, `monoio`, `smol` |
| `nop` | `arctic`, `tokio-uring`, `compio`, `glommio` |
| `compare` | `arctic`, `compio`, `tokio` |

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

## Compare both profiles

The report shows settings for both profiles, but charts only for saved results.
If you ran the quick start, `matched` is already available. Add the other profile
and rebuild the report in the same results directory:

```sh
RUNTIME_BENCH_PROFILE=defaults cargo bench -p arctic-rt
cargo bench -p arctic-rt --bench bench_report
```

For a shorter comparison, select the same suite for each profile:

```sh
RUNTIME_BENCH_PROFILE=matched cargo bench -p arctic-rt --bench tasks
RUNTIME_BENCH_PROFILE=defaults cargo bench -p arctic-rt --bench tasks
cargo bench -p arctic-rt --bench bench_report
```

`RUNTIME_BENCH_PROFILE` selects the settings for a measurement run. Setting it
only on `bench_report` does not create new results or filter existing ones.

The settings table describes the current builders and versions from the workspace `Cargo.lock`
embedded when compiling the report. Measurement tables use the version saved by the benchmark
itself. The custom suites store `runtime_version` in each JSON batch. Criterion TCP echo writes
`runtime-version.txt` next to the updated estimates without changing benchmark IDs. A dash in
the measurement version column means that the version was not recorded, for example in older runs.
After updating drivers, verify the main ring sizes and flags for each profile
with `strace -f -e io_uring_setup`. Use a separate results directory for traced
runs so their timings do not replace the measurements used for comparison.

## Build an isolated report

The [report generator](support/bench_report/main.rs) reads Criterion's latest
TCP echo `new/` estimates and the JSON files written by `tasks`, `nop` and `bench_timers`
under `arctic-data/`. It groups profiles and suites separately. A filtered run
only refreshes the selected results; older results remain in the report.
After upgrading, rerun `tasks` to replace the old fixed-size measurements.
The report ignores legacy task results, including the retired Criterion groups.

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
