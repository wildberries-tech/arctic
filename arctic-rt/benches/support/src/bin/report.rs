//! Assemble a standalone runtime comparison from the latest local benchmark data.
//!
//! ```sh
//! # Optional: refresh the suites you want to compare.
//! cargo bench -p arctic-rt --bench compare
//! cargo bench -p arctic-rt --bench tasks --bench nop --bench bench_timers
//! cargo bench -p arctic-rt --bench bench_report
//! ```
//!
//! Open `target/criterion/arctic/index.html`. Profiles and suites are grouped separately.
//! Filtered runs replace only the selected results. For an isolated report, set the same
//! absolute `CRITERION_HOME` for all benchmark and report commands. The system panel
//! describes the report host; older Criterion data has no host metadata.
//!
//!

use arctic_rt_bench_support::report::{Result, make_report};

fn main() -> Result<()> {
    make_report()
}
