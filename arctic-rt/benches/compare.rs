fn main() {
    let mut criterion = arctic_rt_bench_support::criterion();
    arctic_rt_bench_support::tcp::bench(&mut criterion);
    criterion.final_summary();
}
