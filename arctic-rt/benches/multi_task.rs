mod support;

fn main() {
    let mut criterion = support::criterion();
    support::workloads::tasks(&mut criterion);
    criterion.final_summary();
}
