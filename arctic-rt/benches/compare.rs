mod support;

fn main() {
    let mut criterion = support::criterion();

    support::tcp::bench(&mut criterion);
    criterion.final_summary();
}
