use anyhow::Result;

fn main() -> Result<()> {
    server::run(server::multishot)
}
