use anyhow::Result;

fn main() -> Result<()> {
    server::run(server::tcp_buffer)
}
