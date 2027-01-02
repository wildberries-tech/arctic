use anyhow::Result;

fn main() -> Result<()> {
    server::run(server::udp_echo)
}
