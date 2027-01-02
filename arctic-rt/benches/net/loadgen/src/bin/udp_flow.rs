use anyhow::Result;
use loadgen::udp;

#[tokio::main]
async fn main() -> Result<()> {
    loadgen::run(udp::flow).await
}
