use anyhow::Result;
use loadgen::tcp;

#[tokio::main]
async fn main() -> Result<()> {
    loadgen::run(tcp::echo).await
}
