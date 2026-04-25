use globmemfs::cli::run_cli;
use globmemfs::types::Result;

#[tokio::main]
async fn main() -> Result<()> {
    run_cli().await?;
    Ok(())
}
