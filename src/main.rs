use anyhow::Result;
use clap::Parser;
use codecrafters_bittorrent::{run_client, Cli}; // Import from our library

#[tokio::main]
async fn main() -> Result<()> {
    // Initialize the logging subscriber.
    tracing_subscriber::fmt()
        .with_writer(std::io::stderr)
        .init();

    // Parse command-line arguments into our Cli struct.
    let cli = Cli::parse();

    // Delegate all further logic to the run_client function in our library.
    // This keeps the main executable entry point clean and simple.
    run_client(cli).await?;

    Ok(())
}
