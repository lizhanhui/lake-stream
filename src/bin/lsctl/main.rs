mod cli;
mod commands;
mod output;
mod partition;

use clap::Parser;

use cli::Cli;

#[tokio::main]
async fn main() {
    let cli = Cli::parse();
    if let Err(err) = commands::run(cli).await {
        eprintln!("Error: {err}");
        std::process::exit(1);
    }
}
