mod config;
mod engine;
mod loader;

use std::path::PathBuf;

use anyhow::Result;
use clap::Parser;

#[derive(Debug, Parser)]
#[command(name = "aelt")]
struct Cli {
    task_yaml: PathBuf,
}

fn main() -> Result<()> {
    let cli = Cli::parse();
    let cfg = config::load_config(&cli.task_yaml)?;
    engine::run_pipeline(&cfg)
}
