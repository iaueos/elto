mod config;
mod engine;
mod loader;
mod messages;

use std::path::PathBuf;

use clap::Parser;

#[derive(Debug, Parser)]
#[command(name = "elto")]
struct Cli {
    task_yaml: PathBuf,
}

fn main() {
    let cli = Cli::parse();
    let cfg = match config::load_config(&cli.task_yaml) {
        Ok(c) => c,
        Err(e) => {
            eprintln!("{}", messages::format_error_actionable(&e));
            std::process::exit(1);
        }
    };
    if let Err(e) = engine::run_pipeline(&cfg) {
        eprintln!("{}", messages::format_error_actionable(&e));
        std::process::exit(1);
    }
}
