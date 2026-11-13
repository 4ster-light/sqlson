//! sqlson command line entry point.
use clap::Parser;
use sqlson_cli::{Cli, run};

fn main() -> anyhow::Result<()> {
    run(Cli::parse())
}
