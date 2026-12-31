//! sqlson command line entry point.
use std::process::ExitCode;

use clap::Parser;
use sqlson_cli::{Cli, ErrorFormat, run};

fn main() -> ExitCode {
    let cli = Cli::parse();
    let error_format = cli.error_format;
    match run(cli) {
        Ok(()) => ExitCode::SUCCESS,
        Err(error) => {
            if error_format != ErrorFormat::Json {
                eprintln!("Error: {error:?}");
            }
            ExitCode::FAILURE
        }
    }
}
