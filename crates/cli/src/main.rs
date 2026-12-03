//! The `pregona` binary: argument parsing and output only. All behaviour
//! lives in `pregona-core` and `pregona-adapters`.

mod cli;
mod commands;
mod output;

use clap::Parser;
use std::process::ExitCode;

/// An error that maps to a specific exit code. Anything else exits with 1.
#[derive(Debug)]
pub struct Exit(pub u8);

impl std::fmt::Display for Exit {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "exit {}", self.0)
    }
}

impl std::error::Error for Exit {}

fn init_logging(verbose: u8, color: bool) {
    use tracing_subscriber::EnvFilter;
    let default = match verbose {
        0 => "warn",
        1 => "warn,pregona=debug,pregona_core=debug,pregona_adapters=debug",
        _ => "warn,pregona=trace,pregona_core=trace,pregona_adapters=trace",
    };
    let filter = EnvFilter::try_from_env("PREGONA_LOG").unwrap_or_else(|_| EnvFilter::new(default));
    let _ = tracing_subscriber::fmt()
        .with_env_filter(filter)
        .with_writer(std::io::stderr)
        .with_ansi(color)
        .with_target(false)
        .try_init();
}

fn main() -> ExitCode {
    let cli = match cli::Cli::try_parse() {
        Ok(c) => c,
        Err(e) => {
            let _ = e.print();
            // --help and --version are not errors; every usage error exits 1.
            return match e.kind() {
                clap::error::ErrorKind::DisplayHelp | clap::error::ErrorKind::DisplayVersion => {
                    ExitCode::SUCCESS
                }
                _ => ExitCode::from(1),
            };
        }
    };
    let out = output::Out::new(cli.global.json, cli.global.no_color);
    init_logging(cli.global.verbose, out.color && !cli.global.no_color);

    let rt = match tokio::runtime::Builder::new_multi_thread()
        .enable_all()
        .build()
    {
        Ok(rt) => rt,
        Err(e) => {
            eprintln!("error: cannot start runtime: {e}");
            return ExitCode::from(1);
        }
    };
    match rt.block_on(commands::dispatch(cli, out)) {
        Ok(code) => ExitCode::from(code),
        Err(e) => {
            if let Some(Exit(code)) = e.downcast_ref::<Exit>() {
                return ExitCode::from(*code);
            }
            eprintln!("{} {e:#}", out.paint("error:", "31"));
            ExitCode::from(1)
        }
    }
}
