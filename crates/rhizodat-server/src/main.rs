//! `rhizodat-server`: see the crate documentation and `--help`.

use rhizodat_server::config::{Config, USAGE};

#[tokio::main]
async fn main() -> std::process::ExitCode {
    let args: Vec<String> = std::env::args().skip(1).collect();
    if args.iter().any(|a| a == "-h" || a == "--help") {
        print!("{USAGE}");
        return std::process::ExitCode::SUCCESS;
    }
    let config = match Config::parse(args) {
        Ok(config) => config,
        Err(e) => {
            eprintln!("rhizodat-server: {e}\n\n{USAGE}");
            return std::process::ExitCode::from(2);
        }
    };
    match rhizodat_server::serve(config).await {
        Ok(()) => std::process::ExitCode::SUCCESS,
        Err(e) => {
            eprintln!("rhizodat-server: {e}");
            std::process::ExitCode::FAILURE
        }
    }
}
