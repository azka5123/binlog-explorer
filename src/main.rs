use clap::Parser;
fn main() {
    if let Err(error) = binlog_explorer::cli::Cli::parse().run() {
        eprintln!("{error}");
        std::process::exit(1);
    }
}
