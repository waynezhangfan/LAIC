//! LAIC Inspection Tool
//!
//! A CLI tool for debugging and inspecting LAIC services.

mod commands;

use clap::{Parser, Subcommand};

/// LAIC Inspection Tool
#[derive(Parser)]
#[command(name = "laic-inspect", about = "LAIC debugging and inspection tool")]
struct Cli {
    #[command(subcommand)]
    command: Commands,
}

#[derive(Subcommand)]
enum Commands {
    /// List all LAIC services
    List,
    /// Show details of a specific service
    Service {
        /// Service name to inspect
        name: String,
    },
    /// Clean up orphaned shared memory resources
    Cleanup {
        /// Force cleanup without confirmation
        #[arg(short, long)]
        force: bool,
    },
    /// Show system status
    Status,
}

fn main() {
    let cli = Cli::parse();

    let result = match cli.command {
        Commands::List => commands::list_services(),
        Commands::Service { name } => commands::inspect_service(&name),
        Commands::Cleanup { force } => commands::cleanup_resources(force),
        Commands::Status => commands::show_status(),
    };

    if let Err(e) = result {
        eprintln!("Error: {}", e);
        std::process::exit(1);
    }
}
