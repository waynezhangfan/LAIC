//! LAIC IDL Compiler CLI
//!
//! Compiles `.laic` skill contract files into typed Rust, Python, and TypeScript code.

use clap::Parser;
use colored::Colorize;
use std::path::PathBuf;
use std::process;
use std::time::Instant;

/// LAIC IDL Compiler — generate typed code from .laic skill contracts.
#[derive(Parser)]
#[command(
    name = "laicc",
    version,
    about = "Compile .laic skill contracts into typed Rust, Python, and TypeScript code",
    after_help = "Examples:\n  laicc --rust -o gen/ contracts/echo.laic\n  laicc --rust --python --typescript -o src/gen/ contracts/*.laic"
)]
struct Cli {
    /// Input .laic files to compile
    #[arg(required = true)]
    files: Vec<PathBuf>,

    /// Output directory for generated code
    #[arg(short, long, default_value = ".")]
    out_dir: PathBuf,

    /// Generate Rust code (.rs)
    #[arg(long)]
    rust: bool,

    /// Generate Python code (.py)
    #[arg(long)]
    python: bool,

    /// Generate TypeScript code (.ts)
    #[arg(long)]
    typescript: bool,

    /// Check syntax only, do not generate code
    #[arg(long)]
    check: bool,

    /// Suppress output except errors
    #[arg(short, long)]
    quiet: bool,
}

fn main() {
    let cli = Cli::parse();

    if let Err(code) = run(cli) {
        process::exit(code);
    }
}

fn run(cli: Cli) -> Result<(), i32> {
    let start = Instant::now();

    // Validate arguments
    if !cli.check && !cli.rust && !cli.python && !cli.typescript {
        eprintln!(
            "{} no target specified; use --rust, --python, --typescript, or --check",
            "error:".red().bold()
        );
        return Err(1);
    }

    // Collect and validate input files
    let files = collect_files(&cli.files)?;
    if files.is_empty() {
        eprintln!(
            "{} no .laic files found in the given paths",
            "error:".red().bold()
        );
        return Err(1);
    }

    // Check-only mode
    if cli.check {
        return run_check(&files, cli.quiet);
    }

    // Build the compiler pipeline
    let file_strs: Vec<&str> = files.iter().map(|p| p.to_str().unwrap()).collect();
    let mut builder = laicc::compile(&file_strs).out_dir(cli.out_dir.to_str().unwrap());

    if cli.rust {
        builder = builder.rust();
    }
    if cli.python {
        builder = builder.python();
    }
    if cli.typescript {
        builder = builder.typescript();
    }

    match builder.run() {
        Ok(()) => {
            if !cli.quiet {
                let elapsed = start.elapsed();
                let targets = format_targets(cli.rust, cli.python, cli.typescript);
                println!(
                    "{} compiled {} file(s) → {} [{}ms]",
                    "done:".green().bold(),
                    files.len(),
                    targets,
                    elapsed.as_millis()
                );
            }
            Ok(())
        }
        Err(e) => {
            print_compile_error(&e);
            Err(1)
        }
    }
}

/// Check-only mode: parse and validate all files without generating code.
fn run_check(files: &[PathBuf], quiet: bool) -> Result<(), i32> {
    let mut errors = 0;

    for path in files {
        let source = match std::fs::read_to_string(path) {
            Ok(s) => s,
            Err(e) => {
                eprintln!("{} {}: {}", "error:".red().bold(), path.display(), e);
                errors += 1;
                continue;
            }
        };

        let file_name = path.file_name().unwrap_or_default().to_string_lossy();

        match laicc::parse(&source) {
            Ok(laic_file) => {
                if let Err(msg) = laicc::validate(&laic_file) {
                    eprintln!("{} {}: {}", "error:".red().bold(), file_name, msg);
                    errors += 1;
                } else if !quiet {
                    println!(
                        "{} {} ({} skill{})",
                        "ok:".green().bold(),
                        file_name,
                        laic_file.skills.len(),
                        if laic_file.skills.len() == 1 { "" } else { "s" }
                    );
                }
            }
            Err(msg) => {
                eprintln!("{} {}: {}", "error:".red().bold(), file_name, msg);
                errors += 1;
            }
        }
    }

    if errors > 0 {
        eprintln!(
            "\n{} {} error(s) in {} file(s)",
            "failed:".red().bold(),
            errors,
            files.len()
        );
        Err(1)
    } else {
        if !quiet {
            println!(
                "\n{} all {} file(s) valid",
                "ok:".green().bold(),
                files.len()
            );
        }
        Ok(())
    }
}

/// Collect .laic files, expanding directories if given.
fn collect_files(paths: &[PathBuf]) -> Result<Vec<PathBuf>, i32> {
    let mut files = Vec::new();

    for path in paths {
        if !path.exists() {
            eprintln!(
                "{} file not found: {}",
                "error:".red().bold(),
                path.display()
            );
            return Err(1);
        }

        if path.is_dir() {
            // Scan directory for .laic files
            match std::fs::read_dir(path) {
                Ok(entries) => {
                    for entry in entries.flatten() {
                        let p = entry.path();
                        if p.extension().is_some_and(|ext| ext == "laic") {
                            files.push(p);
                        }
                    }
                }
                Err(e) => {
                    eprintln!(
                        "{} cannot read directory {}: {}",
                        "error:".red().bold(),
                        path.display(),
                        e
                    );
                    return Err(1);
                }
            }
        } else {
            files.push(path.clone());
        }
    }

    files.sort();
    Ok(files)
}

/// Format target language names for display.
fn format_targets(rust: bool, python: bool, typescript: bool) -> String {
    let mut targets = Vec::new();
    if rust {
        targets.push("Rust");
    }
    if python {
        targets.push("Python");
    }
    if typescript {
        targets.push("TypeScript");
    }
    targets.join(" + ")
}

/// Print a user-friendly compile error message.
fn print_compile_error(err: &laicc::CompileError) {
    match err {
        laicc::CompileError::Io(e) => {
            eprintln!("{} {}", "error:".red().bold(), e);
        }
        laicc::CompileError::Parse { file, message } => {
            eprintln!(
                "{} parse error in {}\n  {}",
                "error:".red().bold(),
                file.bold(),
                message
            );
        }
        laicc::CompileError::Validation { file, message } => {
            eprintln!(
                "{} validation error in {}\n  {}",
                "error:".red().bold(),
                file.bold(),
                message
            );
        }
        laicc::CompileError::Codegen(msg) => {
            eprintln!("{} codegen: {}", "error:".red().bold(), msg);
        }
    }
}
