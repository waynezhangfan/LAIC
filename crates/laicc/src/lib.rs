//! LAIC IDL Compiler
//!
//! Parses `.laic` files and generates typed Rust/Python/TypeScript code for skill contracts.
//!
//! # Architecture
//!
//! `laicc` is a **pure text processor** — it does not depend on `laic-core` or Arrow.
//! It reads `.laic` IDL files, validates them, and emits source code that users compile
//! against `laic-core`.
//!
//! # Usage (build.rs)
//!
//! ```no_run
//! laicc::compile(&["contracts/echo.laic"])
//!     .out_dir(&std::env::var("OUT_DIR").unwrap())
//!     .rust()
//!     .run()
//!     .expect("laicc compile failed");
//! ```

pub mod ast;
mod codegen;
mod parser;
mod validate;

use std::fs;
use std::path::PathBuf;

pub use ast::LaicFile;
pub use codegen::rust::generate_rust_full;
pub use codegen::typescript::generate_typescript_full;
pub use codegen::{generate_python, generate_rust, generate_typescript};
pub use parser::parse;
pub use validate::validate;

/// Errors that can occur during compilation.
#[derive(Debug, thiserror::Error)]
pub enum CompileError {
    #[error("IO error: {0}")]
    Io(#[from] std::io::Error),
    #[error("Parse error in {file}: {message}")]
    Parse { file: String, message: String },
    #[error("Validation error in {file}: {message}")]
    Validation { file: String, message: String },
    #[error("Code generation error: {0}")]
    Codegen(String),
}

/// Result type for compilation operations.
pub type Result<T> = std::result::Result<T, CompileError>;

/// Entry point — create a [`CompileBuilder`] for the given `.laic` files.
pub fn compile(files: &[&str]) -> CompileBuilder {
    CompileBuilder {
        files: files.iter().map(PathBuf::from).collect(),
        out_dir: None,
        gen_rust: false,
        gen_python: false,
        gen_typescript: false,
    }
}

/// Builder for configuring and running the LAIC IDL compiler.
pub struct CompileBuilder {
    files: Vec<PathBuf>,
    out_dir: Option<PathBuf>,
    gen_rust: bool,
    gen_python: bool,
    gen_typescript: bool,
}

impl CompileBuilder {
    /// Set the output directory for generated code.
    pub fn out_dir(mut self, dir: &str) -> Self {
        self.out_dir = Some(PathBuf::from(dir));
        self
    }

    /// Enable Rust code generation.
    pub fn rust(mut self) -> Self {
        self.gen_rust = true;
        self
    }

    /// Enable Python code generation.
    pub fn python(mut self) -> Self {
        self.gen_python = true;
        self
    }

    /// Enable TypeScript code generation.
    pub fn typescript(mut self) -> Self {
        self.gen_typescript = true;
        self
    }

    /// Run the compiler pipeline: parse → validate → codegen.
    pub fn run(self) -> Result<()> {
        let out_dir = self
            .out_dir
            .ok_or_else(|| CompileError::Codegen("out_dir not set".to_string()))?;

        if !self.gen_rust && !self.gen_python && !self.gen_typescript {
            return Err(CompileError::Codegen(
                "No code generation target specified. Call .rust(), .python(), and/or .typescript()".to_string(),
            ));
        }

        fs::create_dir_all(&out_dir)?;

        for file_path in &self.files {
            let source = fs::read_to_string(file_path).map_err(CompileError::Io)?;
            let file_name = file_path
                .file_name()
                .unwrap_or_default()
                .to_string_lossy()
                .to_string();

            // Parse
            let laic_file = parse(&source).map_err(|msg| CompileError::Parse {
                file: file_name.clone(),
                message: msg,
            })?;

            // Validate
            validate(&laic_file).map_err(|msg| CompileError::Validation {
                file: file_name.clone(),
                message: msg,
            })?;

            // Derive output stem from file name: "embedding.laic" -> "embedding_laic"
            let stem = file_path
                .file_stem()
                .unwrap_or_default()
                .to_string_lossy()
                .replace('-', "_");

            // Generate Rust
            if self.gen_rust {
                let code = generate_rust_full(&laic_file);
                let out_path = out_dir.join(format!("{}_laic.rs", stem));
                fs::write(&out_path, code)?;
            }

            // Generate Python
            if self.gen_python {
                let code = generate_python(&laic_file);
                let out_path = out_dir.join(format!("{}_laic.py", stem));
                fs::write(&out_path, code)?;
            }

            // Generate TypeScript
            if self.gen_typescript {
                let code = generate_typescript_full(&laic_file);
                let out_path = out_dir.join(format!("{}_laic.ts", stem));
                fs::write(&out_path, code)?;
            }

            // Tell Cargo to rerun if the .laic file changes (only useful in build.rs)
            if std::env::var_os("OUT_DIR").is_some() {
                println!("cargo:rerun-if-changed={}", file_path.display());
            }
        }

        Ok(())
    }
}

/// Convenience function to compile a single `.laic` source string and return
/// generated Rust code. Useful for tests.
pub fn compile_to_rust(source: &str) -> Result<String> {
    let laic_file = parse(source).map_err(|msg| CompileError::Parse {
        file: "<inline>".to_string(),
        message: msg,
    })?;
    validate(&laic_file).map_err(|msg| CompileError::Validation {
        file: "<inline>".to_string(),
        message: msg,
    })?;
    Ok(generate_rust_full(&laic_file))
}

/// Convenience function to compile a single `.laic` source string and return
/// generated Python code. Useful for tests.
pub fn compile_to_python(source: &str) -> Result<String> {
    let laic_file = parse(source).map_err(|msg| CompileError::Parse {
        file: "<inline>".to_string(),
        message: msg,
    })?;
    validate(&laic_file).map_err(|msg| CompileError::Validation {
        file: "<inline>".to_string(),
        message: msg,
    })?;
    Ok(generate_python(&laic_file))
}

/// Convenience function to compile a single `.laic` source string and return
/// generated TypeScript code. Useful for tests.
pub fn compile_to_typescript(source: &str) -> Result<String> {
    let laic_file = parse(source).map_err(|msg| CompileError::Parse {
        file: "<inline>".to_string(),
        message: msg,
    })?;
    validate(&laic_file).map_err(|msg| CompileError::Validation {
        file: "<inline>".to_string(),
        message: msg,
    })?;
    Ok(generate_typescript_full(&laic_file))
}
