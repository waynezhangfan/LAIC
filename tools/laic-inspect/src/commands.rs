//! Command implementations for laic-inspect

use colored::Colorize;
use laic_core::platform;
use std::fs;
use std::path::PathBuf;

type Result<T> = std::result::Result<T, Box<dyn std::error::Error>>;

/// Get the iceoryx2 shared memory directory
fn get_shm_dir() -> PathBuf {
    if cfg!(windows) {
        PathBuf::from(r"C:\Temp\iceoryx2")
    } else {
        PathBuf::from("/tmp/iceoryx2")
    }
}

/// List all LAIC services
pub fn list_services() -> Result<()> {
    println!("{}", "LAIC Services".bold().cyan());
    println!("{}", "=".repeat(50));

    let shm_dir = get_shm_dir();
    if !shm_dir.exists() {
        println!("{}", "No shared memory directory found.".yellow());
        println!("Path: {}", shm_dir.display());
        return Ok(());
    }

    let mut service_count = 0;
    let mut total_size: u64 = 0;

    // List services directory
    let services_dir = shm_dir.join("services");
    if services_dir.exists() {
        println!("\n{}", "Services:".bold());
        for entry in fs::read_dir(&services_dir)? {
            let entry = entry?;
            let name = entry.file_name().to_string_lossy().to_string();
            let metadata = entry.metadata()?;
            let size = metadata.len();
            total_size += size;
            service_count += 1;

            let size_str = format_size(size);
            if name.starts_with("laic") {
                println!("  {} {} ({})", "[LAIC]".green(), name, size_str);
            } else {
                println!("  {} {} ({})", "[OTHER]".dimmed(), name, size_str);
            }
        }
    }

    println!("\n{}", "Summary:".bold());
    println!("  Services: {}", service_count);
    println!("  Total size: {}", format_size(total_size));
    println!("  SHM path: {}", shm_dir.display());

    Ok(())
}

/// Inspect a specific service
pub fn inspect_service(name: &str) -> Result<()> {
    println!("{} {}", "Service:".bold().cyan(), name);
    println!("{}", "=".repeat(50));

    let shm_dir = get_shm_dir();
    let services_dir = shm_dir.join("services");

    // Find matching services
    let mut found = false;
    if services_dir.exists() {
        for entry in fs::read_dir(&services_dir)? {
            let entry = entry?;
            let entry_name = entry.file_name().to_string_lossy().to_string();
            if entry_name.contains(name) {
                found = true;
                let metadata = entry.metadata()?;
                println!("\n{}", "Found:".green());
                println!("  Name: {}", entry_name);
                println!("  Size: {}", format_size(metadata.len()));
                println!("  Path: {}", entry.path().display());
            }
        }
    }

    if !found {
        println!(
            "{}",
            format!("No service matching '{}' found.", name).yellow()
        );
    }

    Ok(())
}

/// Clean up orphaned resources
pub fn cleanup_resources(force: bool) -> Result<()> {
    println!("{}", "Cleanup Shared Memory Resources".bold().cyan());
    println!("{}", "=".repeat(50));

    let shm_dir = get_shm_dir();
    if !shm_dir.exists() {
        println!("{}", "No shared memory directory found.".green());
        return Ok(());
    }

    if !force {
        println!(
            "{}",
            "WARNING: This will remove all iceoryx2 shared memory!"
                .red()
                .bold()
        );
        println!("Use --force to confirm.");
        return Ok(());
    }

    // Remove the directory
    println!("Removing: {}", shm_dir.display());
    fs::remove_dir_all(&shm_dir)?;
    println!("{}", "Cleanup complete.".green());

    Ok(())
}

/// Show system status
pub fn show_status() -> Result<()> {
    println!("{}", "LAIC System Status".bold().cyan());
    println!("{}", "=".repeat(50));

    // Platform info
    println!("\n{}", "Platform:".bold());
    println!("  OS: {}", platform::platform_name());
    println!("  Elevated: {}", platform::is_elevated());

    // Shared memory info
    let shm_dir = get_shm_dir();
    println!("\n{}", "Shared Memory:".bold());
    println!("  Path: {}", shm_dir.display());
    println!("  Exists: {}", shm_dir.exists());

    if shm_dir.exists() {
        let mut total_size: u64 = 0;
        let mut file_count = 0;
        count_dir_size(&shm_dir, &mut total_size, &mut file_count)?;
        println!("  Files: {}", file_count);
        println!("  Total size: {}", format_size(total_size));
    }

    // iceoryx2 info
    println!("\n{}", "iceoryx2:".bold());
    println!("  Version: 0.4.x");
    println!(
        "  RouDi required: {} (decentralized architecture)",
        "No".green()
    );

    Ok(())
}

/// Format size in human-readable format
fn format_size(bytes: u64) -> String {
    const KB: u64 = 1024;
    const MB: u64 = KB * 1024;
    const GB: u64 = MB * 1024;

    if bytes >= GB {
        format!("{:.2} GB", bytes as f64 / GB as f64)
    } else if bytes >= MB {
        format!("{:.2} MB", bytes as f64 / MB as f64)
    } else if bytes >= KB {
        format!("{:.2} KB", bytes as f64 / KB as f64)
    } else {
        format!("{} B", bytes)
    }
}

/// Count directory size recursively
fn count_dir_size(dir: &PathBuf, total: &mut u64, count: &mut usize) -> Result<()> {
    if dir.is_dir() {
        for entry in fs::read_dir(dir)? {
            let entry = entry?;
            let path = entry.path();
            if path.is_dir() {
                count_dir_size(&path, total, count)?;
            } else {
                *total += entry.metadata()?.len();
                *count += 1;
            }
        }
    }
    Ok(())
}
