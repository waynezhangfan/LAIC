//! Echo Skill Provider
//!
//! A simple provider that hosts the Echo skill.

use clap::Parser;
use hello_skill::{EchoSkill, StreamingEchoSkill, TokenStreamSkill};
use laic_sdk::config::LaicConfig;
use laic_sdk::prelude::*;
use std::time::Duration;
use tracing_subscriber::EnvFilter;

/// LAIC Echo Skill Provider
#[derive(Parser, Debug)]
#[command(name = "provider", about = "LAIC Echo Skill Provider")]
struct Args {
    /// Service name for the provider (determines IPC service names)
    #[arg(short, long, default_value = "echo")]
    name: String,

    /// Timeout in seconds after which the provider exits (0 = no timeout)
    #[arg(short, long, default_value = "0")]
    timeout: u64,

    /// Suppress output (quiet mode)
    #[arg(short, long, default_value = "false")]
    quiet: bool,

    /// Enable blob support for large payloads (>64KB)
    #[arg(short, long, default_value = "false")]
    blob: bool,

    /// Maximum blob size in bytes (default: 4MB, only used if --blob is enabled)
    #[arg(long, default_value = "4194304")]
    max_blob_size: u32,

    /// Enable streaming skill support
    #[arg(short, long, default_value = "false")]
    stream: bool,

    /// Enable token stream skill (LLM simulation)
    #[arg(long, default_value = "false")]
    token_stream: bool,

    /// Token delay in milliseconds for token-stream skill (default: 50ms)
    #[arg(long, default_value = "50")]
    token_delay: u64,

    /// Enable backpressure control for streaming (requires --stream or --token-stream)
    #[arg(long, default_value = "false")]
    backpressure: bool,
}

fn main() -> Result<()> {
    // Spawn a thread with larger stack size for safety
    // P1: Slice-based API uses heap allocation, but keep larger stack for other operations
    let handle = std::thread::Builder::new()
        .stack_size(8 * 1024 * 1024) // 8MB stack
        .spawn(|| {
            let runtime = tokio::runtime::Builder::new_current_thread()
                .enable_all()
                .build()
                .expect("Failed to create tokio runtime");
            runtime.block_on(async_main())
        })
        .expect("Failed to spawn thread");

    handle.join().expect("Thread panicked")
}

async fn async_main() -> Result<()> {
    let args = Args::parse();

    // Initialize tracing
    tracing_subscriber::fmt()
        .with_env_filter(
            EnvFilter::from_default_env()
                .add_directive("hello_skill=debug".parse().unwrap())
                .add_directive("laic_sdk=debug".parse().unwrap()),
        )
        .init();

    if !args.quiet {
        println!("=== LAIC Echo Skill Provider ===");
        println!();
    }

    // Create the provider with optional blob support
    let mut provider = if args.blob {
        let config = LaicConfig::new(&args.name).with_blob_support(args.max_blob_size);
        if !args.quiet {
            println!(
                "Blob support enabled (max size: {} bytes)",
                args.max_blob_size
            );
        }
        SkillProvider::with_config(config)?
    } else {
        SkillProvider::new(&args.name)?
    };
    if !args.quiet {
        println!("Created provider: {}", args.name);
    }

    // Enable backpressure control if requested
    if args.backpressure {
        provider.set_backpressure(true);
        if !args.quiet {
            println!("Backpressure control enabled");
        }
    }

    // Register the echo skill
    let echo_skill = EchoSkill::new();
    let descriptor = echo_skill.descriptor();
    provider.register(echo_skill).await?;
    if !args.quiet {
        println!(
            "Registered skill: {} v{} (id: {})",
            descriptor.name, descriptor.version, descriptor.id
        );
    }

    // Register streaming skill if enabled
    if args.stream {
        let streaming_skill = StreamingEchoSkill::new();
        let stream_desc = streaming_skill.descriptor();
        provider.register_streaming(streaming_skill).await?;
        if !args.quiet {
            println!(
                "Registered streaming skill: {} v{} (id: {})",
                stream_desc.name, stream_desc.version, stream_desc.id
            );
        }
    }

    // Register token stream skill if enabled
    if args.token_stream {
        let token_skill = TokenStreamSkill::with_delay(args.token_delay);
        let token_desc = token_skill.descriptor();
        provider.register_streaming(token_skill).await?;
        if !args.quiet {
            println!(
                "Registered token stream skill: {} v{} (id: {}, delay: {}ms)",
                token_desc.name, token_desc.version, token_desc.id, args.token_delay
            );
        }
    }

    if !args.quiet {
        println!();
        println!("Provider is running. Press Ctrl+C to stop.");
        println!();
    }

    // Print ready marker for test harness detection
    println!("PROVIDER_READY");

    // Build shutdown future based on args
    let shutdown = async move {
        let ctrl_c = tokio::signal::ctrl_c();

        if args.timeout > 0 {
            let timeout_duration = Duration::from_secs(args.timeout);
            tokio::select! {
                _ = ctrl_c => {
                    if !args.quiet {
                        println!();
                        println!("Shutdown signal received...");
                    }
                }
                _ = tokio::time::sleep(timeout_duration) => {
                    if !args.quiet {
                        println!();
                        println!("Timeout reached, shutting down...");
                    }
                }
            }
        } else {
            let _ = ctrl_c.await;
            if !args.quiet {
                println!();
                println!("Shutdown signal received...");
            }
        }
    };

    provider.run_until_shutdown(shutdown).await?;

    if !args.quiet {
        println!("Provider stopped.");
    }
    Ok(())
}
