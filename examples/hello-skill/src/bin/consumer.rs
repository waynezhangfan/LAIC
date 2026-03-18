//! Echo Skill Consumer
//!
//! A simple consumer that invokes the Echo skill via IPC.

use clap::Parser;
use laic_sdk::prelude::*;
use std::time::Duration;
use tracing_subscriber::EnvFilter;

/// LAIC Echo Skill Consumer
#[derive(Parser, Debug)]
#[command(name = "consumer", about = "LAIC Echo Skill Consumer")]
struct Args {
    /// Service name of the provider to connect to
    #[arg(short, long, default_value = "echo")]
    name: String,

    /// Message to send (if not specified, runs default test messages)
    #[arg(short, long)]
    message: Option<String>,

    /// Timeout in seconds for the operation
    #[arg(short, long, default_value = "5")]
    timeout: u64,

    /// Suppress output (quiet mode)
    #[arg(short, long, default_value = "false")]
    quiet: bool,

    /// Exit with error code if echo doesn't match
    #[arg(long, default_value = "false")]
    strict: bool,
}

#[tokio::main]
async fn main() -> Result<()> {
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
        println!("=== LAIC Echo Skill Consumer ===");
        println!();
    }

    // Create the consumer
    let consumer = SkillConsumer::new("echo-consumer")?;
    if !args.quiet {
        println!("Created consumer: echo-consumer");
    }

    // Connect to the provider
    consumer.connect(&args.name).await?;
    if !args.quiet {
        println!("Connected to provider: {}", args.name);
        println!();
    }

    let timeout_duration = Duration::from_secs(args.timeout);

    // Determine messages to send
    let messages: Vec<String> = if let Some(msg) = args.message {
        vec![msg]
    } else {
        vec![
            "Hello, LAIC!".to_string(),
            "Zero-copy IPC test".to_string(),
            "Third message".to_string(),
        ]
    };

    let mut all_matched = true;

    for (i, msg) in messages.iter().enumerate() {
        if !args.quiet {
            println!("Test {}: Sending \"{}\"", i + 1, msg);
        }

        // Send raw bytes as payload (EchoSkill echoes back the payload directly)
        let payload = msg.as_bytes().to_vec();

        let response = consumer
            .invoke_on_provider::<Vec<u8>, Vec<u8>>(
                &args.name,
                "echo",
                payload.clone(),
                timeout_duration,
            )
            .await?;

        let received = String::from_utf8_lossy(&response);

        if !args.quiet {
            println!("  Received: \"{}\"", received);
        }

        if response == payload {
            if !args.quiet {
                println!("  Status: OK (echo matched)");
            }
            // Print success marker for test harness
            println!("ECHO_SUCCESS:{}", i + 1);
        } else {
            if !args.quiet {
                println!("  Status: MISMATCH!");
            }
            all_matched = false;
        }

        if !args.quiet {
            println!();
        }
    }

    if !args.quiet {
        println!("All echo tests completed!");
    }

    if args.strict && !all_matched {
        std::process::exit(1);
    }

    Ok(())
}
