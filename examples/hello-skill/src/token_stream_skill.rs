//! Token Stream Skill Implementation
//!
//! A skill that simulates LLM token-by-token generation,
//! demonstrating realistic streaming response patterns.

use async_trait::async_trait;
use laic_core::{ArrowSerializable, SkillDescriptor};
use laic_sdk::prelude::*;

/// Token stream skill that simulates LLM token generation
///
/// This skill takes a prompt and generates a response token by token,
/// simulating the behavior of a real LLM inference engine.
pub struct TokenStreamSkill {
    descriptor: SkillDescriptor,
    /// Delay between tokens in milliseconds (simulates inference time)
    token_delay_ms: u64,
}

impl TokenStreamSkill {
    /// Create a new TokenStreamSkill with default settings (50ms delay)
    pub fn new() -> Self {
        Self::with_delay(50)
    }

    /// Create a new TokenStreamSkill with custom token delay
    pub fn with_delay(token_delay_ms: u64) -> Self {
        Self {
            descriptor: SkillDescriptor::new("token-stream", "Token Stream Skill", "1.0.0"),
            token_delay_ms,
        }
    }

    /// Simulate LLM response generation based on prompt
    fn generate_response(&self, prompt: &str) -> Vec<String> {
        // Simple response generation based on prompt keywords
        let response = if prompt.to_lowercase().contains("hello") {
            "Hello! How can I assist you today?"
        } else if prompt.to_lowercase().contains("code") {
            "Here's a simple example:\n```rust\nfn main() {\n    println!(\"Hello, LAIC!\");\n}\n```"
        } else if prompt.to_lowercase().contains("explain") {
            "Let me explain this concept step by step. First, we need to understand the basics. Then, we can dive into the details."
        } else {
            "I understand your request. Let me process that and provide a helpful response."
        };

        // Tokenize by words (simple tokenization)
        response
            .split_whitespace()
            .map(|s| format!("{} ", s))
            .collect()
    }
}

impl Default for TokenStreamSkill {
    fn default() -> Self {
        Self::new()
    }
}

#[async_trait(?Send)]
impl StreamingSkillHandler for TokenStreamSkill {
    async fn handle_stream(&self, request: SkillRequest, sender: StreamSender) -> Result<()> {
        // Deserialize prompt.
        //
        // Prefer Arrow IPC (Rust clients), but accept raw UTF-8 bytes as a
        // fallback so cross-language clients can exercise this example skill.
        let prompt: String = match ArrowSerializable::from_arrow_ipc(&request.payload) {
            Ok(prompt) => prompt,
            Err(_) => String::from_utf8_lossy(&request.payload).to_string(),
        };

        tracing::debug!(
            request_id = %request.request_id,
            prompt_len = %prompt.len(),
            "Generating token stream response"
        );

        // Generate tokens
        let tokens = self.generate_response(&prompt);
        let total_tokens = tokens.len();

        if total_tokens == 0 {
            sender.close()?;
            return Ok(());
        }

        // Stream tokens one by one
        for (i, token) in tokens.iter().enumerate() {
            let is_last = i == total_tokens - 1;

            // Serialize token to Arrow IPC
            let token_bytes = ArrowSerializable::to_arrow_ipc(token)?;

            if is_last {
                sender.finish(&token_bytes)?;
            } else {
                sender.send(&token_bytes)?;
                // Simulate inference delay
                tokio::time::sleep(tokio::time::Duration::from_millis(self.token_delay_ms)).await;
            }
        }

        tracing::debug!(
            request_id = %request.request_id,
            tokens_sent = %total_tokens,
            "Token stream completed"
        );

        Ok(())
    }

    fn descriptor(&self) -> SkillDescriptor {
        self.descriptor.clone()
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_token_stream_skill_descriptor() {
        let skill = TokenStreamSkill::new();
        let desc = skill.descriptor();
        assert_eq!(desc.id, "token-stream");
        assert_eq!(desc.name, "Token Stream Skill");
        assert_eq!(desc.version, "1.0.0");
    }

    #[test]
    fn test_token_stream_skill_custom_delay() {
        let skill = TokenStreamSkill::with_delay(100);
        assert_eq!(skill.token_delay_ms, 100);
    }

    #[test]
    fn test_generate_response_hello() {
        let skill = TokenStreamSkill::new();
        let tokens = skill.generate_response("hello world");
        assert!(!tokens.is_empty());
        assert!(tokens.iter().any(|t| t.contains("Hello")));
    }

    #[test]
    fn test_generate_response_code() {
        let skill = TokenStreamSkill::new();
        let tokens = skill.generate_response("show me some code");
        assert!(!tokens.is_empty());
    }

    #[test]
    fn test_generate_response_default() {
        let skill = TokenStreamSkill::new();
        let tokens = skill.generate_response("random query");
        assert!(!tokens.is_empty());
    }
}
