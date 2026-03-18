//! Streaming Echo Skill Implementation
//!
//! A skill that echoes back the input payload in chunks,
//! demonstrating streaming response capability.

use async_trait::async_trait;
use laic_core::SkillDescriptor;
use laic_sdk::prelude::*;

/// Streaming echo skill that returns the input in chunks
///
/// This skill splits the input payload into fixed-size chunks
/// and sends them back one at a time, simulating LLM token streaming.
pub struct StreamingEchoSkill {
    descriptor: SkillDescriptor,
    /// Size of each chunk in bytes
    chunk_size: usize,
}

impl StreamingEchoSkill {
    /// Create a new StreamingEchoSkill with default chunk size (64 bytes)
    pub fn new() -> Self {
        Self::with_chunk_size(64)
    }

    /// Create a new StreamingEchoSkill with custom chunk size
    pub fn with_chunk_size(chunk_size: usize) -> Self {
        Self {
            descriptor: SkillDescriptor::new("streaming-echo", "Streaming Echo Skill", "1.0.0"),
            chunk_size,
        }
    }
}

impl Default for StreamingEchoSkill {
    fn default() -> Self {
        Self::new()
    }
}

#[async_trait(?Send)]
impl StreamingSkillHandler for StreamingEchoSkill {
    async fn handle_stream(&self, request: SkillRequest, sender: StreamSender) -> Result<()> {
        tracing::debug!(
            request_id = %request.request_id,
            skill_id = %request.skill_id,
            payload_size = %request.payload.len(),
            chunk_size = %self.chunk_size,
            "Handling streaming echo request"
        );

        let payload = &request.payload;
        let total_len = payload.len();

        if total_len == 0 {
            // Empty payload - just close the stream
            sender.close()?;
            return Ok(());
        }

        // Split payload into chunks and send
        let mut offset = 0;
        while offset < total_len {
            let end = std::cmp::min(offset + self.chunk_size, total_len);
            let chunk = &payload[offset..end];
            let is_last = end >= total_len;

            if is_last {
                sender.finish(chunk)?;
            } else {
                sender.send(chunk)?;
            }

            offset = end;

            // Small delay to simulate real streaming (e.g., LLM token generation)
            tokio::time::sleep(tokio::time::Duration::from_millis(1)).await;
        }

        tracing::debug!(
            request_id = %request.request_id,
            chunks_sent = %total_len.div_ceil(self.chunk_size),
            "Streaming echo completed"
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
    fn test_streaming_echo_skill_descriptor() {
        let skill = StreamingEchoSkill::new();
        let desc = skill.descriptor();
        assert_eq!(desc.id, "streaming-echo");
        assert_eq!(desc.name, "Streaming Echo Skill");
        assert_eq!(desc.version, "1.0.0");
    }

    #[test]
    fn test_streaming_echo_skill_custom_chunk_size() {
        let skill = StreamingEchoSkill::with_chunk_size(128);
        assert_eq!(skill.chunk_size, 128);
    }
}
