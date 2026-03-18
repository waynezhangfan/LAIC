//! Bidirectional Streaming Echo Skill Implementation
//!
//! A skill that reads chunks from the consumer (reverse direction)
//! and echoes each one back through the forward stream, demonstrating
//! bidirectional streaming capability.

use async_trait::async_trait;
use laic_core::SkillDescriptor;
use laic_sdk::prelude::*;

/// Bidirectional echo skill
///
/// Reads reverse chunks from the consumer and echoes each one back
/// through the forward stream. Useful for testing full-duplex
/// communication such as conversational AI input/output.
pub struct BidiEchoSkill {
    descriptor: SkillDescriptor,
}

impl BidiEchoSkill {
    /// Create a new BidiEchoSkill
    pub fn new() -> Self {
        Self {
            descriptor: SkillDescriptor::new("bidi-echo", "Bidi Echo Skill", "1.0.0"),
        }
    }
}

impl Default for BidiEchoSkill {
    fn default() -> Self {
        Self::new()
    }
}

#[async_trait(?Send)]
impl BidiStreamingSkillHandler for BidiEchoSkill {
    async fn handle_bidi_stream(
        &self,
        request: SkillRequest,
        sender: StreamSender,
        mut receiver: ReverseStreamReceiver,
    ) -> Result<()> {
        tracing::debug!(
            request_id = %request.request_id,
            skill_id = %request.skill_id,
            payload_size = %request.payload.len(),
            "Handling bidi echo request"
        );

        // Read reverse chunks and echo each one back
        loop {
            match receiver.next().await {
                Ok(Some(data)) => {
                    let is_done = receiver.is_finished();
                    if is_done {
                        sender.finish(&data)?;
                        break;
                    } else {
                        sender.send(&data)?;
                    }
                }
                Ok(None) => {
                    // Reverse stream ended without data
                    sender.close()?;
                    break;
                }
                Err(e) => {
                    // Cancel or error from consumer
                    tracing::debug!(
                        request_id = %request.request_id,
                        error = %e,
                        "Reverse stream error, closing forward stream"
                    );
                    sender.close()?;
                    break;
                }
            }
        }

        tracing::debug!(
            request_id = %request.request_id,
            "Bidi echo completed"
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
    fn test_bidi_echo_skill_descriptor() {
        let skill = BidiEchoSkill::new();
        let desc = skill.descriptor();
        assert_eq!(desc.id, "bidi-echo");
        assert_eq!(desc.name, "Bidi Echo Skill");
        assert_eq!(desc.version, "1.0.0");
    }

    #[test]
    fn test_bidi_echo_skill_default() {
        let skill = BidiEchoSkill::default();
        let desc = skill.descriptor();
        assert_eq!(desc.id, "bidi-echo");
    }
}
