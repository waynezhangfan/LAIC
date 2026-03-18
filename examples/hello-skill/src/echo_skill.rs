//! Echo Skill Implementation
//!
//! A simple skill that echoes back the input payload.

use async_trait::async_trait;
use laic_core::SkillDescriptor;
use laic_sdk::prelude::*;

/// Echo skill that returns the input as output
pub struct EchoSkill {
    descriptor: SkillDescriptor,
}

impl EchoSkill {
    /// Create a new EchoSkill instance
    pub fn new() -> Self {
        Self {
            descriptor: SkillDescriptor::new("echo", "Echo Skill", "1.0.0"),
        }
    }
}

impl Default for EchoSkill {
    fn default() -> Self {
        Self::new()
    }
}

#[async_trait]
impl SkillHandler for EchoSkill {
    async fn handle(&self, request: SkillRequest) -> Result<SkillResponse> {
        // Echo skill simply returns the input payload as output
        tracing::debug!(
            request_id = %request.request_id,
            skill_id = %request.skill_id,
            payload_size = %request.payload.len(),
            "Handling echo request"
        );

        Ok(SkillResponse::success(request.request_id, request.payload))
    }

    fn descriptor(&self) -> SkillDescriptor {
        self.descriptor.clone()
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_echo_skill_descriptor() {
        let skill = EchoSkill::new();
        let desc = skill.descriptor();
        assert_eq!(desc.id, "echo");
        assert_eq!(desc.name, "Echo Skill");
        assert_eq!(desc.version, "1.0.0");
    }

    #[tokio::test]
    async fn test_echo_skill_handle() {
        let skill = EchoSkill::new();
        let request = SkillRequest {
            request_id: 123,
            skill_id: "echo".to_string(),
            payload: vec![1, 2, 3, 4, 5],
            timestamp_ns: 0,
            metadata: Metadata::new(),
        };

        let response = skill.handle(request.clone()).await.unwrap();
        assert_eq!(response.request_id, 123);
        assert_eq!(response.status, ResponseStatus::Success);
        assert_eq!(response.payload, vec![1, 2, 3, 4, 5]);
    }
}
