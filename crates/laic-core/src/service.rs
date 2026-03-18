//! Service Identification and Discovery
//!
//! Defines types for service identification and discovery interfaces.

use crate::contract::SkillDescriptor;
use crate::error::Result;

/// Service identifier for LAIC services
///
/// This is a string-based identifier that follows the naming convention:
/// `laic.<category>.<name>` (e.g., `laic.skill.echo`)
#[derive(Debug, Clone, PartialEq, Eq, Hash)]
pub struct ServiceId(String);

impl ServiceId {
    /// Create a new service ID from a string
    ///
    /// # Arguments
    /// * `id` - The service identifier string
    ///
    /// # Returns
    /// A new `ServiceId` instance
    pub fn new(id: impl Into<String>) -> Self {
        Self(id.into())
    }

    /// Create a service ID for a skill
    ///
    /// # Arguments
    /// * `skill_id` - The skill identifier
    ///
    /// # Returns
    /// A `ServiceId` with the format `laic.skill.<skill_id>`
    pub fn for_skill(skill_id: &str) -> Self {
        Self(format!("laic.skill.{}", skill_id))
    }

    /// Create a service ID for a skill's response channel
    ///
    /// # Arguments
    /// * `skill_id` - The skill identifier
    ///
    /// # Returns
    /// A `ServiceId` with the format `laic.skill.<skill_id>.response`
    pub fn for_skill_response(skill_id: &str) -> Self {
        Self(format!("laic.skill.{}.response", skill_id))
    }

    /// Create a service ID for a topic
    ///
    /// # Arguments
    /// * `topic_name` - The topic name
    ///
    /// # Returns
    /// A `ServiceId` with the format `laic.topic.<topic_name>`
    pub fn for_topic(topic_name: &str) -> Self {
        Self(format!("laic.topic.{}", topic_name))
    }

    /// Get the underlying string representation
    pub fn as_str(&self) -> &str {
        &self.0
    }

    /// Consume self and return the inner string
    pub fn into_string(self) -> String {
        self.0
    }
}

impl std::fmt::Display for ServiceId {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "{}", self.0)
    }
}

impl AsRef<str> for ServiceId {
    fn as_ref(&self) -> &str {
        &self.0
    }
}

impl From<String> for ServiceId {
    fn from(s: String) -> Self {
        Self(s)
    }
}

impl From<&str> for ServiceId {
    fn from(s: &str) -> Self {
        Self(s.to_string())
    }
}

/// Service discovery interface
///
/// This trait defines the interface for discovering available skills
/// in the LAIC system. Implementations are provided by the transport layer.
pub trait ServiceDiscovery {
    /// List all available skills
    ///
    /// # Returns
    /// A vector of skill descriptors for all registered skills
    fn list_skills(&self) -> Result<Vec<SkillDescriptor>>;

    /// Find a specific skill by ID
    ///
    /// # Arguments
    /// * `skill_id` - The skill identifier to search for
    ///
    /// # Returns
    /// The skill descriptor if found, or `None` if not found
    fn find_skill(&self, skill_id: &str) -> Result<Option<SkillDescriptor>>;
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_service_id_new() {
        let id = ServiceId::new("test.service");
        assert_eq!(id.as_str(), "test.service");
    }

    #[test]
    fn test_service_id_for_skill() {
        let id = ServiceId::for_skill("echo");
        assert_eq!(id.as_str(), "laic.skill.echo");
    }

    #[test]
    fn test_service_id_for_skill_response() {
        let id = ServiceId::for_skill_response("echo");
        assert_eq!(id.as_str(), "laic.skill.echo.response");
    }

    #[test]
    fn test_service_id_for_topic() {
        let id = ServiceId::for_topic("events.task_complete");
        assert_eq!(id.as_str(), "laic.topic.events.task_complete");
    }

    #[test]
    fn test_service_id_display() {
        let id = ServiceId::new("laic.skill.test");
        assert_eq!(format!("{}", id), "laic.skill.test");
    }

    #[test]
    fn test_service_id_from_string() {
        let id: ServiceId = String::from("test").into();
        assert_eq!(id.as_str(), "test");
    }

    #[test]
    fn test_service_id_from_str() {
        let id: ServiceId = "test".into();
        assert_eq!(id.as_str(), "test");
    }

    #[test]
    fn test_service_id_into_string() {
        let id = ServiceId::new("test");
        let s: String = id.into_string();
        assert_eq!(s, "test");
    }

    #[test]
    fn test_service_id_equality() {
        let id1 = ServiceId::new("test");
        let id2 = ServiceId::new("test");
        let id3 = ServiceId::new("other");
        assert_eq!(id1, id2);
        assert_ne!(id1, id3);
    }

    #[test]
    fn test_service_id_hash() {
        use std::collections::HashSet;
        let mut set = HashSet::new();
        set.insert(ServiceId::new("test"));
        assert!(set.contains(&ServiceId::new("test")));
        assert!(!set.contains(&ServiceId::new("other")));
    }

    #[test]
    fn test_service_id_clone() {
        let id1 = ServiceId::new("test");
        let id2 = id1.clone();
        assert_eq!(id1, id2);
    }
}
