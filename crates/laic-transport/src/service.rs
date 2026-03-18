//! LAIC Service - Service management and naming
//!
//! Provides service abstraction for pub/sub communication patterns.

use laic_core::{LaicError, Result, TransportError};

/// A wrapper around Iceoryx2 service name with LAIC-specific conventions.
#[derive(Debug, Clone)]
pub struct ServiceName {
    inner: iceoryx2::service::service_name::ServiceName,
    raw: String,
}

impl ServiceName {
    /// Create a new service name.
    ///
    /// # Arguments
    /// * `name` - The service name (must follow Iceoryx2 naming rules)
    pub fn new(name: &str) -> Result<Self> {
        let inner = iceoryx2::service::service_name::ServiceName::new(name).map_err(|e| {
            LaicError::Transport(TransportError::ServiceCreation(format!(
                "Invalid service name '{}': {:?}",
                name, e
            )))
        })?;

        Ok(Self {
            inner,
            raw: name.to_string(),
        })
    }

    /// Create a service name for a skill.
    ///
    /// This creates a standardized service name in the format: `laic/skill/{skill_id}`
    pub fn for_skill(skill_id: &str) -> Result<Self> {
        Self::new(&format!("laic/skill/{}", skill_id))
    }

    /// Create a service name for events.
    ///
    /// This creates a standardized service name in the format: `laic/event/{name}`
    pub fn for_event(name: &str) -> Result<Self> {
        Self::new(&format!("laic/event/{}", name))
    }

    /// Create a service name for a topic.
    ///
    /// This creates a standardized service name in the format: `laic/topic/{topic_name}`
    pub fn for_topic(topic_name: &str) -> Result<Self> {
        Self::new(&format!("laic/topic/{}", topic_name))
    }

    /// Create a service name for an emergency broadcast channel.
    ///
    /// This creates a standardized service name in the format:
    /// `laic/emergency/{topic_name}`.  Emergency channels use a physically
    /// separate iceoryx2 service (and therefore separate SHM buffer pool)
    /// to guarantee isolation from normal topic traffic.
    pub fn for_emergency(topic_name: &str) -> Result<Self> {
        Self::new(&format!("laic/emergency/{}", topic_name))
    }

    /// Create a service name for the skill registry.
    ///
    /// Format: `laic/registry/{provider_name}/{skill_id}`
    ///
    /// Gateway scans these marker services to build a `skill_id → provider_name`
    /// mapping for transparent routing (Phase 11).
    pub fn for_registry(provider_name: &str, skill_id: &str) -> Result<Self> {
        Self::new(&format!("laic/registry/{}/{}", provider_name, skill_id))
    }

    /// Get the raw service name string.
    pub fn as_str(&self) -> &str {
        &self.raw
    }

    /// Get a reference to the inner Iceoryx2 service name.
    pub(crate) fn inner(&self) -> &iceoryx2::service::service_name::ServiceName {
        &self.inner
    }
}

impl std::fmt::Display for ServiceName {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "{}", self.raw)
    }
}

/// Marker trait for types that can be safely shared via shared memory.
///
/// # Safety
/// Types implementing this trait must:
/// - Be `Copy` (no heap allocations)
/// - Be `Send + Sync` (thread-safe)
/// - Have a stable memory layout (`#[repr(C)]` recommended)
/// - Not contain any pointers or references
/// - Implement `Debug` (required by Iceoryx2)
pub unsafe trait ShmSafe: Copy + Send + Sync + std::fmt::Debug + 'static {}

// Implement ShmSafe for laic-core types
unsafe impl ShmSafe for laic_core::MessageHeader {}
unsafe impl<const N: usize> ShmSafe for laic_core::FixedPayload<N> {}

// Implement ShmSafe for primitive types
unsafe impl ShmSafe for u8 {}
unsafe impl ShmSafe for u16 {}
unsafe impl ShmSafe for u32 {}
unsafe impl ShmSafe for u64 {}
unsafe impl ShmSafe for i8 {}
unsafe impl ShmSafe for i16 {}
unsafe impl ShmSafe for i32 {}
unsafe impl ShmSafe for i64 {}
unsafe impl ShmSafe for f32 {}
unsafe impl ShmSafe for f64 {}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_service_name_for_skill() {
        let name = ServiceName::for_skill("echo").unwrap();
        assert_eq!(name.as_str(), "laic/skill/echo");
    }

    #[test]
    fn test_service_name_for_event() {
        let name = ServiceName::for_event("shutdown").unwrap();
        assert_eq!(name.as_str(), "laic/event/shutdown");
    }

    #[test]
    fn test_service_name_for_topic() {
        let name = ServiceName::for_topic("events.task_complete").unwrap();
        assert_eq!(name.as_str(), "laic/topic/events.task_complete");
    }

    #[test]
    fn test_service_name_for_emergency() {
        let name = ServiceName::for_emergency("shutdown").unwrap();
        assert_eq!(name.as_str(), "laic/emergency/shutdown");
    }

    #[test]
    fn test_service_name_new() {
        let name = ServiceName::new("test/service").unwrap();
        assert_eq!(name.as_str(), "test/service");
    }

    #[test]
    fn test_service_name_for_registry() {
        let name = ServiceName::for_registry("echo", "streaming-echo").unwrap();
        assert_eq!(name.as_str(), "laic/registry/echo/streaming-echo");
    }

    #[test]
    fn test_service_name_for_registry_same_name() {
        // When skill_id == provider_name
        let name = ServiceName::for_registry("echo", "echo").unwrap();
        assert_eq!(name.as_str(), "laic/registry/echo/echo");
    }

    #[test]
    fn test_service_name_display() {
        let name = ServiceName::for_skill("test").unwrap();
        let display = format!("{}", name);
        assert_eq!(display, "laic/skill/test");
    }

    #[test]
    fn test_service_name_clone() {
        let name1 = ServiceName::for_skill("clone-test").unwrap();
        let name2 = name1.clone();
        assert_eq!(name1.as_str(), name2.as_str());
    }

    #[test]
    fn test_service_name_debug() {
        let name = ServiceName::for_skill("debug-test").unwrap();
        let debug_str = format!("{:?}", name);
        assert!(debug_str.contains("ServiceName"));
        assert!(debug_str.contains("laic/skill/debug-test"));
    }

    #[test]
    fn test_shm_safe_primitive_types() {
        // Verify that primitive types implement ShmSafe
        fn assert_shm_safe<T: ShmSafe>() {}

        assert_shm_safe::<u8>();
        assert_shm_safe::<u16>();
        assert_shm_safe::<u32>();
        assert_shm_safe::<u64>();
        assert_shm_safe::<i8>();
        assert_shm_safe::<i16>();
        assert_shm_safe::<i32>();
        assert_shm_safe::<i64>();
        assert_shm_safe::<f32>();
        assert_shm_safe::<f64>();
    }

    #[test]
    fn test_shm_safe_laic_types() {
        // Verify that laic-core types implement ShmSafe
        fn assert_shm_safe<T: ShmSafe>() {}

        assert_shm_safe::<laic_core::MessageHeader>();
        assert_shm_safe::<laic_core::SmallPayload>();
        assert_shm_safe::<laic_core::MediumPayload>();
        assert_shm_safe::<laic_core::LargePayload>();
    }
}
