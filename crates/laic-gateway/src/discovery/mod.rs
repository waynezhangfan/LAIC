//! Service discovery
//!
//! Provides dynamic discovery of local iceoryx2 providers via
//! [`ServiceRegistry`].

pub mod registry;

pub use registry::{ProviderInfo, ServiceEvent, ServiceRegistry, SkillRegistryEntry, TopicInfo};
