//! Service registry — discovers local iceoryx2 providers.
//!
//! [`ServiceRegistry`] scans the iceoryx2 service filesystem to enumerate
//! running providers and their capabilities (blob, streaming).  It is a
//! thin, stateless wrapper: every query re-scans the live service list so
//! the results are always up-to-date.
//!
//! # Service Naming Convention
//!
//! Each [`laic_sdk::SkillProvider`] registers several iceoryx2 services:
//!
//! ```text
//! laic/skill/{provider_name}-requests
//! laic/skill/{provider_name}-responses
//! laic/skill/{provider_name}-caps
//! laic/skill/{provider_name}-consumer-caps
//! laic/skill/{provider_name}-blob-requests      (optional)
//! laic/skill/{provider_name}-blob-responses     (optional)
//! laic/skill/{provider_name}-stream             (optional)
//! laic/skill/{provider_name}-stream-ack         (optional)
//! ```
//!
//! A provider is considered **active** when its `-requests` service exists.

use laic_core::Result;
use laic_sdk::list_ipc_services;
use std::collections::{HashMap, HashSet};
use std::time::Duration;
use tracing::{debug, warn};

/// Prefix used by all LAIC skill services.
const SERVICE_PREFIX: &str = "laic/skill/";

/// Prefix used by all LAIC topic services.
const TOPIC_PREFIX: &str = "laic/topic/";

/// Prefix used by per-skill registry markers (P11).
const REGISTRY_PREFIX: &str = "laic/registry/";

/// Known service-name suffixes registered by a SkillProvider.
/// Order matters: longer suffixes must come first so that a suffix like
/// `-blob-requests` is matched before `-requests`.
const KNOWN_SUFFIXES: &[&str] = &[
    "-consumer-caps",
    "-blob-requests",
    "-blob-responses",
    "-stream-ack",
    "-responses",
    "-requests",
    "-stream",
    "-caps",
];

// -----------------------------------------------------------------------
// Public types
// -----------------------------------------------------------------------

/// Information about a discovered topic.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct TopicInfo {
    /// Topic name (e.g. `"events.task_done"`).
    pub name: String,
}

/// Information about a discovered local provider.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ProviderInfo {
    /// Provider name (e.g. `"echo-provider"`).
    pub name: String,
    /// Whether the provider has blob services registered.
    pub has_blob: bool,
    /// Whether the provider has streaming services registered.
    pub has_streaming: bool,
}

/// A skill-to-provider mapping entry parsed from registry markers (P11).
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct SkillRegistryEntry {
    /// The IPC provider name (e.g. `"echo"`).
    pub provider_name: String,
    /// The skill_id registered under this provider (e.g. `"streaming-echo"`).
    pub skill_id: String,
}

/// A service-level change event emitted by [`ServiceRegistry::watch`].
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum ServiceEvent {
    /// A new provider appeared.
    Added(ProviderInfo),
    /// A previously seen provider disappeared.
    Removed(String),
    /// A new topic appeared.
    TopicAdded(TopicInfo),
    /// A previously seen topic disappeared.
    TopicRemoved(String),
}

/// Stateless service registry backed by iceoryx2 service enumeration.
///
/// Every query re-scans the live service list so the results are always
/// current.  The [`watch`](Self::watch) method polls at a configurable
/// interval and emits change events.
#[derive(Debug, Clone)]
pub struct ServiceRegistry {
    /// Default polling interval for `watch()`.
    scan_interval: Duration,
}

impl ServiceRegistry {
    /// Create a new service registry.
    ///
    /// `scan_interval` is used as the default polling period for
    /// [`watch()`](Self::watch).
    pub fn new(scan_interval: Duration) -> Self {
        Self { scan_interval }
    }

    /// Default scan interval (5 seconds).
    pub fn default_scan_interval() -> Duration {
        Duration::from_secs(5)
    }

    /// Scan for all active providers.
    ///
    /// Calls `ipc::Service::list()` (synchronous filesystem I/O) and
    /// groups the results by provider name.  Only providers that have
    /// a `-requests` service are included.
    pub fn scan_providers(&self) -> Result<Vec<ProviderInfo>> {
        let raw_services = list_ipc_services()?;
        Ok(Self::build_provider_list(&raw_services))
    }

    /// List providers whose name matches a glob-like `pattern`.
    ///
    /// `pattern` supports `*` (match any sequence) and `?` (match one
    /// char).  An empty pattern returns all providers.
    pub fn list_services(&self, pattern: &str) -> Result<Vec<ProviderInfo>> {
        let all = self.scan_providers()?;
        if pattern.is_empty() || pattern == "*" {
            return Ok(all);
        }
        Ok(all
            .into_iter()
            .filter(|p| glob_match(pattern, &p.name))
            .collect())
    }

    /// Scan for all active topics.
    ///
    /// Enumerates iceoryx2 services with the `laic/topic/` prefix.
    pub fn scan_topics(&self) -> Result<Vec<TopicInfo>> {
        let raw_services = list_ipc_services()?;
        Ok(Self::build_topic_list(&raw_services))
    }

    /// List topics whose name matches a glob-like `pattern`.
    ///
    /// `pattern` supports `*` (match any sequence) and `?` (match one
    /// char).  An empty pattern returns all topics.
    pub fn list_topics(&self, pattern: &str) -> Result<Vec<TopicInfo>> {
        let all = self.scan_topics()?;
        if pattern.is_empty() || pattern == "*" {
            return Ok(all);
        }
        Ok(all
            .into_iter()
            .filter(|t| glob_match(pattern, &t.name))
            .collect())
    }

    /// Scan for per-skill registry markers (P11).
    ///
    /// Returns entries parsed from `laic/registry/{provider}/{skill}` services.
    pub fn scan_skill_registry(&self) -> Result<Vec<SkillRegistryEntry>> {
        let raw_services = list_ipc_services()?;
        Ok(Self::build_skill_registry(&raw_services))
    }

    /// Build a `skill_id → provider_name` lookup map from registry markers.
    pub fn build_skill_map(&self) -> Result<HashMap<String, String>> {
        let entries = self.scan_skill_registry()?;
        let mut map = HashMap::new();
        for entry in entries {
            map.insert(entry.skill_id, entry.provider_name);
        }
        Ok(map)
    }

    /// Resolve an active provider for a given `skill_id`.
    ///
    /// This consults per-skill registry markers (`laic/registry/{provider}/{skill}`)
    /// and only returns a provider if that provider is currently active (has a
    /// `laic/skill/{provider}-requests` service).
    pub fn resolve_active_provider_for_skill_id(&self, skill_id: &str) -> Result<Option<String>> {
        let raw_services = list_ipc_services()?;
        Ok(Self::resolve_active_provider_for_skill_id_from_services(
            &raw_services,
            skill_id,
        ))
    }

    fn resolve_active_provider_for_skill_id_from_services(
        raw_services: &[String],
        skill_id: &str,
    ) -> Option<String> {
        if skill_id.is_empty() {
            return None;
        }

        let providers = Self::build_provider_list(raw_services);
        let active_providers: HashSet<&str> = providers.iter().map(|p| p.name.as_str()).collect();
        if active_providers.is_empty() {
            return None;
        }

        // Priority 1: P11 registry marker mapping (skill_id → provider_name).
        for entry in Self::build_skill_registry(raw_services) {
            if entry.skill_id == skill_id && active_providers.contains(entry.provider_name.as_str())
            {
                return Some(entry.provider_name);
            }
        }

        // Priority 2: Legacy rule (skill_id == provider_name).
        if active_providers.contains(skill_id) {
            return Some(skill_id.to_string());
        }

        None
    }

    #[cfg(test)]
    fn resolve_active_provider_for_skill_from_services(
        raw_services: &[String],
        skill_id: &str,
    ) -> Option<String> {
        if skill_id.is_empty() {
            return None;
        }

        let providers = Self::build_provider_list(raw_services);
        let active_providers: HashSet<&str> = providers.iter().map(|p| p.name.as_str()).collect();
        if active_providers.is_empty() {
            return None;
        }

        for entry in Self::build_skill_registry(raw_services) {
            if entry.skill_id == skill_id && active_providers.contains(entry.provider_name.as_str())
            {
                return Some(entry.provider_name);
            }
        }

        None
    }

    /// Watch for provider changes by polling at `self.scan_interval`.
    ///
    /// Returns a channel receiver that emits [`ServiceEvent`]s whenever
    /// providers appear or disappear.  The background polling task runs
    /// until the receiver is dropped.
    pub fn watch(&self) -> tokio::sync::mpsc::Receiver<ServiceEvent> {
        let (tx, rx) = tokio::sync::mpsc::channel(64);
        let interval = self.scan_interval;

        tokio::spawn(async move {
            let mut known: HashSet<String> = HashSet::new();
            let mut known_topics: HashSet<String> = HashSet::new();

            loop {
                tokio::time::sleep(interval).await;

                // scan_providers does synchronous filesystem I/O, so
                // run it on the blocking thread pool.
                let result = tokio::task::spawn_blocking(list_ipc_services).await;

                let raw_services = match result {
                    Ok(Ok(svcs)) => svcs,
                    Ok(Err(e)) => {
                        warn!(error = %e, "Service scan failed");
                        continue;
                    }
                    Err(e) => {
                        warn!(error = %e, "spawn_blocking panicked");
                        continue;
                    }
                };

                // --- Provider diff ---
                let current: Vec<ProviderInfo> =
                    ServiceRegistry::build_provider_list(&raw_services);
                let current_names: HashSet<String> =
                    current.iter().map(|p| p.name.clone()).collect();

                // Detect additions.
                for info in &current {
                    if !known.contains(&info.name) {
                        debug!(provider = %info.name, "Provider appeared");
                        if tx.send(ServiceEvent::Added(info.clone())).await.is_err() {
                            return; // receiver dropped
                        }
                    }
                }

                // Detect removals.
                for name in &known {
                    if !current_names.contains(name) {
                        debug!(provider = %name, "Provider disappeared");
                        if tx.send(ServiceEvent::Removed(name.clone())).await.is_err() {
                            return;
                        }
                    }
                }

                known = current_names;

                // --- Topic diff ---
                let current_topics: Vec<TopicInfo> =
                    ServiceRegistry::build_topic_list(&raw_services);
                let current_topic_names: HashSet<String> =
                    current_topics.iter().map(|t| t.name.clone()).collect();

                for info in &current_topics {
                    if !known_topics.contains(&info.name) {
                        debug!(topic = %info.name, "Topic appeared");
                        if tx
                            .send(ServiceEvent::TopicAdded(info.clone()))
                            .await
                            .is_err()
                        {
                            return;
                        }
                    }
                }

                for name in &known_topics {
                    if !current_topic_names.contains(name) {
                        debug!(topic = %name, "Topic disappeared");
                        if tx
                            .send(ServiceEvent::TopicRemoved(name.clone()))
                            .await
                            .is_err()
                        {
                            return;
                        }
                    }
                }

                known_topics = current_topic_names;
            }
        });

        rx
    }

    // ---------------------------------------------------------------
    // Internal helpers
    // ---------------------------------------------------------------

    /// Parse raw iceoryx2 service names into a deduplicated provider list.
    fn build_provider_list(raw_services: &[String]) -> Vec<ProviderInfo> {
        // Map: provider_name → set of suffixes observed.
        let mut providers: HashMap<&str, HashSet<&str>> = HashMap::new();

        for svc in raw_services {
            if let Some((name, suffix)) = extract_provider_and_suffix(svc) {
                providers.entry(name).or_default().insert(suffix);
            }
        }

        let mut result: Vec<ProviderInfo> = providers
            .into_iter()
            .filter(|(_, suffixes)| suffixes.contains("-requests"))
            .map(|(name, suffixes)| ProviderInfo {
                name: name.to_string(),
                has_blob: suffixes.contains("-blob-requests"),
                has_streaming: suffixes.contains("-stream"),
            })
            .collect();

        result.sort_by(|a, b| a.name.cmp(&b.name));
        result
    }

    /// Parse raw iceoryx2 service names into a deduplicated topic list.
    fn build_topic_list(raw_services: &[String]) -> Vec<TopicInfo> {
        let mut topics: Vec<TopicInfo> = raw_services
            .iter()
            .filter_map(|svc| {
                let name = svc.strip_prefix(TOPIC_PREFIX)?;
                if name.is_empty() {
                    return None;
                }
                Some(TopicInfo {
                    name: name.to_string(),
                })
            })
            .collect();

        // Deduplicate (in case of duplicate service names).
        topics.sort_by(|a, b| a.name.cmp(&b.name));
        topics.dedup_by(|a, b| a.name == b.name);
        topics
    }

    /// Parse raw service names into skill registry entries (P11).
    ///
    /// Expects service names of the form `laic/registry/{provider}/{skill}`.
    fn build_skill_registry(raw_services: &[String]) -> Vec<SkillRegistryEntry> {
        raw_services
            .iter()
            .filter_map(|svc| {
                let remainder = svc.strip_prefix(REGISTRY_PREFIX)?;
                let (provider, skill) = remainder.split_once('/')?;
                if provider.is_empty() || skill.is_empty() {
                    return None;
                }
                Some(SkillRegistryEntry {
                    provider_name: provider.to_string(),
                    skill_id: skill.to_string(),
                })
            })
            .collect()
    }
}

impl Default for ServiceRegistry {
    fn default() -> Self {
        Self::new(Self::default_scan_interval())
    }
}

// -------------------------------------------------------------------
// Free functions
// -------------------------------------------------------------------

/// Extract the provider name and suffix from an iceoryx2 service name.
///
/// Returns `None` if the service name does not start with the expected
/// `laic/skill/` prefix or has no known suffix.
///
/// # Examples
///
/// ```ignore
/// assert_eq!(
///     extract_provider_and_suffix("laic/skill/echo-requests"),
///     Some(("echo", "-requests")),
/// );
/// assert_eq!(
///     extract_provider_and_suffix("laic/skill/my-provider-blob-requests"),
///     Some(("my-provider", "-blob-requests")),
/// );
/// ```
fn extract_provider_and_suffix(service_name: &str) -> Option<(&str, &str)> {
    let remainder = service_name.strip_prefix(SERVICE_PREFIX)?;

    for suffix in KNOWN_SUFFIXES {
        if let Some(name) = remainder.strip_suffix(suffix) {
            if !name.is_empty() {
                return Some((name, suffix));
            }
        }
    }

    None
}

/// Minimal glob matching supporting `*` and `?`.
fn glob_match(pattern: &str, text: &str) -> bool {
    glob_match_inner(pattern.as_bytes(), text.as_bytes(), 0, 0)
}

fn glob_match_inner(pattern: &[u8], text: &[u8], pi: usize, ti: usize) -> bool {
    if pi == pattern.len() {
        return ti == text.len();
    }

    match pattern[pi] {
        b'*' => {
            // Match zero or more characters.
            for skip in 0..=(text.len() - ti) {
                if glob_match_inner(pattern, text, pi + 1, ti + skip) {
                    return true;
                }
            }
            false
        }
        b'?' => {
            if ti < text.len() {
                glob_match_inner(pattern, text, pi + 1, ti + 1)
            } else {
                false
            }
        }
        ch => {
            if ti < text.len() && text[ti] == ch {
                glob_match_inner(pattern, text, pi + 1, ti + 1)
            } else {
                false
            }
        }
    }
}

// ===================================================================
// Tests
// ===================================================================

#[cfg(test)]
mod tests {
    use super::*;

    // ---------------------------------------------------------------
    // extract_provider_and_suffix
    // ---------------------------------------------------------------

    #[test]
    fn extract_requests_suffix() {
        assert_eq!(
            extract_provider_and_suffix("laic/skill/echo-requests"),
            Some(("echo", "-requests")),
        );
    }

    #[test]
    fn extract_responses_suffix() {
        assert_eq!(
            extract_provider_and_suffix("laic/skill/echo-responses"),
            Some(("echo", "-responses")),
        );
    }

    #[test]
    fn extract_caps_suffix() {
        assert_eq!(
            extract_provider_and_suffix("laic/skill/my-provider-caps"),
            Some(("my-provider", "-caps")),
        );
    }

    #[test]
    fn extract_blob_requests_suffix() {
        assert_eq!(
            extract_provider_and_suffix("laic/skill/echo-blob-requests"),
            Some(("echo", "-blob-requests")),
        );
    }

    #[test]
    fn extract_stream_suffix() {
        assert_eq!(
            extract_provider_and_suffix("laic/skill/echo-stream"),
            Some(("echo", "-stream")),
        );
    }

    #[test]
    fn extract_stream_ack_suffix() {
        assert_eq!(
            extract_provider_and_suffix("laic/skill/echo-stream-ack"),
            Some(("echo", "-stream-ack")),
        );
    }

    #[test]
    fn extract_consumer_caps_suffix() {
        assert_eq!(
            extract_provider_and_suffix("laic/skill/echo-consumer-caps"),
            Some(("echo", "-consumer-caps")),
        );
    }

    #[test]
    fn extract_hyphenated_provider_name() {
        // Provider name contains hyphens — the longest suffix wins.
        assert_eq!(
            extract_provider_and_suffix("laic/skill/my-cool-provider-blob-requests"),
            Some(("my-cool-provider", "-blob-requests")),
        );
    }

    #[test]
    fn extract_ignores_non_laic_prefix() {
        assert_eq!(extract_provider_and_suffix("other/echo-requests"), None);
    }

    #[test]
    fn extract_ignores_unknown_suffix() {
        assert_eq!(extract_provider_and_suffix("laic/skill/echo-unknown"), None);
    }

    #[test]
    fn extract_empty_provider_name_rejected() {
        // Service name like "laic/skill/-requests" has empty provider.
        assert_eq!(extract_provider_and_suffix("laic/skill/-requests"), None);
    }

    // ---------------------------------------------------------------
    // build_provider_list
    // ---------------------------------------------------------------

    #[test]
    fn build_empty_list() {
        let result = ServiceRegistry::build_provider_list(&[]);
        assert!(result.is_empty());
    }

    #[test]
    fn build_single_provider_basic() {
        let services = vec![
            "laic/skill/echo-requests".to_string(),
            "laic/skill/echo-responses".to_string(),
            "laic/skill/echo-caps".to_string(),
        ];
        let providers = ServiceRegistry::build_provider_list(&services);
        assert_eq!(providers.len(), 1);
        assert_eq!(providers[0].name, "echo");
        assert!(!providers[0].has_blob);
        assert!(!providers[0].has_streaming);
    }

    #[test]
    fn build_provider_with_blob_and_streaming() {
        let services = vec![
            "laic/skill/full-requests".to_string(),
            "laic/skill/full-responses".to_string(),
            "laic/skill/full-caps".to_string(),
            "laic/skill/full-blob-requests".to_string(),
            "laic/skill/full-blob-responses".to_string(),
            "laic/skill/full-stream".to_string(),
            "laic/skill/full-stream-ack".to_string(),
        ];
        let providers = ServiceRegistry::build_provider_list(&services);
        assert_eq!(providers.len(), 1);
        assert_eq!(providers[0].name, "full");
        assert!(providers[0].has_blob);
        assert!(providers[0].has_streaming);
    }

    #[test]
    fn build_ignores_provider_without_requests() {
        // Only -responses and -caps, no -requests → not a valid provider.
        let services = vec![
            "laic/skill/orphan-responses".to_string(),
            "laic/skill/orphan-caps".to_string(),
        ];
        let providers = ServiceRegistry::build_provider_list(&services);
        assert!(providers.is_empty());
    }

    #[test]
    fn build_multiple_providers_sorted() {
        let services = vec![
            "laic/skill/zebra-requests".to_string(),
            "laic/skill/alpha-requests".to_string(),
            "laic/skill/alpha-responses".to_string(),
            "laic/skill/zebra-responses".to_string(),
        ];
        let providers = ServiceRegistry::build_provider_list(&services);
        assert_eq!(providers.len(), 2);
        assert_eq!(providers[0].name, "alpha");
        assert_eq!(providers[1].name, "zebra");
    }

    #[test]
    fn build_ignores_non_laic_services() {
        let services = vec![
            "laic/skill/echo-requests".to_string(),
            "other/service/foo".to_string(),
            "laic/event/shutdown".to_string(),
        ];
        let providers = ServiceRegistry::build_provider_list(&services);
        assert_eq!(providers.len(), 1);
        assert_eq!(providers[0].name, "echo");
    }

    // ---------------------------------------------------------------
    // glob_match
    // ---------------------------------------------------------------

    #[test]
    fn glob_exact_match() {
        assert!(glob_match("echo", "echo"));
        assert!(!glob_match("echo", "echo2"));
    }

    #[test]
    fn glob_star_matches_any() {
        assert!(glob_match("*", "anything"));
        assert!(glob_match("echo*", "echo-provider"));
        assert!(glob_match("*provider", "echo-provider"));
        assert!(glob_match("*ch*", "echo"));
    }

    #[test]
    fn glob_question_matches_one() {
        assert!(glob_match("ech?", "echo"));
        assert!(!glob_match("ech?", "ec"));
        assert!(!glob_match("ech?", "echoo"));
    }

    #[test]
    fn glob_combined() {
        assert!(glob_match("e*o", "echo"));
        assert!(glob_match("e*o", "eo"));
        assert!(!glob_match("e*o", "echos"));
    }

    #[test]
    fn glob_empty_pattern_matches_empty_text() {
        assert!(glob_match("", ""));
        assert!(!glob_match("", "notempty"));
    }

    // ---------------------------------------------------------------
    // ServiceRegistry::list_services (with glob)
    // ---------------------------------------------------------------

    #[test]
    fn list_services_glob_filtering() {
        // We can't easily mock ipc::Service::list(), so test the
        // filtering logic via build_provider_list + glob_match.
        let services = vec![
            "laic/skill/echo-requests".to_string(),
            "laic/skill/echo-responses".to_string(),
            "laic/skill/llm-provider-requests".to_string(),
            "laic/skill/llm-provider-responses".to_string(),
        ];
        let all = ServiceRegistry::build_provider_list(&services);

        // Filter with "echo*".
        let filtered: Vec<_> = all
            .iter()
            .filter(|p| glob_match("echo*", &p.name))
            .collect();
        assert_eq!(filtered.len(), 1);
        assert_eq!(filtered[0].name, "echo");

        // Filter with "*provider".
        let filtered: Vec<_> = all
            .iter()
            .filter(|p| glob_match("*provider", &p.name))
            .collect();
        assert_eq!(filtered.len(), 1);
        assert_eq!(filtered[0].name, "llm-provider");
    }

    // ---------------------------------------------------------------
    // build_topic_list
    // ---------------------------------------------------------------

    #[test]
    fn build_topic_list_basic() {
        let services = vec![
            "laic/topic/events.task_done".to_string(),
            "laic/topic/metrics.cpu".to_string(),
        ];
        let topics = ServiceRegistry::build_topic_list(&services);
        assert_eq!(topics.len(), 2);
        assert_eq!(topics[0].name, "events.task_done");
        assert_eq!(topics[1].name, "metrics.cpu");
    }

    #[test]
    fn build_topic_list_ignores_skill_services() {
        let services = vec![
            "laic/skill/echo-requests".to_string(),
            "laic/topic/events.task_done".to_string(),
            "laic/event/shutdown".to_string(),
        ];
        let topics = ServiceRegistry::build_topic_list(&services);
        assert_eq!(topics.len(), 1);
        assert_eq!(topics[0].name, "events.task_done");
    }

    #[test]
    fn build_topic_list_dedup() {
        let services = vec![
            "laic/topic/events.task_done".to_string(),
            "laic/topic/events.task_done".to_string(),
        ];
        let topics = ServiceRegistry::build_topic_list(&services);
        assert_eq!(topics.len(), 1);
    }

    #[test]
    fn build_topic_list_ignores_empty_name() {
        let services = vec!["laic/topic/".to_string()];
        let topics = ServiceRegistry::build_topic_list(&services);
        assert!(topics.is_empty());
    }

    // ---------------------------------------------------------------
    // build_skill_registry (P11)
    // ---------------------------------------------------------------

    #[test]
    fn test_build_skill_registry_basic() {
        let services = vec![
            "laic/registry/echo/echo".to_string(),
            "laic/registry/echo/streaming-echo".to_string(),
            "laic/registry/echo/token-stream".to_string(),
            "laic/skill/echo-requests".to_string(), // should be ignored
        ];
        let entries = ServiceRegistry::build_skill_registry(&services);
        assert_eq!(entries.len(), 3);
        assert!(entries.contains(&SkillRegistryEntry {
            provider_name: "echo".to_string(),
            skill_id: "echo".to_string(),
        }));
        assert!(entries.contains(&SkillRegistryEntry {
            provider_name: "echo".to_string(),
            skill_id: "streaming-echo".to_string(),
        }));
        assert!(entries.contains(&SkillRegistryEntry {
            provider_name: "echo".to_string(),
            skill_id: "token-stream".to_string(),
        }));
    }

    #[test]
    fn test_build_skill_registry_empty() {
        let services: Vec<String> = vec![
            "laic/skill/echo-requests".to_string(),
            "laic/topic/events.done".to_string(),
        ];
        let entries = ServiceRegistry::build_skill_registry(&services);
        assert!(entries.is_empty());
    }

    #[test]
    fn test_build_skill_registry_ignores_malformed() {
        let services = vec![
            "laic/registry/".to_string(),           // no provider/skill
            "laic/registry/echo".to_string(),       // no slash separator
            "laic/registry//echo".to_string(),      // empty provider
            "laic/registry/echo/".to_string(),      // empty skill
            "laic/registry/echo/valid".to_string(), // valid
        ];
        let entries = ServiceRegistry::build_skill_registry(&services);
        assert_eq!(entries.len(), 1);
        assert_eq!(entries[0].provider_name, "echo");
        assert_eq!(entries[0].skill_id, "valid");
    }

    // ---------------------------------------------------------------
    // resolve_active_provider_for_skill (P11 + active provider)
    // ---------------------------------------------------------------

    #[test]
    fn test_resolve_active_provider_for_skill_basic() {
        let services = vec![
            "laic/skill/echo-requests".to_string(),
            "laic/skill/echo-responses".to_string(),
            "laic/skill/echo-caps".to_string(),
            "laic/registry/echo/streaming-echo".to_string(),
        ];
        let provider = ServiceRegistry::resolve_active_provider_for_skill_from_services(
            &services,
            "streaming-echo",
        );
        assert_eq!(provider.as_deref(), Some("echo"));
    }

    #[test]
    fn test_resolve_active_provider_for_skill_requires_active_provider() {
        // Registry marker exists but provider has no -requests service → inactive.
        let services = vec![
            "laic/registry/echo/streaming-echo".to_string(),
            "laic/skill/echo-responses".to_string(),
        ];
        let provider = ServiceRegistry::resolve_active_provider_for_skill_from_services(
            &services,
            "streaming-echo",
        );
        assert_eq!(provider, None);
    }

    #[test]
    fn test_resolve_active_provider_for_skill_none_when_no_marker() {
        // Provider is active but no registry marker for this skill_id.
        let services = vec![
            "laic/skill/echo-requests".to_string(),
            "laic/skill/echo-responses".to_string(),
        ];
        let provider = ServiceRegistry::resolve_active_provider_for_skill_from_services(
            &services,
            "streaming-echo",
        );
        assert_eq!(provider, None);
    }
}
