//! Service router for skill dispatch
//!
//! Routes incoming requests to appropriate local providers.

use std::collections::HashMap;
use std::sync::Arc;
use std::time::{Duration, Instant};
use thiserror::Error;
use tokio::sync::RwLock;

/// Router errors
#[derive(Debug, Error)]
pub enum RouterError {
    #[error("Skill not found: {0}")]
    SkillNotFound(String),

    #[error("Provider unavailable: {0}")]
    ProviderUnavailable(String),

    #[error("Too many routes: limit is {0}")]
    CapacityExceeded(usize),
}

/// Result type for router operations
pub type RouterResult<T> = Result<T, RouterError>;

/// Default maximum number of routes
pub const DEFAULT_MAX_ROUTES: usize = 1000;

/// Skill route information
#[derive(Debug, Clone)]
pub struct SkillRoute {
    /// Skill identifier
    pub skill_id: String,
    /// Provider identifier
    pub provider_id: String,
    /// Associated connection ID (for cleanup on disconnect)
    pub connection_id: u64,
    /// Creation time
    created_at: Instant,
    /// Last activity time
    last_activity: Instant,
}

impl SkillRoute {
    /// Create a new skill route
    pub fn new(skill_id: String, provider_id: String, connection_id: u64) -> Self {
        let now = Instant::now();
        Self {
            skill_id,
            provider_id,
            connection_id,
            created_at: now,
            last_activity: now,
        }
    }

    /// Update last activity time
    pub fn touch(&mut self) {
        self.last_activity = Instant::now();
    }

    /// Check if route is expired
    ///
    /// Returns `false` if `idle_timeout` is zero (disables expiration).
    pub fn is_expired(&self, idle_timeout: Duration) -> bool {
        !idle_timeout.is_zero() && self.last_activity.elapsed() > idle_timeout
    }

    /// Get idle duration
    pub fn idle_duration(&self) -> Duration {
        self.last_activity.elapsed()
    }

    /// Get age since creation
    pub fn age(&self) -> Duration {
        self.created_at.elapsed()
    }
}

/// Service router for dispatching requests
pub struct Router {
    routes: Arc<RwLock<HashMap<String, SkillRoute>>>,
    max_routes: usize,
}

impl Default for Router {
    fn default() -> Self {
        Self::new()
    }
}

impl Router {
    /// Create a new router with default capacity
    pub fn new() -> Self {
        Self {
            routes: Arc::new(RwLock::new(HashMap::new())),
            max_routes: DEFAULT_MAX_ROUTES,
        }
    }

    /// Create a new router with custom capacity
    pub fn with_max_routes(max_routes: usize) -> Self {
        Self {
            routes: Arc::new(RwLock::new(HashMap::new())),
            max_routes,
        }
    }

    /// Register a skill route
    pub async fn register(
        &self,
        skill_id: String,
        provider_id: String,
        connection_id: u64,
    ) -> RouterResult<()> {
        let mut routes = self.routes.write().await;
        if routes.len() >= self.max_routes && !routes.contains_key(&skill_id) {
            return Err(RouterError::CapacityExceeded(self.max_routes));
        }
        let route = SkillRoute::new(skill_id.clone(), provider_id, connection_id);
        routes.insert(skill_id, route);
        Ok(())
    }

    /// Lookup a skill route
    pub async fn lookup(&self, skill_id: &str) -> RouterResult<SkillRoute> {
        self.routes
            .read()
            .await
            .get(skill_id)
            .cloned()
            .ok_or_else(|| RouterError::SkillNotFound(skill_id.to_string()))
    }

    /// Unregister a skill
    pub async fn unregister(&self, skill_id: &str) {
        self.routes.write().await.remove(skill_id);
    }

    /// Touch a route to update last activity time
    pub async fn touch(&self, skill_id: &str) -> RouterResult<()> {
        let mut routes = self.routes.write().await;
        let route = routes
            .get_mut(skill_id)
            .ok_or_else(|| RouterError::SkillNotFound(skill_id.to_string()))?;
        route.touch();
        Ok(())
    }

    /// Clean up expired routes
    ///
    /// Returns the number of routes removed.
    pub async fn cleanup_expired(&self, idle_timeout: Duration) -> usize {
        let mut routes = self.routes.write().await;
        let before_count = routes.len();
        routes.retain(|_, route| !route.is_expired(idle_timeout));
        before_count - routes.len()
    }

    /// Remove all routes for a specific connection
    ///
    /// Returns the number of routes removed.
    pub async fn remove_by_connection(&self, connection_id: u64) -> usize {
        let mut routes = self.routes.write().await;
        let before_count = routes.len();
        routes.retain(|_, route| route.connection_id != connection_id);
        before_count - routes.len()
    }

    /// Get the number of registered routes
    pub async fn route_count(&self) -> usize {
        self.routes.read().await.len()
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[tokio::test]
    async fn test_router_register_and_lookup() {
        let router = Router::new();
        router
            .register("skill1".to_string(), "provider1".to_string(), 1)
            .await
            .unwrap();

        let route = router.lookup("skill1").await.unwrap();
        assert_eq!(route.skill_id, "skill1");
        assert_eq!(route.provider_id, "provider1");
        assert_eq!(route.connection_id, 1);
    }

    #[tokio::test]
    async fn test_router_lookup_not_found() {
        let router = Router::new();
        let result = router.lookup("nonexistent").await;
        assert!(matches!(result, Err(RouterError::SkillNotFound(_))));
    }

    #[tokio::test]
    async fn test_router_unregister() {
        let router = Router::new();
        router
            .register("skill1".to_string(), "provider1".to_string(), 1)
            .await
            .unwrap();

        router.unregister("skill1").await;
        let result = router.lookup("skill1").await;
        assert!(matches!(result, Err(RouterError::SkillNotFound(_))));
    }

    #[tokio::test]
    async fn test_router_touch() {
        let router = Router::new();
        router
            .register("skill1".to_string(), "provider1".to_string(), 1)
            .await
            .unwrap();

        // Touch should succeed
        router.touch("skill1").await.unwrap();

        // Touch nonexistent should fail
        let result = router.touch("nonexistent").await;
        assert!(matches!(result, Err(RouterError::SkillNotFound(_))));
    }

    #[tokio::test]
    async fn test_router_cleanup_expired() {
        let router = Router::new();
        router
            .register("skill1".to_string(), "provider1".to_string(), 1)
            .await
            .unwrap();

        // With long timeout, nothing should be cleaned
        let removed = router.cleanup_expired(Duration::from_secs(3600)).await;
        assert_eq!(removed, 0);
        assert_eq!(router.route_count().await, 1);

        // With zero timeout, nothing should be cleaned (0 = disable expiration)
        let removed = router.cleanup_expired(Duration::ZERO).await;
        assert_eq!(removed, 0);
        assert_eq!(router.route_count().await, 1);

        // With tiny timeout, route should be cleaned immediately
        let removed = router.cleanup_expired(Duration::from_nanos(1)).await;
        assert_eq!(removed, 1);
        assert_eq!(router.route_count().await, 0);
    }

    #[tokio::test]
    async fn test_router_remove_by_connection() {
        let router = Router::new();

        // Register routes for different connections
        router
            .register("skill1".to_string(), "p1".to_string(), 1)
            .await
            .unwrap();
        router
            .register("skill2".to_string(), "p2".to_string(), 1)
            .await
            .unwrap();
        router
            .register("skill3".to_string(), "p3".to_string(), 2)
            .await
            .unwrap();
        assert_eq!(router.route_count().await, 3);

        // Remove routes for connection 1
        let removed = router.remove_by_connection(1).await;
        assert_eq!(removed, 2);
        assert_eq!(router.route_count().await, 1);

        // skill3 should still exist
        assert!(router.lookup("skill3").await.is_ok());
    }

    #[tokio::test]
    async fn test_router_capacity_exceeded() {
        let router = Router::with_max_routes(2);

        router
            .register("s1".to_string(), "p1".to_string(), 1)
            .await
            .unwrap();
        router
            .register("s2".to_string(), "p2".to_string(), 1)
            .await
            .unwrap();

        // Third registration should fail
        let result = router.register("s3".to_string(), "p3".to_string(), 1).await;
        assert!(matches!(result, Err(RouterError::CapacityExceeded(2))));

        // Updating existing route should succeed
        let result = router
            .register("s1".to_string(), "p1-new".to_string(), 1)
            .await;
        assert!(result.is_ok());
    }
}
