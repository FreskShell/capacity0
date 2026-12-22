use crate::error::{PersistenceError, PersistenceResult};
use crate::event::EventId;
use sled::{Db, Tree};
use std::sync::Arc;

/// Store for idempotency keys to prevent duplicate processing
pub struct IdempotencyStore {
    tree: Arc<Tree>,
}

impl IdempotencyStore {
    /// Create a new idempotency store
    pub fn new(db: Arc<Db>) -> PersistenceResult<Self> {
        let tree = Arc::new(db.open_tree("idempotency")?);
        Ok(Self { tree })
    }

    /// Try to reserve an idempotency key.
    /// Returns Ok(event_id) if the key was reserved (not seen before).
    /// Returns Err if the key already exists.
    pub fn try_reserve(
        &self,
        idempotency_key: &str,
        event_id: EventId,
    ) -> PersistenceResult<EventId> {
        let key = idempotency_key.as_bytes();
        let value = event_id.as_bytes().to_vec();

        // Use compare-and-swap for atomic check-and-set
        let result = self.tree.compare_and_swap(key, None::<&[u8]>, Some(value))?;

        match result {
            Ok(_) => Ok(event_id), // Successfully reserved
            Err(current) => {
                // Key already exists, return the existing event ID
                let existing_bytes = current.current.ok_or_else(|| 
                    PersistenceError::Database("Invalid event ID in idempotency store".to_string()))?;
                let existing_id = EventId::from_slice(existing_bytes.as_ref())
                    .map_err(|_| PersistenceError::Database("Invalid event ID in idempotency store".to_string()))?;
                Err(PersistenceError::Database(format!(
                    "Idempotency key already exists: {}",
                    existing_id
                )))
            }
        }
    }

    /// Check if an idempotency key exists
    pub fn contains(&self, idempotency_key: &str) -> PersistenceResult<bool> {
        let key = idempotency_key.as_bytes();
        Ok(self.tree.contains_key(key)?)
    }

    /// Get the event ID associated with an idempotency key
    pub fn get(&self, idempotency_key: &str) -> PersistenceResult<Option<EventId>> {
        let key = idempotency_key.as_bytes();
        let value = self.tree.get(key)?;

        match value {
            Some(bytes) => {
                let event_id = EventId::from_slice(bytes.as_ref())
                    .map_err(|_| PersistenceError::Database("Invalid event ID in idempotency store".to_string()))?;
                Ok(Some(event_id))
            }
            None => Ok(None),
        }
    }

    /// Remove an idempotency key (use with caution)
    pub fn remove(&self, idempotency_key: &str) -> PersistenceResult<bool> {
        let key = idempotency_key.as_bytes();
        Ok(self.tree.remove(key)?.is_some())
    }

    /// Get all idempotency keys (for debugging/monitoring)
    pub fn len(&self) -> usize {
        self.tree.len()
    }

    /// Check if store is empty
    pub fn is_empty(&self) -> bool {
        self.tree.is_empty()
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::event::EventId;
    use tempfile::TempDir;
    use uuid::Uuid;

    fn create_test_store() -> (IdempotencyStore, TempDir) {
        let temp_dir = TempDir::new().unwrap();
        let config = sled::Config::new()
            .path(temp_dir.path())
            .cache_capacity(1024 * 1024)
            .temporary(true);
        let db = Arc::new(config.open().unwrap());
        let store = IdempotencyStore::new(db).unwrap();
        (store, temp_dir)
    }

    #[test]
    fn test_try_reserve_new_key() {
        let (store, _temp) = create_test_store();
        let event_id = Uuid::now_v7();

        let result = store.try_reserve("new-key", event_id).unwrap();
        assert_eq!(result, event_id);
    }

    #[test]
    fn test_try_reserve_existing_key() {
        let (store, _temp) = create_test_store();
        let event_id1 = Uuid::now_v7();
        let event_id2 = Uuid::now_v7();

        store.try_reserve("existing-key", event_id1).unwrap();
        let result = store.try_reserve("existing-key", event_id2);

        assert!(result.is_err());
        let err = result.unwrap_err().to_string();
        assert!(err.contains("already exists"));
    }

    #[test]
    fn test_contains() {
        let (store, _temp) = create_test_store();
        let event_id = Uuid::now_v7();

        assert!(!store.contains("test-key").unwrap());
        store.try_reserve("test-key", event_id).unwrap();
        assert!(store.contains("test-key").unwrap());
    }

    #[test]
    fn test_get() {
        let (store, _temp) = create_test_store();
        let event_id = Uuid::now_v7();

        assert!(store.get("test-key").unwrap().is_none());
        store.try_reserve("test-key", event_id).unwrap();
        assert_eq!(store.get("test-key").unwrap(), Some(event_id));
    }
}