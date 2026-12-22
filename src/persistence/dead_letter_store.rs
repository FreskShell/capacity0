use crate::error::{PersistenceError, PersistenceResult};
use crate::event::{Event, EventId, EventMetadata};
use sled::{Db, Tree};
use std::sync::Arc;

/// Store for dead letter events (failed permanently)
pub struct DeadLetterStore {
    tree: Arc<Tree>,
    metadata_tree: Arc<Tree>,
}

impl DeadLetterStore {
    /// Create a new dead letter store
    pub fn new(db: Arc<Db>) -> PersistenceResult<Self> {
        let tree = Arc::new(db.open_tree("dead_letters")?);
        let metadata_tree = Arc::new(db.open_tree("dead_letters_meta")?);
        Ok(Self {
            tree,
            metadata_tree,
        })
    }

    /// Add an event to the dead letter queue
    pub fn add<P: serde::Serialize>(
        &self,
        event: &Event<P>,
        error: &str,
    ) -> PersistenceResult<()> {
        let mut metadata = event.metadata.clone();
        metadata.mark_dead_lettered(error.to_string());

        let key = metadata.id.as_bytes().to_vec();
        let payload_bytes = serde_json::to_vec(&event.payload)?;
        let metadata_bytes = serde_json::to_vec(&metadata)?;

        // Insert both
        self.tree.insert(key.clone(), payload_bytes)?;
        self.metadata_tree.insert(key, metadata_bytes)?;

        Ok(())
    }

    /// Get a dead letter event by ID
    pub fn get<P: for<'de> serde::Deserialize<'de>>(
        &self,
        id: EventId,
    ) -> PersistenceResult<Option<Event<P>>> {
        let key = id.as_bytes();
        let payload = self.tree.get(key)?;
        let metadata = self.metadata_tree.get(key)?;

        match (payload, metadata) {
            (Some(payload_bytes), Some(meta_bytes)) => {
                let payload: P = serde_json::from_slice(&payload_bytes)?;
                let metadata: EventMetadata = serde_json::from_slice(&meta_bytes)?;
                Ok(Some(Event { metadata, payload }))
            }
            (None, None) => Ok(None),
            _ => Err(PersistenceError::Database(
                "Inconsistent dead letter data".to_string(),
            )),
        }
    }

    /// Get all dead letter events (with limit)
    pub fn get_all<P: for<'de> serde::Deserialize<'de>>(
        &self,
        limit: usize,
    ) -> PersistenceResult<Vec<Event<P>>> {
        let mut events = Vec::new();

        for entry in self.metadata_tree.iter() {
            if events.len() >= limit {
                break;
            }

            let (_, meta_bytes) = entry?;
            let metadata: EventMetadata = serde_json::from_slice(&meta_bytes)?;

            let key = metadata.id.as_bytes();
            if let Some(payload_bytes) = self.tree.get(key)? {
                let payload: P = serde_json::from_slice(&payload_bytes)?;
                events.push(Event { metadata, payload });
            }
        }

        Ok(events)
    }

    /// Count dead letter events
    pub fn count(&self) -> usize {
        self.metadata_tree.len()
    }

    /// Remove a dead letter event (after manual review/fix)
    pub fn remove(&self, id: EventId) -> PersistenceResult<bool> {
        let key = id.as_bytes();
        let payload_removed = self.tree.remove(key)?.is_some();
        let meta_removed = self.metadata_tree.remove(key)?.is_some();
        Ok(payload_removed && meta_removed)
    }

    /// Retry a dead letter event (move back to pending)
    pub fn retry<P: serde::Serialize + for<'de> serde::Deserialize<'de>>(
        &self,
        event_store: &crate::persistence::event_store::EventStore,
        id: EventId,
    ) -> PersistenceResult<Option<Event<P>>> {
        let event: Option<Event<P>> = self.get(id)?;
        
        if let Some(mut event) = event {
            // Remove from dead letter
            self.remove(id)?;
            
            // Reset metadata for retry
            event.metadata.state = crate::event::EventState::Pending;
            event.metadata.attempt = 0;
            event.metadata.last_error = None;
            event.metadata.processing_started_at = None;
            event.metadata.completed_at = None;
            event.metadata.updated_at = chrono::Utc::now();
            
            // Insert back to event store
            event_store.insert(&event)?;
            
            Ok(Some(event))
        } else {
            Ok(None)
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::event::Event;
    use crate::persistence::event_store::EventStore;
    use tempfile::TempDir;

    #[derive(serde::Serialize, serde::Deserialize, Debug, PartialEq)]
    struct TestPayload {
        amount: i64,
    }

    impl crate::event::EventPayload for TestPayload {
        fn event_type() -> &'static str {
            "test_payment"
        }
    }

    fn create_test_stores() -> (DeadLetterStore, EventStore, TempDir) {
        let temp_dir = TempDir::new().unwrap();
        let config = sled::Config::new()
            .path(temp_dir.path())
            .cache_capacity(1024 * 1024)
            .temporary(true);
        let db = Arc::new(config.open().unwrap());
        let dead_letter = DeadLetterStore::new(db.clone()).unwrap();
        let event_store = EventStore::new(db).unwrap();
        (dead_letter, event_store, temp_dir)
    }

    #[test]
    fn test_add_and_get_dead_letter() {
        let (dead_letter, _event_store, _temp) = create_test_stores();

        let event = Event::new(
            "test_payment".to_string(),
            "idem-key-1".to_string(),
            TestPayload { amount: 1000 },
        );

        dead_letter.add(&event, "Max retries exceeded").unwrap();

        let retrieved: Option<Event<TestPayload>> = dead_letter.get(event.id()).unwrap();
        assert!(retrieved.is_some());
        let retrieved = retrieved.unwrap();
        assert_eq!(retrieved.metadata.state, crate::event::EventState::DeadLettered);
        assert_eq!(retrieved.metadata.last_error, Some("Max retries exceeded".to_string()));
    }

    #[test]
    fn test_retry_dead_letter() {
        let (dead_letter, event_store, _temp) = create_test_stores();

        let mut event = Event::new(
            "test_payment".to_string(),
            "idem-key-2".to_string(),
            TestPayload { amount: 2000 },
        );
        event.metadata.mark_failed("Some error".to_string());

        dead_letter.add(&event, "Max retries exceeded").unwrap();
        assert_eq!(dead_letter.count(), 1);

        let retried: Option<Event<TestPayload>> = dead_letter.retry(&event_store, event.id()).unwrap();
        assert!(retried.is_some());
        let retried = retried.unwrap();
        assert_eq!(retried.metadata.state, crate::event::EventState::Pending);
        assert_eq!(retried.metadata.attempt, 0);
        assert_eq!(dead_letter.count(), 0);
        
        // Verify it's in event store
        let in_event_store: Option<Event<TestPayload>> = event_store.get(event.id()).unwrap();
        assert!(in_event_store.is_some());
    }
}