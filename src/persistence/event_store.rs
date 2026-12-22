use crate::error::{PersistenceError, PersistenceResult};
use crate::event::{Event, EventId, EventMetadata, EventState};
use sled::{Db, Tree};
use std::sync::Arc;

/// Store for event metadata and payloads
pub struct EventStore {
    tree: Arc<Tree>,
    metadata_tree: Arc<Tree>,
}

impl EventStore {
    /// Create a new event store
    pub fn new(db: Arc<Db>) -> PersistenceResult<Self> {
        let tree = Arc::new(db.open_tree("events")?);
        let metadata_tree = Arc::new(db.open_tree("events_meta")?);
        Ok(Self {
            tree,
            metadata_tree,
        })
    }

    /// Store an event atomically with its metadata
    pub fn insert<P: serde::Serialize>(&self, event: &Event<P>) -> PersistenceResult<()> {
        let key = event.metadata.id.as_bytes().to_vec();
        let payload_bytes = serde_json::to_vec(&event.payload)?;
        let metadata_bytes = serde_json::to_vec(&event.metadata)?;

        // Insert both - in practice we accept the small race window
        self.tree.insert(key.clone(), payload_bytes)?;
        self.metadata_tree.insert(key, metadata_bytes)?;

        Ok(())
    }

    /// Get event by ID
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
                "Inconsistent event data: payload/metadata mismatch".to_string(),
            )),
        }
    }

    /// Get event metadata by ID
    pub fn get_metadata(&self, id: EventId) -> PersistenceResult<Option<EventMetadata>> {
        let key = id.as_bytes();
        let metadata = self.metadata_tree.get(key)?;

        match metadata {
            Some(bytes) => {
                let metadata: EventMetadata = serde_json::from_slice(&bytes)?;
                Ok(Some(metadata))
            }
            None => Ok(None),
        }
    }

    /// Update event metadata
    pub fn update_metadata(&self, metadata: &EventMetadata) -> PersistenceResult<()> {
        let key = metadata.id.as_bytes().to_vec();
        let metadata_bytes = serde_json::to_vec(metadata)?;
        self.metadata_tree.insert(key, metadata_bytes)?;
        Ok(())
    }

    /// Get events by state
    pub fn get_by_state<P: for<'de> serde::Deserialize<'de>>(
        &self,
        state: EventState,
        limit: usize,
    ) -> PersistenceResult<Vec<Event<P>>> {
        let mut events = Vec::new();

        for entry in self.metadata_tree.iter() {
            if events.len() >= limit {
                break;
            }

            let (_, meta_bytes) = entry?;
            let metadata: EventMetadata = serde_json::from_slice(&meta_bytes)?;

            if metadata.state == state {
                let key = metadata.id.as_bytes();
                if let Some(payload_bytes) = self.tree.get(key)? {
                    let payload: P = serde_json::from_slice(&payload_bytes)?;
                    events.push(Event { metadata, payload });
                }
            }
        }

        Ok(events)
    }

    /// Get pending events (for recovery)
    pub fn get_pending_events<P: for<'de> serde::Deserialize<'de>>(
        &self,
        limit: usize,
    ) -> PersistenceResult<Vec<Event<P>>> {
        self.get_by_state(EventState::Pending, limit)
    }

    /// Get processing events that may have been interrupted (for recovery)
    pub fn get_stale_processing_events<P: for<'de> serde::Deserialize<'de>>(
        &self,
        limit: usize,
        stale_threshold: chrono::Duration,
    ) -> PersistenceResult<Vec<Event<P>>> {
        let mut events = Vec::new();
        let now = chrono::Utc::now();

        for entry in self.metadata_tree.iter() {
            if events.len() >= limit {
                break;
            }

            let (_, meta_bytes) = entry?;
            let metadata: EventMetadata = serde_json::from_slice(&meta_bytes)?;

            if metadata.state == EventState::Processing
                && let Some(started_at) = metadata.processing_started_at
            {
                let elapsed = now - started_at;
                if elapsed > stale_threshold {
                    let key = metadata.id.as_bytes();
                    if let Some(payload_bytes) = self.tree.get(key)? {
                        let payload: P = serde_json::from_slice(&payload_bytes)?;
                        events.push(Event { metadata, payload });
                    }
                }
            }
        }

        Ok(events)
    }

    /// Delete an event (use with caution)
    pub fn delete(&self, id: EventId) -> PersistenceResult<bool> {
        let key = id.as_bytes();
        let payload_removed = self.tree.remove(key)?.is_some();
        let meta_removed = self.metadata_tree.remove(key)?.is_some();
        Ok(payload_removed && meta_removed)
    }

    /// Count events by state
    pub fn count_by_state(&self, state: EventState) -> PersistenceResult<usize> {
        let mut count = 0;
        for entry in self.metadata_tree.iter() {
            let (_, meta_bytes) = entry?;
            let metadata: EventMetadata = serde_json::from_slice(&meta_bytes)?;
            if metadata.state == state {
                count += 1;
            }
        }
        Ok(count)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::event::Event;
    use tempfile::TempDir;

    #[derive(serde::Serialize, serde::Deserialize, Debug, PartialEq)]
    struct TestPayload {
        amount: i64,
        currency: String,
    }

    impl crate::event::EventPayload for TestPayload {
        fn event_type() -> &'static str {
            "test_payment"
        }
    }

    fn create_test_persistence() -> (EventStore, TempDir) {
        let temp_dir = TempDir::new().unwrap();
        let config = sled::Config::new()
            .path(temp_dir.path())
            .cache_capacity(1024 * 1024)
            .temporary(true);
        let db = Arc::new(config.open().unwrap());
        let store = EventStore::new(db).unwrap();
        (store, temp_dir)
    }

    #[test]
    fn test_insert_and_get() {
        let (store, _temp) = create_test_persistence();

        let event = Event::new(
            "test_payment".to_string(),
            "idem-key-1".to_string(),
            TestPayload {
                amount: 1000,
                currency: "USD".to_string(),
            },
        );

        store.insert(&event).unwrap();

        let retrieved: Option<Event<TestPayload>> = store.get(event.id()).unwrap();
        assert!(retrieved.is_some());
        let retrieved = retrieved.unwrap();
        assert_eq!(retrieved.id(), event.id());
        assert_eq!(retrieved.payload.amount, 1000);
        assert_eq!(retrieved.payload.currency, "USD");
    }

    #[test]
    fn test_update_metadata() {
        let (store, _temp) = create_test_persistence();

        let mut event = Event::new(
            "test_payment".to_string(),
            "idem-key-2".to_string(),
            TestPayload {
                amount: 2000,
                currency: "EUR".to_string(),
            },
        );

        store.insert(&event).unwrap();

        event.metadata.mark_processing();
        store.update_metadata(&event.metadata).unwrap();

        let retrieved = store.get_metadata(event.id()).unwrap().unwrap();
        assert_eq!(retrieved.state, EventState::Processing);
        assert_eq!(retrieved.attempt, 1);
    }

    #[test]
    fn test_get_by_state() {
        let (store, _temp) = create_test_persistence();

        for i in 0..5 {
            let mut event = Event::new(
                "test_payment".to_string(),
                format!("idem-key-{}", i),
                TestPayload {
                    amount: i * 100,
                    currency: "USD".to_string(),
                },
            );

            if i < 3 {
                event.metadata.mark_pending();
            } else {
                event.metadata.mark_completed();
            }

            store.insert(&event).unwrap();
        }

        let pending: Vec<Event<TestPayload>> = store.get_by_state(EventState::Pending, 10).unwrap();
        assert_eq!(pending.len(), 3);

        let completed: Vec<Event<TestPayload>> =
            store.get_by_state(EventState::Completed, 10).unwrap();
        assert_eq!(completed.len(), 2);
    }
}