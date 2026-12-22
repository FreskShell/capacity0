use crate::error::{PersistenceError, PersistenceResult};
use sled::Db;
use std::sync::Arc;

mod event_store;
mod idempotency_store;
mod dead_letter_store;

pub use event_store::EventStore;
pub use idempotency_store::IdempotencyStore;
pub use dead_letter_store::DeadLetterStore;

/// Persistence layer for the payment processor
pub struct Persistence {
    db: Arc<Db>,
    events: EventStore,
    idempotency: IdempotencyStore,
    dead_letters: DeadLetterStore,
}

impl Persistence {
    /// Open a new persistence layer
    pub fn open(config: &crate::config::PersistenceConfig) -> PersistenceResult<Self> {
        let db_config = sled::Config::new()
            .path(&config.path)
            .cache_capacity(config.cache_capacity as u64)
            .use_compression(true)
            .temporary(false);

        let db = Arc::new(db_config.open()?);

        let events = EventStore::new(db.clone())?;
        let idempotency = IdempotencyStore::new(db.clone())?;
        let dead_letters = DeadLetterStore::new(db.clone())?;

        Ok(Self {
            db,
            events,
            idempotency,
            dead_letters,
        })
    }

    /// Get the event store
    pub fn events(&self) -> &EventStore {
        &self.events
    }

    /// Get the idempotency store
    pub fn idempotency(&self) -> &IdempotencyStore {
        &self.idempotency
    }

    /// Get the dead letter store
    pub fn dead_letters(&self) -> &DeadLetterStore {
        &self.dead_letters
    }

    /// Flush all pending writes to disk
    pub fn flush(&self) -> PersistenceResult<()> {
        self.db.flush()?;
        Ok(())
    }

    /// Flush async
    pub async fn flush_async(&self) -> PersistenceResult<()> {
        tokio::task::spawn_blocking({
            let db = self.db.clone();
            move || db.flush()
        })
        .await
        .map_err(|e| PersistenceError::Database(e.to_string()))??;
        Ok(())
    }

    /// Close the database
    pub fn close(self) -> PersistenceResult<()> {
        self.db.flush()?;
        drop(self.db);
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use tempfile::TempDir;

    #[test]
    fn test_persistence_open_close() {
        let temp_dir = TempDir::new().unwrap();
        let config = crate::config::PersistenceConfig {
            path: temp_dir.path().to_str().unwrap().to_string(),
            sync_writes: true,
            cache_capacity: 1024 * 1024,
        };

        let persistence = Persistence::open(&config).unwrap();
        persistence.close().unwrap();
    }

    #[test]
    fn test_persistence_flush() {
        let temp_dir = TempDir::new().unwrap();
        let config = crate::config::PersistenceConfig {
            path: temp_dir.path().to_str().unwrap().to_string(),
            sync_writes: true,
            cache_capacity: 1024 * 1024,
        };

        let persistence = Persistence::open(&config).unwrap();
        persistence.flush().unwrap();
        persistence.close().unwrap();
    }
}