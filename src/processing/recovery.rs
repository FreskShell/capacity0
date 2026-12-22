use crate::config::ProcessorConfig;
use crate::error::ProcessingResult;
use crate::event::{Event, EventState};
use crate::persistence::Persistence;
use crate::processing::EventProcessor;
use std::sync::Arc;
use tracing::{info, warn};

/// Manages recovery of events after process restart
pub struct RecoveryManager {
    config: ProcessorConfig,
    persistence: Arc<Persistence>,
}

impl RecoveryManager {
    /// Create a new recovery manager
    pub fn new(config: ProcessorConfig, persistence: Arc<Persistence>) -> Self {
        Self { config, persistence }
    }

    /// Recover events that were in progress when the process crashed
    pub async fn recover<P: crate::event::EventPayload + 'static>(
        &self,
        processor: &EventProcessor<P>,
    ) -> ProcessingResult<RecoveryStats> {
        info!("Starting event recovery...");

        let pending_recovered = self.recover_pending_events(processor).await?;
        let stale_recovered = self.recover_stale_processing_events(processor).await?;

        info!(
            "Recovery complete: {} pending, {} stale processing events recovered",
            pending_recovered, stale_recovered
        );

        Ok(RecoveryStats {
            pending_recovered,
            stale_recovered,
        })
    }

    /// Recover events stuck in Pending state
    async fn recover_pending_events<P: crate::event::EventPayload + 'static>(
        &self,
        processor: &EventProcessor<P>,
    ) -> ProcessingResult<usize> {
        let pending_events: Vec<Event<P>> = self
            .persistence
            .events()
            .get_pending_events(self.config.processing.max_concurrency * 2)?;

        let mut recovered = 0;
        for event in pending_events {
            let event_id = event.id();
            info!("Recovering pending event: {}", event_id);
            match processor.submit(event).await {
                Ok(_) => recovered += 1,
                Err(e) => {
                    warn!("Failed to recover pending event {}: {}", event_id, e);
                }
            }
        }

        Ok(recovered)
    }

    /// Recover events stuck in Processing state (likely crashed mid-processing)
    async fn recover_stale_processing_events<P: crate::event::EventPayload + 'static>(
        &self,
        processor: &EventProcessor<P>,
    ) -> ProcessingResult<usize> {
        // Consider events stale if they've been processing for more than 2x handler timeout
        let stale_threshold = chrono::Duration::milliseconds(
            (self.config.processing.handler_timeout_ms * 2) as i64,
        );

        let stale_events: Vec<Event<P>> = self
            .persistence
            .events()
            .get_stale_processing_events(self.config.processing.max_concurrency * 2, stale_threshold)?;

        let mut recovered = 0;
        for mut event in stale_events {
            let event_id = event.id();
            info!("Recovering stale processing event: {}", event_id);
            
            // Reset attempt count for retry
            event.metadata.attempt = 0;
            event.metadata.last_error = None;
            event.metadata.state = EventState::Pending;
            event.metadata.processing_started_at = None;
            event.metadata.updated_at = chrono::Utc::now();

            // Update in persistence
            self.persistence.events().update_metadata(&event.metadata)?;

            match processor.submit(event).await {
                Ok(_) => recovered += 1,
                Err(e) => {
                    warn!("Failed to recover stale event {}: {}", event_id, e);
                }
            }
        }

        Ok(recovered)
    }

    /// Get recovery statistics without performing recovery
    pub async fn get_recovery_stats(&self) -> ProcessingResult<RecoveryStats> {
        let pending_count = self.persistence.events().count_by_state(EventState::Pending)?;
        
        let stale_threshold = chrono::Duration::milliseconds(
            (self.config.processing.handler_timeout_ms * 2) as i64,
        );
        
        let stale_count = self
            .persistence
            .events()
            .get_stale_processing_events::<serde_json::Value>(10000, stale_threshold)?
            .len();

        Ok(RecoveryStats {
            pending_recovered: pending_count,
            stale_recovered: stale_count,
        })
    }
}

/// Statistics from recovery operation
#[derive(Debug, Default, Clone)]
pub struct RecoveryStats {
    /// Number of pending events recovered
    pub pending_recovered: usize,
    /// Number of stale processing events recovered
    pub stale_recovered: usize,
}

impl RecoveryStats {
    /// Total events recovered
    pub fn total(&self) -> usize {
        self.pending_recovered + self.stale_recovered
    }
}