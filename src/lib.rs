//! Capacity - Reliable Payment Event Processor
//!
//! A robust Rust crate for processing payment events with:
//! - **Durability**: Events persisted before processing (WAL via sled)
//! - **Idempotency**: Deduplication via idempotency keys
//! - **Backpressure**: Bounded concurrency with configurable limits
//! - **Recovery**: Automatic recovery of pending/stale events on restart
//! - **Extensibility**: Pluggable event handlers

pub mod config;
pub mod error;
pub mod event;
pub mod handlers;
pub mod metrics;
pub mod persistence;
pub mod processing;

use crate::config::ProcessorConfig;
use crate::error::ProcessingResult;
use crate::event::EventPayload;
use crate::persistence::Persistence;
use crate::processing::EventProcessor;
use std::sync::Arc;

/// Prelude for convenient imports
pub mod prelude {
    pub use crate::config::{ProcessorConfig, PersistenceConfig, ProcessingConfig, RetryConfig, DeadLetterConfig, MetricsConfig};
    pub use crate::error::{ProcessingError, ProcessingResult, PersistenceError};
    pub use crate::event::{Event, EventHandler, EventPayload, EventMetadata, EventState, EventId, IdempotencyKey, ProcessingOutcome};
    pub use crate::persistence::Persistence;
    pub use crate::processing::{EventProcessor, EventProcessorBuilder};
    pub use crate::handlers::{HandlerRegistry, PaymentEvent, RefundEvent, PaymentEventHandler, RefundEventHandler};
}

/// Create a complete payment processor with default handlers
pub async fn create_payment_processor(
    config: ProcessorConfig,
) -> ProcessingResult<EventProcessor<crate::handlers::PaymentEvent>> {
    // Open persistence
    let persistence = Arc::new(Persistence::open(&config.persistence)?);

    // For now, return a processor for payment events
    // In a real system, you'd have a multi-type processor
    let processor = EventProcessor::builder(config)
        .persistence(persistence)
        .handler(Arc::new(crate::handlers::PaymentEventHandler {
            processor_name: "default".to_string(),
        }))
        .build()?;

    Ok(processor)
}

/// Trait for types that can be used as event processors
pub trait ProcessorFactory<P: EventPayload>: Send + Sync {
    fn create_processor(&self, config: ProcessorConfig) -> ProcessingResult<EventProcessor<P>>;
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::event::Event;
    use crate::handlers::{PaymentEvent, PaymentEventHandler};
    use tempfile::TempDir;

    #[tokio::test]
    async fn test_full_processing_flow() {
        let temp_dir = TempDir::new().unwrap();
        let config = ProcessorConfig {
            persistence: crate::config::PersistenceConfig {
                path: temp_dir.path().to_str().unwrap().to_string(),
                sync_writes: true,
                cache_capacity: 1024 * 1024,
            },
            processing: crate::config::ProcessingConfig {
                max_concurrency: 2,
                handler_timeout_ms: 5000,
                event_buffer_size: 100,
                shutdown_timeout_ms: 5000,
            },
            retry: crate::config::RetryConfig {
                max_attempts: 3,
                initial_delay_ms: 10,
                max_delay_ms: 100,
                backoff_multiplier: 1.5,
                jitter_factor: 0.0,
            },
            dead_letter: crate::config::DeadLetterConfig {
                enabled: true,
                max_size: 100,
                path: None,
            },
            metrics: crate::config::MetricsConfig {
                enabled: false,
                address: "0.0.0.0".to_string(),
                port: 9090,
            },
        };

        let persistence = Arc::new(Persistence::open(&config.persistence).unwrap());
        let handler = Arc::new(PaymentEventHandler {
            processor_name: "test".to_string(),
        });

        let mut processor = EventProcessor::builder(config)
            .persistence(persistence.clone())
            .handler(handler)
            .build()
            .unwrap();

        // Submit an event
        let event = Event::new(
            "payment_received".to_string(),
            "idem-test-1".to_string(),
            PaymentEvent {
                payment_id: "pay-123".to_string(),
                amount: 1000,
                currency: "USD".to_string(),
                customer_id: "cust-456".to_string(),
                payment_method: "card".to_string(),
                metadata: std::collections::HashMap::new(),
            },
        );

        let event_id = processor.submit(event).await.unwrap();
        assert!(!event_id.is_nil());

        // Give it time to process
        tokio::time::sleep(tokio::time::Duration::from_millis(500)).await;

        // Verify event was processed
        let stored: Option<Event<PaymentEvent>> = persistence.events().get(event_id).unwrap();
        assert!(stored.is_some());
        assert_eq!(stored.unwrap().metadata.state, crate::event::EventState::Completed);

        // Shutdown
        processor.shutdown().await.unwrap();
    }

    #[tokio::test]
    async fn test_idempotency() {
        let temp_dir = TempDir::new().unwrap();
        let config = ProcessorConfig {
            persistence: crate::config::PersistenceConfig {
                path: temp_dir.path().to_str().unwrap().to_string(),
                sync_writes: true,
                cache_capacity: 1024 * 1024,
            },
            processing: crate::config::ProcessingConfig {
                max_concurrency: 2,
                handler_timeout_ms: 5000,
                event_buffer_size: 100,
                shutdown_timeout_ms: 5000,
            },
            retry: crate::config::RetryConfig::default(),
            dead_letter: crate::config::DeadLetterConfig::default(),
            metrics: crate::config::MetricsConfig { enabled: false, ..Default::default() },
        };

        let persistence = Arc::new(Persistence::open(&config.persistence).unwrap());
        let handler = Arc::new(PaymentEventHandler {
            processor_name: "test".to_string(),
        });

        let mut processor = EventProcessor::builder(config.clone())
            .persistence(persistence.clone())
            .handler(handler)
            .build()
            .unwrap();

        // Submit same event twice with same idempotency key
        let event1 = Event::new(
            "payment_received".to_string(),
            "idem-duplicate".to_string(),
            PaymentEvent {
                payment_id: "pay-123".to_string(),
                amount: 1000,
                currency: "USD".to_string(),
                customer_id: "cust-456".to_string(),
                payment_method: "card".to_string(),
                metadata: std::collections::HashMap::new(),
            },
        );

        let event2 = Event::new(
            "payment_received".to_string(),
            "idem-duplicate".to_string(),
            PaymentEvent {
                payment_id: "pay-123".to_string(),
                amount: 1000,
                currency: "USD".to_string(),
                customer_id: "cust-456".to_string(),
                payment_method: "card".to_string(),
                metadata: std::collections::HashMap::new(),
            },
        );

        let id1 = processor.submit(event1).await.unwrap();
        let id2 = processor.submit(event2).await.unwrap();

        // Both should return the same event ID (idempotency)
        assert_eq!(id1, id2);

        tokio::time::sleep(tokio::time::Duration::from_millis(500)).await;
        processor.shutdown().await.unwrap();
    }
}