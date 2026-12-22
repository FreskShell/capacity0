//! Property-based tests for the payment processor

use capacity::prelude::*;
use capacity::{config::ProcessorConfig, handlers::{PaymentEvent, PaymentEventHandler, FailingHandler}, persistence::Persistence, processing::EventProcessor};
use proptest::prelude::*;
use std::sync::Arc;
use tempfile::TempDir;
use tokio::time::{sleep, Duration};

fn create_test_config(temp_dir: &TempDir) -> ProcessorConfig {
    ProcessorConfig {
        persistence: capacity::config::PersistenceConfig {
            path: temp_dir.path().to_str().unwrap().to_string(),
            sync_writes: true,
            cache_capacity: 1024 * 1024,
        },
        processing: capacity::config::ProcessingConfig {
            max_concurrency: 4,
            handler_timeout_ms: 5000,
            event_buffer_size: 100,
            shutdown_timeout_ms: 5000,
        },
        retry: capacity::config::RetryConfig {
            max_attempts: 3,
            initial_delay_ms: 5,
            max_delay_ms: 50,
            backoff_multiplier: 1.5,
            jitter_factor: 0.0,
        },
        dead_letter: capacity::config::DeadLetterConfig {
            enabled: true,
            max_size: 100,
            path: None,
        },
        metrics: capacity::config::MetricsConfig {
            enabled: false,
            address: "0.0.0.0".to_string(),
            port: 9090,
        },
    }
}

fn create_payment_event(payment_id: String, idempotency_key: String, amount: i64) -> Event<PaymentEvent> {
    Event::new(
        "payment_received".to_string(),
        idempotency_key,
        PaymentEvent {
            payment_id,
            amount,
            currency: "USD".to_string(),
            customer_id: "cust-123".to_string(),
            payment_method: "card".to_string(),
            metadata: std::collections::HashMap::new(),
        },
    )
}

proptest! {
    #[test]
    fn test_idempotency_property(keys in prop::collection::vec("[a-z0-9]{10,20}", 1..10)) {
        let rt = tokio::runtime::Runtime::new().unwrap();
        rt.block_on(async {
            let temp_dir = TempDir::new().unwrap();
            let config = create_test_config(&temp_dir);

            let persistence = Arc::new(Persistence::open(&config.persistence).unwrap());
            let handler = Arc::new(PaymentEventHandler {
                processor_name: "test".to_string(),
            });

            let mut processor = EventProcessor::builder(config.clone())
                .persistence(persistence.clone())
                .handler(handler)
                .build()
                .unwrap();

            // Submit events with same idempotency key (using first key for all)
            let first_key = keys[0].clone();
            let mut event_ids = Vec::new();
            
            for i in 0..keys.len() {
                let event = create_payment_event(
                    format!("pay-{}", i),
                    first_key.clone(), // Use same key for all
                    1000 + i as i64 * 100,
                );
                let event_id = processor.submit(event).await.unwrap();
                event_ids.push(event_id);
            }

            sleep(Duration::from_millis(500)).await;

            // All should return the same ID as the first
            for id in &event_ids[1..] {
                prop_assert_eq!(*id, event_ids[0]);
            }

            // Only one event should be in storage
            let completed: Vec<Event<PaymentEvent>> = persistence
                .events()
                .get_by_state(capacity::event::EventState::Completed, 10)
                .unwrap();
            prop_assert_eq!(completed.len(), 1);

            processor.shutdown().await.unwrap();
            Ok::<(), TestCaseError>(())
        })?;
    }
}

proptest! {
    #[test]
    fn test_concurrent_submissions_property(num_events in 1..20usize) {
        let rt = tokio::runtime::Runtime::new().unwrap();
        rt.block_on(async {
            let temp_dir = TempDir::new().unwrap();
            let config = create_test_config(&temp_dir);

            let persistence = Arc::new(Persistence::open(&config.persistence).unwrap());
            let handler = Arc::new(PaymentEventHandler {
                processor_name: "test".to_string(),
            });

            let mut processor = EventProcessor::builder(config.clone())
                .persistence(persistence.clone())
                .handler(handler)
                .build()
                .unwrap();

            // Submit many events concurrently
            let mut handles = Vec::new();
            for i in 0..num_events {
                let processor_clone = EventProcessor::builder(config.clone())
                    .persistence(persistence.clone())
                    .handler(Arc::new(PaymentEventHandler {
                        processor_name: "test".to_string(),
                    }))
                    .build()
                    .unwrap();
                
                let event = create_payment_event(
                    format!("pay-concurrent-{}", i),
                    format!("idem-concurrent-{}", i),
                    1000 + i as i64,
                );
                
                handles.push(tokio::spawn(async move {
                    processor_clone.submit(event).await
                }));
            }

            // Wait for all
            for handle in handles {
                handle.await.unwrap().unwrap();
            }

            sleep(Duration::from_millis(1000)).await;

            // All should be completed
            let completed: Vec<Event<PaymentEvent>> = persistence
                .events()
                .get_by_state(capacity::event::EventState::Completed, 100)
                .unwrap();
            prop_assert_eq!(completed.len(), num_events);

            processor.shutdown().await.unwrap();
            Ok::<(), TestCaseError>(())
        })?;
    }
}

proptest! {
    #[test]
    fn test_retry_eventually_succeeds(max_failures in 0..5u32) {
        let rt = tokio::runtime::Runtime::new().unwrap();
        rt.block_on(async {
            let temp_dir = TempDir::new().unwrap();
            let config = create_test_config(&temp_dir);

            let persistence = Arc::new(Persistence::open(&config.persistence).unwrap());
            let handler = Arc::new(FailingHandler::<PaymentEvent>::new(max_failures));

            let mut processor = EventProcessor::builder(config.clone())
                .persistence(persistence.clone())
                .handler(handler)
                .build()
                .unwrap();

            let event = create_payment_event("pay-retry-prop".to_string(), "idem-retry-prop".to_string(), 1000);
            let event_id = processor.submit(event).await.unwrap();

            // Wait for retries
            sleep(Duration::from_millis(2000)).await;

            let stored: Option<Event<PaymentEvent>> = persistence.events().get(event_id).unwrap();
            prop_assert!(stored.is_some());
            
            let stored = stored.unwrap();
            if max_failures < config.retry.max_attempts {
                prop_assert_eq!(stored.metadata.state, capacity::event::EventState::Completed);
                prop_assert_eq!(stored.metadata.attempt, max_failures + 1);
            } else {
                prop_assert_eq!(stored.metadata.state, capacity::event::EventState::DeadLettered);
            }

            processor.shutdown().await.unwrap();
            Ok::<(), TestCaseError>(())
        })?;
    }
}

proptest! {
    #[test]
    fn test_recovery_restores_all_pending(num_events in 1..10usize) {
        let rt = tokio::runtime::Runtime::new().unwrap();
        rt.block_on(async {
            let temp_dir = TempDir::new().unwrap();
            let config = create_test_config(&temp_dir);

            // First process: submit events and shutdown immediately
            {
                let persistence = Arc::new(Persistence::open(&config.persistence).unwrap());
                let handler = Arc::new(PaymentEventHandler {
                    processor_name: "test".to_string(),
                });

                let mut processor = EventProcessor::builder(config.clone())
                    .persistence(persistence.clone())
                    .handler(handler)
                    .build()
                    .unwrap();

                for i in 0..num_events {
                    let event = create_payment_event(
                        format!("pay-rec-{}", i),
                        format!("idem-rec-{}", i),
                        1000 + i as i64,
                    );
                    processor.submit(event).await.unwrap();
                }

                processor.shutdown().await.unwrap();
            }

            // Second process: recover
            {
                let persistence = Arc::new(Persistence::open(&config.persistence).unwrap());
                let handler = Arc::new(PaymentEventHandler {
                    processor_name: "test".to_string(),
                });

                let mut processor = EventProcessor::builder(config.clone())
                    .persistence(persistence.clone())
                    .handler(handler)
                    .build()
                    .unwrap();

                let recovery = capacity::processing::RecoveryManager::new(config, persistence.clone());
                let stats = recovery.recover(&processor).await.unwrap();

                prop_assert_eq!(stats.pending_recovered, num_events);

                sleep(Duration::from_millis(1000)).await;

                let completed: Vec<Event<PaymentEvent>> = persistence
                    .events()
                    .get_by_state(capacity::event::EventState::Completed, 100)
                    .unwrap();
                prop_assert_eq!(completed.len(), num_events);

                processor.shutdown().await.unwrap();
            }
            Ok::<(), TestCaseError>(())
        })?;
    }
}

proptest! {
    #[test]
    fn test_persistence_survives_restart(num_events in 1..10usize) {
        let rt = tokio::runtime::Runtime::new().unwrap();
        rt.block_on(async {
            let temp_dir = TempDir::new().unwrap();
            let config = create_test_config(&temp_dir);

            let mut event_ids = Vec::new();

            // First process
            {
                let persistence = Arc::new(Persistence::open(&config.persistence).unwrap());
                let handler = Arc::new(PaymentEventHandler {
                    processor_name: "test".to_string(),
                });

                let mut processor = EventProcessor::builder(config.clone())
                    .persistence(persistence.clone())
                    .handler(handler)
                    .build()
                    .unwrap();

                for i in 0..num_events {
                    let event = create_payment_event(
                        format!("pay-persist-{}", i),
                        format!("idem-persist-{}", i),
                        1000 + i as i64,
                    );
                    let event_id = processor.submit(event).await.unwrap();
                    event_ids.push(event_id);
                }

                sleep(Duration::from_millis(500)).await;
                processor.shutdown().await.unwrap();
            }

            // Second process - verify all events still exist
            {
                let persistence = Arc::new(Persistence::open(&config.persistence).unwrap());

                for event_id in &event_ids {
                    let stored: Option<Event<PaymentEvent>> = persistence.events().get(*event_id).unwrap();
                    prop_assert!(stored.is_some());
                    prop_assert_eq!(stored.unwrap().metadata.state, capacity::event::EventState::Completed);
                }
            }
            Ok::<(), TestCaseError>(())
        })?;
    }
}