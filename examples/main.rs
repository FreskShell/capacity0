//! Example binary demonstrating the payment processor

use capacity::prelude::*;
use capacity::{handlers::PaymentEvent};
use std::sync::Arc;
use tokio::signal;
use tracing::{info, warn};
use tracing_subscriber::{layer::SubscriberExt, util::SubscriberInitExt};

#[tokio::main]
async fn main() -> Result<(), Box<dyn std::error::Error>> {
    // Initialize tracing
    tracing_subscriber::registry()
        .with(tracing_subscriber::EnvFilter::new(
            std::env::var("RUST_LOG").unwrap_or_else(|_| "info,capacity=debug".to_string()),
        ))
        .with(tracing_subscriber::fmt::layer())
        .init();

    info!("Starting Capacity Payment Processor Example");

    // Load configuration
    let config = ProcessorConfig::from_file("config")?;

    // Initialize metrics
    if let Err(e) = capacity::metrics::init_metrics(&config.metrics) {
        warn!("Failed to initialize metrics: {}", e);
    }

    // Create persistence
    let persistence = Arc::new(Persistence::open(&config.persistence)?);

    // Create processor for payment events
    let processor = EventProcessor::builder(config.clone())
        .persistence(persistence.clone())
        .handler(Arc::new(PaymentEventHandler {
            processor_name: "example".to_string(),
        }))
        .build()?;

    let processor = Arc::new(processor);

    // Spawn a task to submit test events
    let submit_handle = tokio::spawn(submit_test_events(processor.clone()));

    // Wait for shutdown signal
    match signal::ctrl_c().await {
        Ok(()) => info!("Received Ctrl+C, shutting down..."),
        Err(e) => warn!("Failed to listen for Ctrl+C: {}", e),
    }

    // Stop submitting events
    submit_handle.abort();

    // Graceful shutdown
    let processor = Arc::try_unwrap(processor).unwrap_or_else(|_| panic!("Failed to unwrap processor"));
    processor.shutdown().await?;

    info!("Shutdown complete");
    Ok(())
}

/// Submit test events periodically
async fn submit_test_events(processor: Arc<EventProcessor<PaymentEvent>>) {
    let mut interval = tokio::time::interval(tokio::time::Duration::from_secs(1));
    let mut counter = 0;

    loop {
        interval.tick().await;
        counter += 1;

        let event = Event::new(
            "payment_received".to_string(),
            format!("idem-test-{}", counter),
            PaymentEvent {
                payment_id: format!("pay-{}", counter),
                amount: 1000 + (counter * 100),
                currency: "USD".to_string(),
                customer_id: format!("cust-{}", counter % 10),
                payment_method: "card".to_string(),
                metadata: std::collections::HashMap::new(),
            },
        );

        match processor.submit(event).await {
            Ok(event_id) => info!("Submitted event: {}", event_id),
            Err(e) => warn!("Failed to submit event: {}", e),
        }
    }
}