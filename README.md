# Capacity Payment Processor

A robust Rust crate for processing payment events/webhooks with **durability**, **idempotency**, and **backpressure control**.

## Features

- **Durability**: Events persisted via embedded ACID database (sled) before processing
- **Idempotency**: Atomic deduplication using idempotency keys
- **Backpressure**: Bounded concurrency with configurable limits
- **Recovery**: Automatic recovery of pending/stale events on restart
- **Extensible**: Pluggable event handlers via trait system
- **Observable**: Prometheus metrics built-in
- **Zero unsafe**: Pure safe Rust, no `unwrap()`/`expect()` in library code

## Quick Start

### Add to your `Cargo.toml`

```toml
[dependencies]
capacity = { path = "../payment-processor" }
tokio = { version = "1.40", features = ["full"] }
```

### Basic Usage

```rust
use capacity::prelude::*;
use capacity::{EventProcessor, config::ProcessorConfig, handlers::PaymentEvent};
use std::sync::Arc;
use tempfile::TempDir;

#[tokio::main]
async fn main() -> Result<(), Box<dyn std::error::Error>> {
    // Setup
    let temp_dir = TempDir::new()?;
    let config = ProcessorConfig {
        persistence: config::PersistenceConfig {
            path: temp_dir.path().to_str().unwrap().to_string(),
            sync_writes: true,
            cache_capacity: 1024 * 1024,
        },
        ..Default::default()
    };

    let persistence = Arc::new(capacity::Persistence::open(&config.persistence)?);
    
    let mut processor = EventProcessor::builder(config)
        .persistence(persistence)
        .handler(Arc::new(PaymentEventHandler {
            processor_name: "my-app".to_string(),
        }))
        .build()?;

    // Submit event with idempotency key
    let event = Event::new(
        "payment_received".to_string(),
        "idem-key-123".to_string(),  // Deduplication key
        PaymentEvent {
            payment_id: "pay_abc".to_string(),
            amount: 1000,
            currency: "USD".to_string(),
            customer_id: "cust_123".to_string(),
            payment_method: "card".to_string(),
            metadata: Default::default(),
        },
    );

    let event_id = processor.submit(event).await?;
    println!("Event submitted: {}", event_id);

    // Graceful shutdown
    processor.shutdown().await?;
    Ok(())
}
```

## Configuration

Create a `config.toml`:

```toml
[persistence]
path = "./data/payment_processor"
sync_writes = true
cache_capacity = 67108864

[processing]
max_concurrency = 10
handler_timeout_ms = 30000
event_buffer_size = 1000
shutdown_timeout_ms = 60000

[retry]
max_attempts = 5
initial_delay_ms = 1000
max_delay_ms = 60000
backoff_multiplier = 2.0
jitter_factor = 0.1

[dead_letter]
enabled = true
max_size = 10000

[metrics]
enabled = true
address = "0.0.0.0"
port = 9090
```

Load with:
```rust
let config = ProcessorConfig::from_file("config")?;
```

## Running Tests

```bash
# Run all tests
cargo test

# Run with output
cargo test -- --nocapture

# Run specific test
cargo test test_idempotency

# Run property tests
cargo test --test property_tests

# Run integration tests only
cargo test --test integration_tests
```

## Code Quality

```bash
# Run clippy with deny warnings
cargo clippy -- -D warnings

# Run clippy on tests too
cargo clippy --tests -- -D warnings

# Format code
cargo fmt --check

# Check for vulnerabilities
cargo audit
```

## Running the Example

```bash
# With default config
cargo run --example main

# With custom config
RUST_LOG=debug cargo run --example main
```

## Metrics

When enabled, Prometheus metrics available at `http://localhost:9090/metrics`:

| Metric | Type | Description |
|--------|------|-------------|
| `capacity_events_received_total` | Counter | Events received by type |
| `capacity_events_processed_total` | Counter | Successfully processed |
| `capacity_events_failed_total` | Counter | Failed (with error type) |
| `capacity_events_dead_lettered_total` | Counter | Moved to DLQ |
| `capacity_events_retried_total` | Counter | Retry attempts |
| `capacity_processing_duration_seconds` | Histogram | Handler latency |
| `capacity_queue_depth` | Gauge | Pending events in channel |
| `capacity_active_workers` | Gauge | Currently processing |
| `capacity_idempotency_hits_total` | Counter | Duplicate events rejected |
| `capacity_recovery_events_total` | Counter | Events recovered on startup |

## Architecture

See [DESIGN.md](DESIGN.md) for detailed architecture, trade-offs, and invariants.

### Core Guarantees

1. **Durability**: Event persisted to disk (fsync) before `submit()` returns
2. **Idempotency**: Same idempotency key → same event ID, processed once
3. **Backpressure**: `max_concurrency` workers, `event_buffer_size` queue

### Event Lifecycle

```
Received → Persisted(Pending) → Processing → Completed
                            ↓
                       Failed → Retry (exponential backoff)
                            ↓
                       DeadLettered (max retries exceeded)
```

### Recovery

On restart, automatically recovers:
- **Pending events**: Never started → resubmitted
- **Stale processing**: Stuck > 2× timeout → reset → resubmitted

Idempotency keys prevent duplicate processing during recovery.

## Extending with Custom Events

```rust
use capacity::{EventPayload, EventHandler, Event, ProcessingError, ProcessingResult};
use async_trait::async_trait;
use serde::{Deserialize, Serialize};
use std::collections::HashMap;

// 1. Define payload
#[derive(Debug, Clone, Serialize, Deserialize)]
struct MyCustomEvent {
    order_id: String,
    amount: i64,
}

impl EventPayload for MyCustomEvent {
    fn event_type() -> &'static str { "my_custom_event" }
    
    fn validate(&self) -> ProcessingResult<()> {
        if self.amount <= 0 {
            return Err(ProcessingError::InvalidEventData("Amount must be positive".into()));
        }
        Ok(())
    }
}

// 2. Implement handler
struct MyCustomHandler;

#[async_trait]
impl EventHandler<MyCustomEvent> for MyCustomHandler {
    async fn handle(&self, event: &Event<MyCustomEvent>) -> ProcessingResult<()> {
        // Your business logic here
        println!("Processing order {}", event.payload.order_id);
        Ok(())
    }
}

// 3. Use with processor
let mut processor = EventProcessor::builder(config)
    .persistence(persistence)
    .handler(Arc::new(MyCustomHandler))
    .build()?;
```

## Project Structure

```
src/
├── lib.rs              # Public API, prelude
├── config.rs           # Configuration types
├── error.rs            # Error types
├── event.rs            # Event, metadata, traits
├── persistence/        # Embedded DB layer
│   ├── mod.rs          # Persistence facade
│   ├── event_store.rs  # Event CRUD
│   ├── idempotency_store.rs  # Dedup keys
│   └── dead_letter_store.rs  # Failed events
├── processing/         # Worker pool, recovery
│   ├── processor.rs    # EventProcessor
│   ├── worker.rs       # Worker implementation
│   └── recovery.rs     # Startup recovery
├── handlers/           # Built-in handlers, registry
└── metrics/            # Prometheus metrics
```

## License

MIT OR Apache-2.0