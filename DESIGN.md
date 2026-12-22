# Capacity Payment Processor - Design Document

## Overview

Capacity is a Rust crate for reliably processing payment events/webhooks with three core guarantees:
1. **Durability**: Accepted events are never lost, even on abrupt process termination
2. **Idempotency**: Same event never generates duplicate side effects
3. **Backpressure**: Controlled concurrency with bounded memory under load

## Architecture

```
┌─────────────────────────────────────────────────────────────────┐
│                      EventProcessor                             │
│  ┌─────────────┐  ┌─────────────┐  ┌─────────────┐             │
│  │  Worker 0   │  │  Worker 1   │  │  Worker N   │  (bounded)  │
│  └──────┬──────┘  └──────┬──────┘  └──────┬──────┘             │
│         │                │                │                    │
│         └────────────────┼────────────────┘                    │
│                          ▼                                    │
│              ┌─────────────────────┐                          │
│              │  Persistence Layer  │                          │
│              │  (sled embedded DB) │                          │
│              │  ┌───────────────┐  │                          │
│              │  │ Events Tree   │  │                          │
│              │  │ Metadata Tree │  │                          │
│              │  │ Idempotency   │  │                          │
│              │  │ Dead Letters  │  │                          │
│              │  └───────────────┘  │                          │
│              └─────────────────────┘                          │
└─────────────────────────────────────────────────────────────────┘
```

## Core Components

### 1. Persistence Layer (sled)

**Choice**: Embedded key-value store with ACID transactions (sled)

**Rationale**:
- Zero-configuration, no external dependencies
- ACID transactions for atomic event+metadata+idempotency writes
- Crash-safe with WAL (write-ahead logging)
- Supports `compare_and_swap` for atomic idempotency key reservation
- Good performance for write-heavy workloads
- Pure Rust, no `unsafe`

**Schema**:
- `events` - Event payloads keyed by EventId (UUIDv7)
- `events_meta` - EventMetadata keyed by EventId
- `idempotency` - IdempotencyKey → EventId mapping
- `dead_letters` - Failed events for manual review
- `dead_letters_meta` - Metadata for dead letters

**Durability Guarantee**: 
- `sync_writes: true` forces fsync on every commit
- Events persisted to disk before processing begins
- Recovery scans `events_meta` for Pending/Processing states

### 2. Idempotency Model

**Mechanism**: Atomic compare-and-swap on idempotency key

```rust
// Pseudocode
match tree.compare_and_swap(key, None, Some(event_id)) {
    Ok(_) => // First time seeing this key - proceed
    Err(current) => // Key exists - return existing event_id
}
```

**Properties**:
- Linearizable: exactly-one reservation per key
- Survives process restarts (persisted)
- No distributed lock needed (single-writer per key)
- O(1) lookup

**Limitation**: 
- Single-node only (no distributed idempotency)
- Keys never expire (manual cleanup needed for long-running systems)

### 3. Event Lifecycle

```
Received → [persist] → Pending → [acquire semaphore] → Processing 
                                                            │
                                              ┌─────────────┴─────────────┐
                                              ▼                           ▼
                                         Success                      Failure
                                              │                           │
                                              ▼                           ▼
                                         Completed                  ┌──────────────┐
                                                                      │ can_retry? │
                                                                      └──────┬───────┘
                                                                         │       │
                                                                        Yes      No
                                                                         │       │
                                                                         ▼       ▼
                                                                  [retry]  DeadLettered
```

**States**:
- `Received` - In memory, not yet persisted
- `Pending` - Persisted, waiting for worker
- `Processing` - Worker actively handling
- `Completed` - Success, side effects applied
- `Failed` - Error, will retry (if attempts < max)
- `DeadLettered` - Max retries exceeded, moved to DLQ

### 4. Concurrency & Backpressure

**Model**: Bounded semaphore + bounded channel

```rust
Semaphore::new(max_concurrency)  // Limits parallel handlers
mpsc::channel(event_buffer_size) // Limits queued events
```

**Behavior under load**:
- `submit()` blocks/returns error when channel full
- Workers acquire semaphore before processing
- No unbounded memory growth
- Configurable limits

**Graceful Shutdown**:
1. Stop accepting new events
2. Wait for in-flight handlers (with timeout)
3. Flush persistence
4. Cancel remaining

### 5. Retry Strategy

**Exponential backoff with jitter**:
```
delay = min(initial * multiplier^attempt, max_delay) ± jitter
```

**Configuration**:
- `max_attempts`: Total tries before dead letter
- `initial_delay_ms`: First retry delay
- `max_delay_ms`: Cap on delay
- `backoff_multiplier`: Exponential factor
- `jitter_factor`: Randomization (0.0-1.0)

**Timeout Handling**:
- Handler wrapped in `tokio::time::timeout`
- Timeout treated as failure → retry
- Configurable per-processor

### 6. Recovery Manager

On startup, scans for:
1. **Pending events**: Never picked up → resubmit
2. **Stale processing**: Processing > 2× timeout → reset to pending → resubmit

**Invariant**: No event processed twice (idempotency key prevents it)

### 7. Extensibility - Handler Registration

```rust
// Define payload
struct MyEvent { ... }
impl EventPayload for MyEvent {
    fn event_type() -> &'static str { "my_event" }
}

// Implement handler
struct MyHandler;
#[async_trait]
impl EventHandler<MyEvent> for MyHandler {
    async fn handle(&self, event: &Event<MyEvent>) -> Result<()> { ... }
}

// Register
let mut registry = HandlerRegistry::new();
registry.register(Arc::new(MyHandler));
```

**Dynamic Dispatch**: `ErasedEventHandler` trait object for heterogeneous handlers

## Trade-offs

| Decision | Benefit | Cost |
|----------|---------|------|
| Embedded DB (sled) | No ops overhead, ACID, fast | Single-node only |
| UUIDv7 for EventId | Time-ordered, no coordination | 16 bytes vs 8 for int |
| Sync writes | Maximum durability | Latency (~1-5ms) |
| In-process workers | Simple, low latency | No horizontal scaling |
| Bounded channel | Predictable memory | Backpressure on callers |
| No event ordering | Max parallelism | Caller must handle ordering |
| Compare-and-swap idempotency | Lock-free, fast | Key space grows unbounded |

## Known Limitations

1. **Single-node only**: No built-in clustering/HA
2. **Idempotency keys never expire**: Long-running systems need cleanup job
3. **No event ordering guarantees**: Parallel processing by default
4. **Dead letter queue unbounded**: Configurable max but no auto-eviction
5. **No exactly-once semantics**: Idempotency gives at-least-once + deduplication
6. **Metrics require Prometheus**: No built-in dashboard
7. **Handler timeouts are best-effort**: Cooperative cancellation only

## Error Handling Philosophy

- No `unwrap()`/`expect()` in library code
- All fallible operations return `Result`
- Errors are typed (`ProcessingError`, `PersistenceError`)
- Errors contain context for debugging
- Dead letter queue captures unprocessable events

## Testing Strategy

1. **Unit tests**: Individual stores, serialization
2. **Integration tests**: Full processing flows
3. **Property tests**: Idempotency, concurrency, recovery invariants
4. **Chaos tests**: Simulated crashes, timeouts, failures

## Future Extensions

1. **Distributed idempotency**: Redis-backed store option
2. **Event ordering**: Partitioned processing by key
3. **Horizontal scaling**: Worker pools across nodes
4. **Schema registry**: Avro/Protobuf for payloads
5. **Admin API**: HTTP endpoints for monitoring/control
6. **Multi-tenancy**: Isolated namespaces