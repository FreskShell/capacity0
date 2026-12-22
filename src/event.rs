use crate::error::{ProcessingError, ProcessingResult};
use chrono::{DateTime, Utc};
use serde::{Deserialize, Serialize};
use std::collections::HashMap;
use uuid::Uuid;

/// Unique identifier for an event
pub type EventId = Uuid;

/// Unique identifier for idempotency key
pub type IdempotencyKey = String;

/// Current state of an event in the processing pipeline
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum EventState {
    /// Event received but not yet persisted
    Received,
    /// Event persisted and ready for processing
    Pending,
    /// Event currently being processed
    Processing,
    /// Event successfully processed
    Completed,
    /// Event processing failed, will be retried
    Failed,
    /// Event moved to dead letter queue
    DeadLettered,
}

/// Event metadata
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct EventMetadata {
    /// Unique event identifier
    pub id: EventId,

    /// Idempotency key for deduplication
    pub idempotency_key: IdempotencyKey,

    /// Event type identifier
    pub event_type: String,

    /// Current state of the event
    pub state: EventState,

    /// Number of processing attempts
    pub attempt: u32,

    /// Timestamp when event was received
    pub received_at: DateTime<Utc>,

    /// Timestamp when event was last updated
    pub updated_at: DateTime<Utc>,

    /// Timestamp when processing started
    pub processing_started_at: Option<DateTime<Utc>>,

    /// Timestamp when processing completed
    pub completed_at: Option<DateTime<Utc>>,

    /// Error message if processing failed
    pub last_error: Option<String>,

    /// Additional metadata as key-value pairs
    pub extra: HashMap<String, serde_json::Value>,
}

impl EventMetadata {
    /// Create new event metadata
    pub fn new(event_type: String, idempotency_key: IdempotencyKey) -> Self {
        let now = Utc::now();
        Self {
            id: Uuid::now_v7(),
            idempotency_key,
            event_type,
            state: EventState::Received,
            attempt: 0,
            received_at: now,
            updated_at: now,
            processing_started_at: None,
            completed_at: None,
            last_error: None,
            extra: HashMap::new(),
        }
    }

    /// Mark event as pending (persisted)
    pub fn mark_pending(&mut self) {
        self.state = EventState::Pending;
        self.updated_at = Utc::now();
    }

    /// Mark event as processing
    pub fn mark_processing(&mut self) {
        self.state = EventState::Processing;
        self.attempt += 1;
        self.processing_started_at = Some(Utc::now());
        self.updated_at = Utc::now();
    }

    /// Mark event as completed
    pub fn mark_completed(&mut self) {
        self.state = EventState::Completed;
        self.completed_at = Some(Utc::now());
        self.updated_at = Utc::now();
    }

    /// Mark event as failed
    pub fn mark_failed(&mut self, error: String) {
        self.state = EventState::Failed;
        self.last_error = Some(error);
        self.updated_at = Utc::now();
    }

    /// Mark event as dead lettered
    pub fn mark_dead_lettered(&mut self, error: String) {
        self.state = EventState::DeadLettered;
        self.last_error = Some(error);
        self.updated_at = Utc::now();
    }

    /// Check if event can be retried
    pub fn can_retry(&self, max_attempts: u32) -> bool {
        self.state == EventState::Failed && self.attempt < max_attempts
    }

    /// Check if event is in a terminal state
    pub fn is_terminal(&self) -> bool {
        matches!(
            self.state,
            EventState::Completed | EventState::DeadLettered
        )
    }
}

/// Generic event payload
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct Event<P> {
    /// Event metadata
    pub metadata: EventMetadata,

    /// Event payload
    pub payload: P,
}

impl<P> Event<P> {
    /// Create a new event
    pub fn new(event_type: String, idempotency_key: IdempotencyKey, payload: P) -> Self {
        Self {
            metadata: EventMetadata::new(event_type, idempotency_key),
            payload,
        }
    }

    /// Get event ID
    pub fn id(&self) -> EventId {
        self.metadata.id
    }

    /// Get idempotency key
    pub fn idempotency_key(&self) -> &IdempotencyKey {
        &self.metadata.idempotency_key
    }

    /// Get event type
    pub fn event_type(&self) -> &str {
        &self.metadata.event_type
    }

    /// Get current state
    pub fn state(&self) -> EventState {
        self.metadata.state
    }
}

/// Trait for event payloads
pub trait EventPayload: Send + Sync + Serialize + for<'de> Deserialize<'de> + 'static {
    /// Get the event type identifier
    fn event_type() -> &'static str;

    /// Validate the payload
    fn validate(&self) -> ProcessingResult<()> {
        Ok(())
    }
}

/// Trait for event handlers
#[async_trait::async_trait]
pub trait EventHandler<P: EventPayload>: Send + Sync {
    /// Handle the event
    async fn handle(&self, event: &Event<P>) -> ProcessingResult<()>;

    /// Get the event type this handler processes
    fn event_type(&self) -> &'static str {
        P::event_type()
    }

    /// Called before processing starts
    async fn on_start(&self, _event: &Event<P>) -> ProcessingResult<()> {
        Ok(())
    }

    /// Called after successful processing
    async fn on_success(&self, _event: &Event<P>) -> ProcessingResult<()> {
        Ok(())
    }

    /// Called when processing fails
    async fn on_failure(&self, _event: &Event<P>, _error: &ProcessingError) -> ProcessingResult<()> {
        Ok(())
    }
}

/// Result of event processing
#[derive(Debug)]
pub enum ProcessingOutcome {
    /// Event processed successfully
    Success,
    /// Event processing failed, will be retried
    Retry(ProcessingError),
    /// Event moved to dead letter queue
    DeadLetter(ProcessingError),
}

impl From<ProcessingResult<()>> for ProcessingOutcome {
    fn from(result: ProcessingResult<()>) -> Self {
        match result {
            Ok(()) => ProcessingOutcome::Success,
            Err(e) => ProcessingOutcome::Retry(e),
        }
    }
}