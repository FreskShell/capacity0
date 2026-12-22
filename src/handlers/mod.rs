use crate::error::{ProcessingError, ProcessingResult};
use crate::event::{Event, EventHandler, EventPayload};
use async_trait::async_trait;
use std::collections::HashMap;
use std::sync::Arc;

/// Registry for event handlers - allows dynamic registration of handlers
pub struct HandlerRegistry {
    handlers: HashMap<String, Arc<dyn ErasedEventHandler>>,
}

impl HandlerRegistry {
    /// Create a new handler registry
    pub fn new() -> Self {
        Self {
            handlers: HashMap::new(),
        }
    }

    /// Register a handler for an event type
    pub fn register<P: EventPayload + 'static>(&mut self, handler: Arc<dyn EventHandler<P>>) {
        let event_type = P::event_type().to_string();
        self.handlers.insert(event_type, Arc::new(ErasedHandler::new(handler)));
    }

    /// Get a handler for an event type
    pub fn get(&self, event_type: &str) -> Option<&Arc<dyn ErasedEventHandler>> {
        self.handlers.get(event_type)
    }

    /// Check if a handler is registered for an event type
    pub fn has_handler(&self, event_type: &str) -> bool {
        self.handlers.contains_key(event_type)
    }
}

impl Default for HandlerRegistry {
    fn default() -> Self {
        Self::new()
    }
}

/// Type-erased event handler for dynamic dispatch
#[async_trait]
pub trait ErasedEventHandler: Send + Sync {
    async fn handle_erased(&self, event: &Event<serde_json::Value>) -> ProcessingResult<()>;
    fn event_type(&self) -> &str;
}

/// Wrapper to erase the type of a handler
struct ErasedHandler<P: EventPayload> {
    handler: Arc<dyn EventHandler<P>>,
}

impl<P: EventPayload> ErasedHandler<P> {
    fn new(handler: Arc<dyn EventHandler<P>>) -> Self {
        Self { handler }
    }
}

#[async_trait]
impl<P: EventPayload> ErasedEventHandler for ErasedHandler<P> {
    async fn handle_erased(&self, event: &Event<serde_json::Value>) -> ProcessingResult<()> {
        // Deserialize payload
        let payload: P = serde_json::from_value(event.payload.clone())?;
        
        // Create typed event
        let typed_event = Event {
            metadata: event.metadata.clone(),
            payload,
        };

        // Call the handler
        self.handler.handle(&typed_event).await
    }

    fn event_type(&self) -> &str {
        self.handler.event_type()
    }
}

/// Example payment event payload
#[derive(Debug, Clone, serde::Serialize, serde::Deserialize)]
pub struct PaymentEvent {
    pub payment_id: String,
    pub amount: i64, // in cents
    pub currency: String,
    pub customer_id: String,
    pub payment_method: String,
    pub metadata: HashMap<String, serde_json::Value>,
}

impl EventPayload for PaymentEvent {
    fn event_type() -> &'static str {
        "payment_received"
    }

    fn validate(&self) -> ProcessingResult<()> {
        if self.amount <= 0 {
            return Err(ProcessingError::InvalidEventData(
                "Amount must be positive".to_string(),
            ));
        }
        if self.currency.len() != 3 {
            return Err(ProcessingError::InvalidEventData(
                "Currency must be 3-letter ISO code".to_string(),
            ));
        }
        Ok(())
    }
}

/// Example refund event payload
#[derive(Debug, Clone, serde::Serialize, serde::Deserialize)]
pub struct RefundEvent {
    pub refund_id: String,
    pub original_payment_id: String,
    pub amount: i64, // in cents
    pub reason: String,
    pub metadata: HashMap<String, serde_json::Value>,
}

impl EventPayload for RefundEvent {
    fn event_type() -> &'static str {
        "refund_requested"
    }

    fn validate(&self) -> ProcessingResult<()> {
        if self.amount <= 0 {
            return Err(ProcessingError::InvalidEventData(
                "Refund amount must be positive".to_string(),
            ));
        }
        Ok(())
    }
}

/// Example handler for payment events
pub struct PaymentEventHandler {
    // In a real implementation, this would contain dependencies like
    // database connections, external service clients, etc.
    pub processor_name: String,
}

#[async_trait]
impl EventHandler<PaymentEvent> for PaymentEventHandler {
    async fn handle(&self, event: &Event<PaymentEvent>) -> ProcessingResult<()> {
        // Validate payload
        event.payload.validate()?;

        tracing::info!(
            "Processing payment {} for customer {} amount {} {}",
            event.payload.payment_id,
            event.payload.customer_id,
            event.payload.amount,
            event.payload.currency
        );

        // Simulate payment processing
        tokio::time::sleep(tokio::time::Duration::from_millis(100)).await;

        // In a real implementation, this would:
        // 1. Call payment gateway
        // 2. Update database
        // 3. Send confirmation
        // 4. Emit events for downstream systems

        tracing::info!("Payment {} processed successfully", event.payload.payment_id);
        Ok(())
    }
}

/// Example handler for refund events
pub struct RefundEventHandler {
    pub processor_name: String,
}

#[async_trait]
impl EventHandler<RefundEvent> for RefundEventHandler {
    async fn handle(&self, event: &Event<RefundEvent>) -> ProcessingResult<()> {
        event.payload.validate()?;

        tracing::info!(
            "Processing refund {} for payment {} amount {}",
            event.payload.refund_id,
            event.payload.original_payment_id,
            event.payload.amount
        );

        // Simulate refund processing
        tokio::time::sleep(tokio::time::Duration::from_millis(150)).await;

        tracing::info!("Refund {} processed successfully", event.payload.refund_id);
        Ok(())
    }
}

/// Failing handler for testing retries and dead letters
pub struct FailingHandler<P: EventPayload> {
    pub fail_count: std::sync::atomic::AtomicU32,
    pub max_failures: u32,
    pub _phantom: std::marker::PhantomData<P>,
}

impl<P: EventPayload> FailingHandler<P> {
    pub fn new(max_failures: u32) -> Self {
        Self {
            fail_count: std::sync::atomic::AtomicU32::new(0),
            max_failures,
            _phantom: std::marker::PhantomData,
        }
    }
}

#[async_trait]
impl<P: EventPayload> EventHandler<P> for FailingHandler<P> {
    async fn handle(&self, _event: &Event<P>) -> ProcessingResult<()> {
        let current = self.fail_count.fetch_add(1, std::sync::atomic::Ordering::SeqCst);
        
        if current < self.max_failures {
            return Err(ProcessingError::Handler(format!(
                "Simulated failure {}/{}",
                current + 1,
                self.max_failures
            )));
        }

        Ok(())
    }
}