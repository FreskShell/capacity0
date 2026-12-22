use crate::config::ProcessorConfig;
use crate::error::{ProcessingError, ProcessingResult};
use crate::event::{Event, EventHandler, IdempotencyKey, ProcessingOutcome};
use crate::persistence::Persistence;
use std::sync::Arc;
use tokio::sync::{mpsc, Mutex, Semaphore};
use tokio::time::timeout;
use tokio_util::sync::CancellationToken;
use tracing::{debug, error, info, warn};

/// Worker that processes events
pub struct Worker<P: crate::event::EventPayload> {
    worker_id: usize,
    config: ProcessorConfig,
    persistence: Arc<Persistence>,
    handler: Arc<dyn EventHandler<P>>,
    command_rx: Arc<Mutex<mpsc::Receiver<super::ProcessorCommand<P>>>>,
    /// Semaphore for backpressure control (held but not directly used - limits worker count)
    #[allow(dead_code)]
    semaphore: Arc<Semaphore>,
    shutdown_token: CancellationToken,
}

impl<P: crate::event::EventPayload + 'static> Worker<P> {
    /// Create a new worker
    pub fn new(
        worker_id: usize,
        config: ProcessorConfig,
        persistence: Arc<Persistence>,
        handler: Arc<dyn EventHandler<P>>,
        command_rx: Arc<Mutex<mpsc::Receiver<super::ProcessorCommand<P>>>>,
        semaphore: Arc<Semaphore>,
        shutdown_token: CancellationToken,
    ) -> Self {
        Self {
            worker_id,
            config,
            persistence,
            handler,
            command_rx,
            semaphore,
            shutdown_token,
        }
    }

    /// Run the worker loop
    pub async fn run(self) {
        info!("Worker {} started", self.worker_id);

        loop {
            tokio::select! {
                // Handle shutdown signal
                _ = self.shutdown_token.cancelled() => {
                    info!("Worker {} received shutdown signal", self.worker_id);
                    break;
                }

                // Process commands
                cmd = self.next_command() => {
                    match cmd {
                        Some(super::ProcessorCommand::Submit { event, response }) => {
                            let result = self.process_event(event).await;
                            let _ = response.send(result);
                        }
                        Some(super::ProcessorCommand::Shutdown) => {
                            info!("Worker {} received shutdown command", self.worker_id);
                            break;
                        }
                        None => {
                            info!("Worker {} channel closed", self.worker_id);
                            break;
                        }
                    }
                }
            }
        }

        info!("Worker {} stopped", self.worker_id);
    }

    /// Get the next command from the shared receiver
    async fn next_command(&self) -> Option<super::ProcessorCommand<P>> {
        let mut rx = self.command_rx.lock().await;
        rx.recv().await
    }

    /// Process a single event with retries and timeout
    async fn process_event(&self, mut event: Event<P>) -> ProcessingResult<crate::event::EventId> {
        let event_id = event.id();
        let idempotency_key = event.idempotency_key().clone();

        debug!("Worker {} processing event {}", self.worker_id, event_id);

        // Step 1: Reserve idempotency key (atomic check-and-set)
        let reserved_id = self.reserve_idempotency(&idempotency_key, event_id).await?;
        
        // If another event already reserved this key, return the existing event ID
        if reserved_id != event_id {
            debug!("Idempotency key {} already reserved for event {}", idempotency_key, reserved_id);
            return Ok(reserved_id);
        }

        // Step 2: Persist event as pending (durability)
        event.metadata.mark_pending();
        self.persistence.events().insert(&event)?;

        // Step 3: Process with retries
        let outcome = self.process_with_retries(&mut event).await;

        // Step 4: Handle outcome
        match outcome {
            ProcessingOutcome::Success => {
                event.metadata.mark_completed();
                self.persistence.events().update_metadata(&event.metadata)?;
                self.handler.on_success(&event).await?;
                debug!("Worker {} completed event {}", self.worker_id, event_id);
            }
            ProcessingOutcome::Retry(err) => {
                event.metadata.mark_failed(err.to_string());
                self.persistence.events().update_metadata(&event.metadata)?;
                self.handler.on_failure(&event, &err).await?;
                
                // Check if we should move to dead letter
                if !event.metadata.can_retry(self.config.retry.max_attempts) {
                    self.move_to_dead_letter(&event, &err).await?;
                }
            }
            ProcessingOutcome::DeadLetter(err) => {
                event.metadata.mark_dead_lettered(err.to_string());
                self.persistence.events().update_metadata(&event.metadata)?;
                self.move_to_dead_letter(&event, &err).await?;
            }
        }

        // Flush to ensure durability
        self.persistence.flush()?;

        Ok(event_id)
    }

    /// Reserve idempotency key atomically
    async fn reserve_idempotency(
        &self,
        idempotency_key: &IdempotencyKey,
        event_id: crate::event::EventId,
    ) -> ProcessingResult<crate::event::EventId> {
        match self.persistence.idempotency().try_reserve(idempotency_key, event_id) {
            Ok(reserved_id) => Ok(reserved_id),
            Err(e) => {
                // Check if it's an "already exists" error
                let err_str = e.to_string();
                if err_str.contains("already exists") {
                    // Extract the existing event ID from the error
                    // Error format: "Persistence(Database(\"Idempotency key already exists: <uuid>\"))"
                    // We need to extract the UUID part
                    let existing_id_str = err_str
                        .split("already exists: ")
                        .nth(1)
                        .unwrap_or("")
                        .trim_end_matches(['"', ')', '\\']);
                    
                    if let Ok(existing_id) = uuid::Uuid::parse_str(existing_id_str) {
                        return Ok(existing_id);
                    }
                }
                Err(ProcessingError::Persistence(e))
            }
        }
    }

    /// Process event with retry logic
    async fn process_with_retries(&self, event: &mut Event<P>) -> ProcessingOutcome {
        let max_attempts = self.config.retry.max_attempts;
        let handler_timeout = self.config.handler_timeout();

        loop {
            // Check if we can retry
            if event.metadata.attempt >= max_attempts {
                return ProcessingOutcome::DeadLetter(ProcessingError::MaxRetriesExceeded(max_attempts));
            }

            // Mark as processing
            event.metadata.mark_processing();
            if let Err(e) = self.persistence.events().update_metadata(&event.metadata) {
                error!("Failed to update metadata: {}", e);
                return ProcessingOutcome::Retry(ProcessingError::Persistence(e));
            }

            // Call handler with timeout
            let handler_future = self.handler.handle(event);
            let result = timeout(handler_timeout, handler_future).await;

            match result {
                Ok(Ok(())) => {
                    // Success
                    self.handler.on_success(event).await.ok();
                    return ProcessingOutcome::Success;
                }
                Ok(Err(e)) => {
                    // Handler returned error
                    self.handler.on_failure(event, &e).await.ok();
                    
                    event.metadata.mark_failed(e.to_string());
                    self.persistence.events().update_metadata(&event.metadata).ok();

                    if event.metadata.can_retry(max_attempts) {
                        // Wait before retry
                        let delay = self.config.retry_delay(event.metadata.attempt);
                        debug!("Retrying event {} in {:?} (attempt {}/{})", 
                            event.id(), delay, event.metadata.attempt, max_attempts);
                        tokio::time::sleep(delay).await;
                        continue;
                    } else {
                        return ProcessingOutcome::DeadLetter(e);
                    }
                }
                Err(_) => {
                    // Timeout
                    let timeout_err = ProcessingError::Timeout(self.config.processing.handler_timeout_ms);
                    self.handler.on_failure(event, &timeout_err).await.ok();
                    
                    event.metadata.mark_failed(timeout_err.to_string());
                    self.persistence.events().update_metadata(&event.metadata).ok();

                    if event.metadata.can_retry(max_attempts) {
                        let delay = self.config.retry_delay(event.metadata.attempt);
                        debug!("Retrying event {} after timeout in {:?} (attempt {}/{})", 
                            event.id(), delay, event.metadata.attempt, max_attempts);
                        tokio::time::sleep(delay).await;
                        continue;
                    } else {
                        return ProcessingOutcome::DeadLetter(timeout_err);
                    }
                }
            }
        }
    }

    /// Move event to dead letter queue
    async fn move_to_dead_letter(&self, event: &Event<P>, error: &ProcessingError) -> ProcessingResult<()> {
        warn!("Moving event {} to dead letter: {}", event.id(), error);
        
        self.persistence.dead_letters().add(event, &error.to_string())?;
        
        Ok(())
    }
}