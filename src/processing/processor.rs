use crate::config::ProcessorConfig;
use crate::error::{ProcessingError, ProcessingResult};
use crate::event::{Event, EventHandler, EventId};
use crate::persistence::Persistence;
use crate::processing::worker::Worker;
use std::sync::Arc;
use tokio::sync::{mpsc, oneshot, Semaphore, Mutex};
use tokio_util::sync::CancellationToken;
use tracing::{info, warn};

/// Command sent to the processor
#[derive(Debug)]
pub enum ProcessorCommand<P: crate::event::EventPayload> {
    /// Submit a new event for processing
    Submit {
        event: Event<P>,
        response: oneshot::Sender<ProcessingResult<EventId>>,
    },
    /// Shutdown signal
    Shutdown,
}

/// Event processor with durability, idempotency, and backpressure control
pub struct EventProcessor<P: crate::event::EventPayload> {
    config: ProcessorConfig,
    persistence: Arc<Persistence>,
    handler: Arc<dyn EventHandler<P>>,
    command_tx: mpsc::Sender<ProcessorCommand<P>>,
    shutdown_token: CancellationToken,
    worker_handles: Vec<tokio::task::JoinHandle<()>>,
    semaphore: Arc<Semaphore>,
}

impl<P: crate::event::EventPayload + 'static> EventProcessor<P> {
    /// Create a new event processor (internal)
    fn new(
        config: ProcessorConfig,
        persistence: Arc<Persistence>,
        handler: Arc<dyn EventHandler<P>>,
        command_tx: mpsc::Sender<ProcessorCommand<P>>,
        command_rx: mpsc::Receiver<ProcessorCommand<P>>,
        shutdown_token: CancellationToken,
        semaphore: Arc<Semaphore>,
    ) -> Self {
        let mut processor = Self {
            config,
            persistence,
            handler,
            command_tx,
            shutdown_token,
            worker_handles: Vec::new(),
            semaphore,
        };
        
        // Start workers
        processor.start_workers(command_rx);
        processor
    }

    /// Start worker tasks
    fn start_workers(&mut self, command_rx: mpsc::Receiver<ProcessorCommand<P>>) {
        let num_workers = self.config.processing.max_concurrency;
        let shared_rx = Arc::new(Mutex::new(command_rx));
        
        for worker_id in 0..num_workers {
            let worker = Worker::new(
                worker_id,
                self.config.clone(),
                self.persistence.clone(),
                self.handler.clone(),
                shared_rx.clone(),
                self.semaphore.clone(),
                self.shutdown_token.clone(),
            );
            
            let handle = tokio::spawn(async move {
                worker.run().await;
            });
            
            self.worker_handles.push(handle);
        }

        info!("Started {} worker(s)", num_workers);
    }

    /// Submit an event for processing
    pub async fn submit(&self, event: Event<P>) -> ProcessingResult<EventId> {
        let (response_tx, response_rx) = oneshot::channel();
        
        let cmd = ProcessorCommand::Submit { event, response: response_tx };
        
        self.command_tx.send(cmd).await
            .map_err(|_| ProcessingError::ShutdownInProgress)?;
        
        response_rx.await
            .map_err(|_| ProcessingError::ShutdownInProgress)?
    }

    /// Graceful shutdown
    pub async fn shutdown(mut self) -> ProcessingResult<()> {
        info!("Initiating graceful shutdown...");
        
        // Send shutdown signal to all workers
        for _ in 0..self.worker_handles.len() {
            let _ = self.command_tx.send(ProcessorCommand::Shutdown).await;
        }
        
        // Cancel any remaining work
        self.shutdown_token.cancel();
        
        // Wait for workers to finish with timeout
        let shutdown_timeout = self.config.shutdown_timeout();
        let shutdown_future = async {
            for handle in self.worker_handles.drain(..) {
                let _ = handle.await;
            }
        };
        
        match tokio::time::timeout(shutdown_timeout, shutdown_future).await {
            Ok(_) => info!("All workers shut down gracefully"),
            Err(_) => warn!("Shutdown timeout exceeded, some workers may not have finished"),
        }
        
        // Final flush
        self.persistence.flush_async().await?;
        
        info!("Shutdown complete");
        Ok(())
    }
}

/// Builder for EventProcessor
pub struct EventProcessorBuilder<P: crate::event::EventPayload> {
    config: ProcessorConfig,
    persistence: Option<Arc<Persistence>>,
    handler: Option<Arc<dyn EventHandler<P>>>,
}

impl<P: crate::event::EventPayload + 'static> EventProcessorBuilder<P> {
    /// Create a new builder
    pub fn new(config: ProcessorConfig) -> Self {
        Self {
            config,
            persistence: None,
            handler: None,
        }
    }

    /// Set the persistence layer
    pub fn persistence(mut self, persistence: Arc<Persistence>) -> Self {
        self.persistence = Some(persistence);
        self
    }

    /// Set the event handler
    pub fn handler(mut self, handler: Arc<dyn EventHandler<P>>) -> Self {
        self.handler = Some(handler);
        self
    }

    /// Build and start the processor
    pub fn build(self) -> ProcessingResult<EventProcessor<P>> {
        let persistence = self.persistence.ok_or_else(|| 
            ProcessingError::Configuration("Persistence not set".to_string()))?;
        let handler = self.handler.ok_or_else(|| 
            ProcessingError::Configuration("Handler not set".to_string()))?;

        let (command_tx, command_rx) = mpsc::channel(self.config.processing.event_buffer_size);
        let semaphore = Arc::new(Semaphore::new(self.config.processing.max_concurrency));
        let shutdown_token = CancellationToken::new();

        let processor = EventProcessor::new(
            self.config,
            persistence,
            handler,
            command_tx,
            command_rx,
            shutdown_token,
            semaphore,
        );
        Ok(processor)
    }
}

impl<P: crate::event::EventPayload + 'static> EventProcessor<P> {
    /// Create a builder for the processor
    pub fn builder(config: ProcessorConfig) -> EventProcessorBuilder<P> {
        EventProcessorBuilder::new(config)
    }
}