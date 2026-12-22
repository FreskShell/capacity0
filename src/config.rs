use serde::{Deserialize, Serialize};
use std::time::Duration;

/// Main configuration for the payment processor
#[derive(Debug, Clone, Serialize, Deserialize, Default)]
pub struct ProcessorConfig {
    /// Persistence configuration
    pub persistence: PersistenceConfig,

    /// Processing configuration
    pub processing: ProcessingConfig,

    /// Retry configuration
    pub retry: RetryConfig,

    /// Dead letter queue configuration
    pub dead_letter: DeadLetterConfig,

    /// Metrics configuration
    pub metrics: MetricsConfig,
}

/// Persistence layer configuration
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct PersistenceConfig {
    /// Path to the database directory
    pub path: String,

    /// Enable synchronous writes for maximum durability
    pub sync_writes: bool,

    /// Cache size in bytes
    pub cache_capacity: usize,
}

/// Processing configuration
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct ProcessingConfig {
    /// Maximum number of concurrent event processors
    pub max_concurrency: usize,

    /// Maximum time to wait for a handler to complete
    pub handler_timeout_ms: u64,

    /// Channel buffer size for incoming events
    pub event_buffer_size: usize,

    /// Graceful shutdown timeout
    pub shutdown_timeout_ms: u64,
}

/// Retry configuration
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct RetryConfig {
    /// Maximum number of retry attempts
    pub max_attempts: u32,

    /// Initial delay between retries
    pub initial_delay_ms: u64,

    /// Maximum delay between retries
    pub max_delay_ms: u64,

    /// Exponential backoff multiplier
    pub backoff_multiplier: f64,

    /// Jitter factor (0.0 to 1.0)
    pub jitter_factor: f64,
}

/// Dead letter queue configuration
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct DeadLetterConfig {
    /// Enable dead letter queue
    pub enabled: bool,

    /// Maximum size of dead letter queue
    pub max_size: usize,

    /// Path for dead letter storage (if different from main)
    pub path: Option<String>,
}

/// Metrics configuration
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct MetricsConfig {
    /// Enable Prometheus metrics
    pub enabled: bool,

    /// Metrics endpoint address
    pub address: String,

    /// Metrics endpoint port
    pub port: u16,
}



impl Default for PersistenceConfig {
    fn default() -> Self {
        Self {
            path: "./data/payment_processor".to_string(),
            sync_writes: true,
            cache_capacity: 1024 * 1024 * 64, // 64MB
        }
    }
}

impl Default for ProcessingConfig {
    fn default() -> Self {
        Self {
            max_concurrency: 10,
            handler_timeout_ms: 30_000, // 30 seconds
            event_buffer_size: 1000,
            shutdown_timeout_ms: 60_000, // 60 seconds
        }
    }
}

impl Default for RetryConfig {
    fn default() -> Self {
        Self {
            max_attempts: 5,
            initial_delay_ms: 1000,  // 1 second
            max_delay_ms: 60_000,    // 1 minute
            backoff_multiplier: 2.0,
            jitter_factor: 0.1,
        }
    }
}

impl Default for DeadLetterConfig {
    fn default() -> Self {
        Self {
            enabled: true,
            max_size: 10_000,
            path: None,
        }
    }
}

impl Default for MetricsConfig {
    fn default() -> Self {
        Self {
            enabled: true,
            address: "0.0.0.0".to_string(),
            port: 9090,
        }
    }
}

impl ProcessorConfig {
    /// Load configuration from file
    pub fn from_file(path: &str) -> Result<Self, config::ConfigError> {
        let builder = config::Config::builder()
            .add_source(config::File::with_name(path).required(false))
            .add_source(config::Environment::with_prefix("CAPACITY").separator("__"));

        builder.build()?.try_deserialize()
    }

    /// Get handler timeout as Duration
    pub fn handler_timeout(&self) -> Duration {
        Duration::from_millis(self.processing.handler_timeout_ms)
    }

    /// Get shutdown timeout as Duration
    pub fn shutdown_timeout(&self) -> Duration {
        Duration::from_millis(self.processing.shutdown_timeout_ms)
    }

    /// Calculate retry delay with exponential backoff and jitter
    pub fn retry_delay(&self, attempt: u32) -> Duration {
        let base_delay = self.retry.initial_delay_ms as f64
            * self.retry.backoff_multiplier.powi(attempt as i32);
        let delay = base_delay.min(self.retry.max_delay_ms as f64);

        // Add jitter
        let jitter = delay * self.retry.jitter_factor * (rand::random::<f64>() - 0.5) * 2.0;
        Duration::from_millis((delay + jitter).max(0.0) as u64)
    }
}