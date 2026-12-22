use crate::config::MetricsConfig;
use metrics_exporter_prometheus::PrometheusBuilder;
use std::net::SocketAddr;
use tracing::info;

/// Initialize metrics
pub fn init_metrics(config: &MetricsConfig) -> Result<(), Box<dyn std::error::Error>> {
    if !config.enabled {
        return Ok(());
    }

    let addr: SocketAddr = format!("{}:{}", config.address, config.port).parse()?;
    
    PrometheusBuilder::new()
        .with_http_listener(addr)
        .install()?;

    info!("Metrics server started on {}", addr);
    Ok(())
}

/// Metric names
pub mod names {
    pub const EVENTS_RECEIVED: &str = "capacity_events_received_total";
    pub const EVENTS_PROCESSED: &str = "capacity_events_processed_total";
    pub const EVENTS_FAILED: &str = "capacity_events_failed_total";
    pub const EVENTS_DEAD_LETTERED: &str = "capacity_events_dead_lettered_total";
    pub const EVENTS_RETRIED: &str = "capacity_events_retried_total";
    pub const PROCESSING_DURATION: &str = "capacity_processing_duration_seconds";
    pub const QUEUE_DEPTH: &str = "capacity_queue_depth";
    pub const ACTIVE_WORKERS: &str = "capacity_active_workers";
    pub const IDEMPOTENCY_HITS: &str = "capacity_idempotency_hits_total";
    pub const RECOVERY_EVENTS: &str = "capacity_recovery_events_total";
}

/// Record event received
pub fn record_event_received(_event_type: &str) {
    metrics::increment_counter!("capacity_events_received_total");
}

/// Record event processed successfully
pub fn record_event_processed(_event_type: &str, duration_ms: f64) {
    metrics::increment_counter!("capacity_events_processed_total");
    metrics::histogram!("capacity_processing_duration_seconds", duration_ms / 1000.0);
}

/// Record event failed
pub fn record_event_failed(_event_type: &str, _error_type: &str) {
    metrics::increment_counter!("capacity_events_failed_total");
}

/// Record event dead lettered
pub fn record_event_dead_lettered(_event_type: &str) {
    metrics::increment_counter!("capacity_events_dead_lettered_total");
}

/// Record event retried
pub fn record_event_retried(_event_type: &str, _attempt: u32) {
    metrics::increment_counter!("capacity_events_retried_total");
}

/// Record idempotency hit (duplicate event)
pub fn record_idempotency_hit(_event_type: &str) {
    metrics::increment_counter!("capacity_idempotency_hits_total");
}

/// Record recovery events
pub fn record_recovery_events(count: usize, _recovery_type: &str) {
    for _ in 0..count {
        metrics::increment_counter!("capacity_recovery_events_total");
    }
}

/// Update queue depth gauge
pub fn set_queue_depth(depth: usize) {
    metrics::gauge!("capacity_queue_depth", depth as f64);
}

/// Update active workers gauge
pub fn set_active_workers(count: usize) {
    metrics::gauge!("capacity_active_workers", count as f64);
}