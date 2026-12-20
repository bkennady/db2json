//! Where events go.

mod http;
#[cfg(feature = "kafka")]
mod kafka;
mod stdout;

pub use http::{HttpConfig, HttpSink, Shutdown};
#[cfg(feature = "kafka")]
pub use kafka::KafkaSink;
pub use stdout::StdoutSink;

use async_trait::async_trait;

use crate::config::Secret;
use crate::event::Change;

pub struct KafkaConfig {
    /// `HOST:PORT`, comma separated.
    pub brokers: String,
    pub topic_prefix: String,
    /// More settings for librdkafka.
    pub properties: Vec<(String, Secret)>,
}

#[derive(Debug, thiserror::Error)]
pub enum SinkError {
    /// Shutdown was requested before the batch was accepted.
    #[error("shutting down with undelivered events")]
    Interrupted,
    #[error(transparent)]
    Failed(#[from] anyhow::Error),
}

#[async_trait]
pub trait EventSink: Send {
    /// Delivers a batch, in order. `Ok` means the receiver has taken
    /// responsibility for every event: the checkpoint advances on the strength
    /// of it. Implementations retry transient failures themselves.
    async fn send_batch(&mut self, events: &[Change]) -> Result<(), SinkError>;
}
