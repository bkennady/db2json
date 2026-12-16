use std::io::Write;

use anyhow::Context;
use async_trait::async_trait;

use super::{EventSink, SinkError};
use crate::event::{ChangeEvent, to_ndjson};

/// Writes NDJSON to standard output.
pub struct StdoutSink;

#[async_trait]
impl EventSink for StdoutSink {
    async fn send_batch(&mut self, events: &[ChangeEvent]) -> Result<(), SinkError> {
        let body = to_ndjson(events).context("serializing events")?;
        let mut out = std::io::stdout().lock();
        out.write_all(&body)
            .and_then(|()| out.flush())
            .context("writing to stdout")?;
        Ok(())
    }
}
