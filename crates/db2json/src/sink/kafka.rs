use std::time::Duration;

use anyhow::{Context, anyhow};
use async_trait::async_trait;
use futures_util::future::try_join_all;
use rdkafka::ClientContext;
use rdkafka::config::{ClientConfig, RDKafkaLogLevel};
use rdkafka::error::{KafkaError, RDKafkaErrorCode};
use rdkafka::producer::future_producer::DeliveryFuture;
use rdkafka::producer::{FutureProducer, FutureRecord};

use super::http::deadline;
use super::{EventSink, KafkaConfig, Shutdown, SinkError};
use crate::debezium::{Converter, Message};
use crate::event::Change;

/// One partition keeps a table's changes in commit order, also those without a key to
/// order them by: a `TRUNCATE`, or any change to a table without a primary key.
const PARTITION: i32 = 0;
/// How long to wait when the producer's own queue is full.
const QUEUE_FULL_PAUSE: Duration = Duration::from_millis(50);

/// Settings the delivery guarantee rests on, under each of their names. An idempotent
/// producer checks the rest itself.
const FIXED: &[&str] = &[
    "bootstrap.servers",
    "metadata.broker.list",
    "enable.idempotence",
    "acks",
    "request.required.acks",
    "message.timeout.ms",
    "delivery.timeout.ms",
    "transactional.id",
];

/// Passes librdkafka's messages to the log.
struct Log;

impl ClientContext for Log {
    fn log(&self, level: RDKafkaLogLevel, facility: &str, message: &str) {
        use RDKafkaLogLevel::*;
        match level {
            Emerg | Alert | Critical | Error | Warning => {
                tracing::warn!(facility, "kafka: {message}");
            }
            Notice | Info | Debug => tracing::debug!(facility, "kafka: {message}"),
        }
    }

    fn error(&self, error: KafkaError, reason: &str) {
        tracing::warn!(%error, "kafka: {reason}");
    }
}

/// Sends each batch to Kafka in Debezium's format, and accepts it when Kafka has
/// confirmed every message.
pub struct KafkaSink {
    producer: FutureProducer<Log>,
    converter: Converter,
    shutdown: Shutdown,
}

impl KafkaSink {
    pub fn new(config: KafkaConfig, shutdown: Shutdown) -> anyhow::Result<Self> {
        let converter = Converter::new(&config.topic_prefix).context("SINK_KAFKA_TOPIC_PREFIX")?;
        let mut client = ClientConfig::new();
        client.set("client.id", "db2json");
        for (name, value) in &config.properties {
            if FIXED.contains(&name.as_str()) {
                return Err(anyhow!(
                    "SINK_KAFKA_PROPERTIES_FILE must not set {name}: db2json does"
                ));
            }
            client.set(name, &value.0);
        }
        client
            .set("bootstrap.servers", &config.brokers)
            // Retries neither repeat nor reorder messages.
            .set("enable.idempotence", "true")
            .set("acks", "all")
            // Never give up on a broker that is away.
            .set("message.timeout.ms", "0");
        let producer = client.create_with_context(Log).map_err(|e| match e {
            // Its own text includes the value, which may be a password.
            KafkaError::ClientConfig(_, _, name, _) => {
                anyhow!("the Kafka client does not know the setting {name:?}, or refuses its value")
            }
            other => anyhow::Error::new(other).context("starting the Kafka client"),
        })?;
        Ok(Self {
            producer,
            converter,
            shutdown,
        })
    }

    /// Queues one message. Waits only if the queue is full.
    async fn enqueue(producer: &FutureProducer<Log>, message: Message) -> anyhow::Result<Queued> {
        let text = |json: Option<serde_json::Value>| json.map(|v| v.to_string());
        let (topic, key, value) = (message.topic, text(message.key), text(message.value));
        loop {
            let mut record = FutureRecord::to(&topic).partition(PARTITION);
            record.key = key.as_ref();
            record.payload = value.as_ref();
            match producer.send_result(record) {
                Ok(delivery) => return Ok(Queued { topic, delivery }),
                Err((KafkaError::MessageProduction(RDKafkaErrorCode::QueueFull), _)) => {
                    tokio::time::sleep(QUEUE_FULL_PAUSE).await;
                }
                Err((error, _)) => return Err(rejected(&topic, error)),
            }
        }
    }

    async fn deliver(producer: &FutureProducer<Log>, messages: Vec<Message>) -> anyhow::Result<()> {
        let mut queued = Vec::with_capacity(messages.len());
        for message in messages {
            queued.push(Self::enqueue(producer, message).await?);
        }
        try_join_all(queued.into_iter().map(Queued::confirmed)).await?;
        Ok(())
    }
}

struct Queued {
    topic: String,
    delivery: DeliveryFuture,
}

impl Queued {
    async fn confirmed(self) -> anyhow::Result<()> {
        match self.delivery.await {
            Ok(Ok(_)) => Ok(()),
            Ok(Err((error, _))) => Err(rejected(&self.topic, error)),
            Err(_) => Err(anyhow!(
                "the Kafka client stopped before confirming a message"
            )),
        }
    }
}

fn rejected(topic: &str, error: KafkaError) -> anyhow::Error {
    let advice = match error.rdkafka_error_code() {
        Some(RDKafkaErrorCode::MessageSizeTooLarge) => {
            "; raise message.max.bytes in SINK_KAFKA_PROPERTIES_FILE and max.message.bytes on \
             the topic"
        }
        Some(
            RDKafkaErrorCode::UnknownTopic
            | RDKafkaErrorCode::UnknownTopicOrPartition
            | RDKafkaErrorCode::UnknownPartition,
        ) => "; create the topic, or let the broker create topics",
        _ => "",
    };
    anyhow::Error::new(error).context(format!(
        "Kafka did not accept a message for {topic}{advice}"
    ))
}

#[async_trait]
impl EventSink for KafkaSink {
    async fn send_batch(&mut self, changes: &[Change]) -> Result<(), SinkError> {
        let now = std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .context("reading the clock")?;
        let now = i64::try_from(now.as_millis()).context("reading the clock")?;
        let mut messages = Vec::with_capacity(changes.len());
        for change in changes {
            messages.extend(self.converter.convert(change, now)?);
        }
        tokio::select! {
            biased;
            () = deadline(self.shutdown.clone()) => Err(SinkError::Interrupted),
            result = Self::deliver(&self.producer, messages) => Ok(result?),
        }
    }
}

#[cfg(test)]
mod tests {
    use std::time::Instant;

    use tokio::sync::watch;

    use super::*;
    use crate::config::Secret;
    use crate::debezium::Message;

    fn config(properties: &[(&str, &str)]) -> KafkaConfig {
        KafkaConfig {
            // Nothing listens there.
            brokers: "127.0.0.1:1".into(),
            topic_prefix: "p".into(),
            properties: properties
                .iter()
                .map(|(k, v)| (k.to_string(), Secret(v.to_string())))
                .collect(),
        }
    }

    fn refusal(properties: &[(&str, &str)]) -> String {
        let (_tx, rx) = watch::channel(None);
        match KafkaSink::new(config(properties), rx) {
            Ok(_) => panic!("accepted"),
            Err(e) => format!("{e:#}"),
        }
    }

    #[test]
    fn settings_that_would_weaken_delivery_are_refused() {
        for name in FIXED {
            assert!(refusal(&[(name, "0")]).contains(name));
        }
        // Left to librdkafka, which refuses them for an idempotent producer.
        refusal(&[("max.in.flight.requests.per.connection", "100")]);
        refusal(&[("retries", "0")]);
    }

    #[test]
    fn a_refused_setting_is_named_without_its_value() {
        for name in ["security.protocol", "no.such.setting"] {
            let error = refusal(&[(name, "hunter2")]);
            assert!(
                error.contains(name) && !error.contains("hunter2"),
                "{error}"
            );
        }
    }

    #[tokio::test]
    async fn an_unreachable_broker_is_waited_for_until_shutdown() {
        let (tx, rx) = watch::channel(None);
        let sink = KafkaSink::new(config(&[]), rx).unwrap();
        let message = Message {
            topic: "t".into(),
            key: None,
            value: None,
        };
        let began = Instant::now();
        let wait = Duration::from_millis(500);
        tx.send(Some(tokio::time::Instant::now() + wait)).unwrap();
        tokio::select! {
            () = deadline(sink.shutdown.clone()) => {}
            result = KafkaSink::deliver(&sink.producer, vec![message]) => panic!("{result:?}"),
        }
        assert!(began.elapsed() >= wait);
    }
}
