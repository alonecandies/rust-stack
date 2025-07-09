use rdkafka::producer::{FutureProducer, FutureRecord};
use rdkafka::consumer::{StreamConsumer, Consumer};
use rdkafka::ClientConfig;
use rdkafka::Message; // Import for payload_view
use crate::application::MessageQueue;
use futures_util::StreamExt;
use async_trait::async_trait;
use std::time::Duration;

pub fn create_kafka_producer(brokers: &str) -> FutureProducer {
    ClientConfig::new()
        .set("bootstrap.servers", brokers)
        .create()
        .expect("Producer creation error")
}

pub fn create_kafka_consumer(brokers: &str, group_id: &str) -> StreamConsumer {
    ClientConfig::new()
        .set("bootstrap.servers", brokers)
        .set("group.id", group_id)
        .set("auto.offset.reset", "earliest")
        .create()
        .expect("Consumer creation error")
}

pub struct KafkaMessageQueue {
    pub producer: FutureProducer,
    pub consumer: StreamConsumer,
}

impl KafkaMessageQueue {
    pub fn new(producer: FutureProducer, consumer: StreamConsumer) -> Self {
        Self { producer, consumer }
    }
}

#[async_trait]
impl MessageQueue for KafkaMessageQueue {
    async fn produce(&self, topic: &str, payload: &str) -> Result<(), String> {
        self.producer
            .send(FutureRecord::to(topic).payload(payload).key(&()), Duration::from_secs(5))
            .await
            .map_err(|(e, _)| e.to_string())?;
        Ok(())
    }
    async fn consume(&self, topic: &str) -> Result<Vec<String>, String> {
        self.consumer.subscribe(&[topic]).map_err(|e| e.to_string())?;
        let mut messages = Vec::new();
        let mut stream = self.consumer.stream();
        for _ in 0..5 {
            if let Some(result) = stream.next().await {
                match result {
                    Ok(m) => {
                        if let Some(Ok(payload)) = m.payload_view::<str>() {
                            messages.push(payload.to_string());
                        }
                    }
                    Err(e) => return Err(e.to_string()),
                }
            }
        }
        Ok(messages)
    }
}
