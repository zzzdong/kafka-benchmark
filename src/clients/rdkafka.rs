use super::Message as BenchMessage;
use super::{
    BenchConsumer, BenchError, BenchProducer, ConsumerConfig, ConsumerMode, ProducerConfig,
};
use rdkafka::Message;
use rdkafka::admin::{AdminClient, AdminOptions, NewTopic, TopicReplication};
use rdkafka::config::ClientConfig;
use rdkafka::consumer::{Consumer, StreamConsumer};
use rdkafka::producer::{BaseProducer, BaseRecord, Producer};
use rdkafka::topic_partition_list::TopicPartitionList;
use std::collections::HashMap;
use std::sync::Arc;

pub struct RdKafkaProducer {
    producer: Arc<BaseProducer>,
}

impl RdKafkaProducer {
    pub fn new(config: &ProducerConfig) -> Result<std::sync::Arc<dyn BenchProducer>, BenchError> {
        let client_config =
            config
                .config
                .iter()
                .fold(ClientConfig::new(), |mut cfg, (key, value)| {
                    cfg.set(key, value);
                    cfg
                });

        let producer: BaseProducer = client_config
            .create()
            .map_err(|e| BenchError::ClientError(format!("Failed to create producer: {}", e)))?;

        Ok(std::sync::Arc::new(RdKafkaProducer {
            producer: Arc::new(producer),
        }))
    }
}

#[async_trait::async_trait]
impl BenchProducer for RdKafkaProducer {
    /// Buffer and wait for available queue space. BaseProducer always queues
    /// internally; "wait for batch flush" means poll until queue has room.
    async fn send(
        &self,
        topic: &str,
        partition: Option<i32>,
        payload: &[u8],
        key: &[u8],
    ) -> Result<(), BenchError> {
        let make_record = || {
            BaseRecord::to(topic)
                .partition(partition.unwrap_or(-1))
                .payload(payload)
                .key(key)
        };
        loop {
            match self.producer.send(make_record()) {
                Ok(_) => {
                    self.producer.poll(std::time::Duration::from_millis(0));
                    return Ok(());
                }
                Err((e, _)) if e.to_string().contains("QueueFull") => {
                    self.producer.poll(std::time::Duration::from_millis(100));
                    continue;
                }
                Err((e, _)) => {
                    return Err(BenchError::KafkaError(format!("{}", e)));
                }
            }
        }
    }

    /// BaseProducer has no "direct send" — same as buffered send.
    /// librdkafka batches internally based on queue.buffering.max.ms.
    async fn send_batch(
        &self,
        topic: &str,
        records: &[(Option<i32>, Vec<u8>, Vec<u8>)],
    ) -> Result<usize, BenchError> {
        let mut failures = 0;
        for (partition, payload, key) in records {
            if let Err(_e) = self.send(topic, *partition, payload, key).await {
                failures += 1;
            }
        }
        Ok(records.len() - failures)
    }

    async fn flush(&self) -> Result<(), BenchError> {
        self.producer
            .flush(std::time::Duration::from_secs(120))
            .map_err(|e| BenchError::KafkaError(format!("Flush failed: {}", e)))
    }
}

pub struct RdKafkaConsumer {
    consumer: Arc<StreamConsumer>,
    mode: ConsumerMode,
}

impl RdKafkaConsumer {
    pub fn new(config: &ConsumerConfig) -> Result<std::sync::Arc<dyn BenchConsumer>, BenchError> {
        let mut client_config = ClientConfig::new();
        for (key, value) in &config.config {
            client_config.set(key, value);
        }

        let consumer: StreamConsumer = client_config
            .create()
            .map_err(|e| BenchError::ClientError(format!("Failed to create consumer: {}", e)))?;

        Ok(std::sync::Arc::new(RdKafkaConsumer {
            consumer: Arc::new(consumer),
            mode: config.mode,
        }))
    }
}

#[async_trait::async_trait]
impl BenchConsumer for RdKafkaConsumer {
    async fn subscribe(&self, topics: &[&str]) -> Result<(), BenchError> {
        match self.mode {
            ConsumerMode::Group => self
                .consumer
                .subscribe(topics)
                .map_err(|e| BenchError::ClientError(format!("Subscribe failed: {}", e))),
            ConsumerMode::Assign => {
                // Direct partition assignment — no consumer group overhead.
                // Fetch metadata to discover partitions, then assign all of them.
                let topic = topics
                    .first()
                    .ok_or_else(|| BenchError::ClientError("No topic specified".into()))?;
                let metadata = self
                    .consumer
                    .fetch_metadata(Some(topic), std::time::Duration::from_secs(10))
                    .map_err(|e| {
                        BenchError::KafkaError(format!("Failed to fetch metadata: {}", e))
                    })?;

                let topic_metadata = metadata
                    .topics()
                    .iter()
                    .find(|t| t.name() == *topic)
                    .ok_or_else(|| {
                        BenchError::ClientError(format!("Topic '{}' not found in metadata", topic))
                    })?;

                let mut tpl = TopicPartitionList::new();
                for partition in topic_metadata.partitions() {
                    tpl.add_partition(topic, partition.id());
                }
                // Set offset to earliest for all partitions at assignment time
                tpl.set_all_offsets(rdkafka::Offset::Beginning)
                    .map_err(|e| BenchError::KafkaError(format!("Failed to set offsets: {}", e)))?;

                self.consumer
                    .assign(&tpl)
                    .map_err(|e| BenchError::ClientError(format!("Assign failed: {}", e)))
            }
        }
    }

    async fn next_message(&self) -> Result<Option<BenchMessage>, BenchError> {
        use futures::StreamExt;
        match self.consumer.stream().next().await {
            None => Ok(None),
            Some(Err(e)) => Err(BenchError::KafkaError(format!("{}", e))),
            Some(Ok(message)) => {
                let payload = message.payload().map(|p| p.to_vec()).unwrap_or_default();
                let key = message.key().map(|k| k.to_vec()).unwrap_or_default();
                Ok(Some(BenchMessage { payload, key }))
            }
        }
    }

    async fn commit(&self) -> Result<(), BenchError> {
        // For assign mode, no group commit needed
        Ok(())
    }
}

pub async fn create_topic(
    config: &HashMap<String, String>,
    topic: &str,
    partition_count: usize,
) -> Result<(), BenchError> {
    let client_config = config
        .iter()
        .fold(ClientConfig::new(), |mut cfg, (key, value)| {
            cfg.set(key, value);
            cfg
        });

    let admin_client: AdminClient<_> = client_config
        .create()
        .map_err(|e| BenchError::ClientError(format!("Failed to create admin client: {}", e)))?;

    match admin_client
        .delete_topics(&[topic], &AdminOptions::new())
        .await
    {
        Ok(_) => {
            println!("Topic '{}' deleted, recreating...", topic);
            tokio::time::sleep(std::time::Duration::from_secs(2)).await;
        }
        Err(e) => {
            if e.to_string().contains("UnknownTopicOrPartition") {
                println!("Topic '{}' does not exist, creating...", topic);
            } else {
                println!("Failed to delete topic '{}': {}", topic, e);
            }
        }
    }

    let new_topic = NewTopic::new(topic, partition_count as i32, TopicReplication::Fixed(1));

    let options = AdminOptions::new();

    match admin_client.create_topics(&[new_topic], &options).await {
        Ok(results) => {
            for result in results {
                match result {
                    Ok(_) => println!(
                        "Topic '{}' created with {} partitions",
                        topic, partition_count
                    ),
                    Err((msg, code)) => {
                        if code == rdkafka::error::RDKafkaErrorCode::TopicAlreadyExists {
                            println!("Topic '{}' already exists", topic);
                        } else {
                            return Err(BenchError::KafkaError(format!(
                                "Failed to create topic: {} ({})",
                                msg, code
                            )));
                        }
                    }
                }
            }
            Ok(())
        }
        Err(e) => Err(BenchError::KafkaError(format!(
            "Failed to create topic: {}",
            e
        ))),
    }
}
