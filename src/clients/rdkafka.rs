use super::{BenchConsumer, BenchError, BenchProducer, ConsumerConfig, ProducerConfig};
use super::Message as BenchMessage;
use rdkafka::admin::{AdminClient, AdminOptions, NewTopic, TopicReplication};
use rdkafka::config::ClientConfig;
use rdkafka::consumer::{Consumer, StreamConsumer};
use rdkafka::producer::{BaseProducer, BaseRecord, FutureProducer, Producer};
use rdkafka::Message;
use std::collections::HashMap;
use std::sync::Arc;

pub struct RdKafkaProducer {
    producer: Arc<BaseProducer>,
}

impl RdKafkaProducer {
    pub fn new(config: &ProducerConfig) -> Result<std::sync::Arc<dyn BenchProducer>, BenchError> {
        let client_config = config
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
    async fn send(&self, topic: &str, partition: Option<i32>, payload: &[u8], key: &[u8]) -> Result<(), BenchError> {
        let record = BaseRecord::to(topic)
            .partition(partition.unwrap_or(-1))
            .payload(payload)
            .key(key);

        match self.producer.send(record) {
            Ok(_) => {
                self.producer.poll(std::time::Duration::from_millis(0));
                Ok(())
            }
            Err((e, _)) => Err(BenchError::KafkaError(format!("{}", e))),
        }
    }

    async fn flush(&self) -> Result<(), BenchError> {
        self.producer
            .flush(std::time::Duration::from_secs(120))
            .map_err(|e| BenchError::KafkaError(format!("Flush failed: {}", e)))
    }
}

pub struct RdKafkaConsumer {
    consumer: Arc<StreamConsumer>,
}

impl RdKafkaConsumer {
    pub fn new(config: &ConsumerConfig) -> Result<std::sync::Arc<dyn BenchConsumer>, BenchError> {
        let client_config = config
            .config
            .iter()
            .fold(ClientConfig::new(), |mut cfg, (key, value)| {
                cfg.set(key, value);
                cfg
            });

        let consumer: StreamConsumer = client_config
            .create()
            .map_err(|e| BenchError::ClientError(format!("Failed to create consumer: {}", e)))?;

        Ok(std::sync::Arc::new(RdKafkaConsumer {
            consumer: Arc::new(consumer),
        }))
    }
}

#[async_trait::async_trait]
impl BenchConsumer for RdKafkaConsumer {
    async fn subscribe(&self, topics: &[&str]) -> Result<(), BenchError> {
        self.consumer
            .subscribe(topics)
            .map_err(|e| BenchError::ClientError(format!("Subscribe failed: {}", e)))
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
        Ok(())
    }
}

pub async fn create_topic(config: &HashMap<String, String>, topic: &str, partition_count: usize) -> Result<(), BenchError> {
    let client_config = config
        .iter()
        .fold(ClientConfig::new(), |mut cfg, (key, value)| {
            cfg.set(key, value);
            cfg
        });

    let admin_client: AdminClient<_> = client_config
        .create()
        .map_err(|e| BenchError::ClientError(format!("Failed to create admin client: {}", e)))?;

    match admin_client.delete_topics(&[topic], &AdminOptions::new()).await {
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
                    Ok(_) => println!("Topic '{}' created with {} partitions", topic, partition_count),
                    Err((msg, code)) => {
                        if code == rdkafka::error::RDKafkaErrorCode::TopicAlreadyExists {
                            println!("Topic '{}' already exists", topic);
                        } else {
                            return Err(BenchError::KafkaError(format!("Failed to create topic: {} ({})", msg, code)));
                        }
                    }
                }
            }
            Ok(())
        }
        Err(e) => {
            Err(BenchError::KafkaError(format!("Failed to create topic: {}", e)))
        }
    }
}