use super::{BenchConsumer, BenchError, BenchProducer, ConsumerConfig, ProducerConfig};
use super::Message as BenchMessage;
use kafka_client::{Client, Producer, ProducerConfig as KafkaProducerConfig, ProducerRecord, Consumer, ConsumerConfig as KafkaConsumerConfig, ConsumerRecord, admin::NewTopic};
use bytes::Bytes;
use std::collections::HashMap;
use std::net::{SocketAddr, ToSocketAddrs};
use std::sync::Arc;
use tokio::sync::mpsc;

pub struct KafkaClientProducer {
    producer: Arc<Producer>,
}

impl KafkaClientProducer {
    pub async fn new(config: &ProducerConfig) -> Result<std::sync::Arc<dyn BenchProducer>, BenchError> {
        let default_bootstrap = "localhost:9092".to_string();
        let bootstrap_servers = config.config.get("bootstrap.servers").unwrap_or(&default_bootstrap);
        
        let addrs: Vec<SocketAddr> = bootstrap_servers
            .split(',')
            .map(|s| s.trim().to_socket_addrs())
            .collect::<Result<Vec<_>, _>>()
            .map_err(|e| BenchError::ClientError(format!("Invalid bootstrap servers '{}': {}", bootstrap_servers, e)))?
            .into_iter()
            .flatten()
            .collect();

        if addrs.is_empty() {
            return Err(BenchError::ClientError(format!("No valid bootstrap servers found in '{}'", bootstrap_servers)));
        }

        let client = Client::builder(addrs)
            .with_plaintext()
            .build()
            .await
            .map_err(|e| BenchError::ClientError(format!("Failed to create client: {}", e)))?;

        client.refresh_metadata().await
            .map_err(|e| BenchError::ClientError(format!("Failed to refresh metadata: {}", e)))?;

        let producer = client.producer(KafkaProducerConfig::new().with_acks(1)).await;

        Ok(std::sync::Arc::new(KafkaClientProducer {
            producer: Arc::new(producer),
        }))
    }
}

#[async_trait::async_trait]
impl BenchProducer for KafkaClientProducer {
    async fn send(&self, topic: &str, partition: Option<i32>, payload: &[u8], key: &[u8]) -> Result<(), BenchError> {
        let mut record = ProducerRecord::new(topic, Bytes::from(payload.to_vec()));
        
        if let Some(p) = partition {
            record = record.with_partition(p);
        }
        
        if !key.is_empty() {
            record = record.with_key(Bytes::from(key.to_vec()));
        }

        self.producer
            .send(record)
            .await
            .map(|_| ())
            .map_err(|e| BenchError::KafkaError(format!("{}", e)))
    }

    async fn flush(&self) -> Result<(), BenchError> {
        self.producer
            .flush()
            .await
            .map_err(|e| BenchError::KafkaError(format!("Flush failed: {}", e)))
    }
}

enum ConsumerState {
    Pending { consumer: Consumer },
    Subscribed { rx: mpsc::Receiver<ConsumerRecord> },
}

pub struct KafkaClientConsumer {
    state: Arc<tokio::sync::Mutex<ConsumerState>>,
}

impl KafkaClientConsumer {
    pub async fn new(config: &ConsumerConfig) -> Result<std::sync::Arc<dyn BenchConsumer>, BenchError> {
        let default_bootstrap = "localhost:9092".to_string();
        let bootstrap_servers = config.config.get("bootstrap.servers").unwrap_or(&default_bootstrap);
        
        let addrs: Vec<SocketAddr> = bootstrap_servers
            .split(',')
            .map(|s| s.trim().to_socket_addrs())
            .collect::<Result<Vec<_>, _>>()
            .map_err(|e| BenchError::ClientError(format!("Invalid bootstrap servers '{}': {}", bootstrap_servers, e)))?
            .into_iter()
            .flatten()
            .collect();

        if addrs.is_empty() {
            return Err(BenchError::ClientError(format!("No valid bootstrap servers found in '{}'", bootstrap_servers)));
        }

        let client = Client::builder(addrs)
            .with_plaintext()
            .build()
            .await
            .map_err(|e| BenchError::ClientError(format!("Failed to create client: {}", e)))?;

        client.refresh_metadata().await
            .map_err(|e| BenchError::ClientError(format!("Failed to refresh metadata: {}", e)))?;

        let consumer = client.consumer(
            KafkaConsumerConfig::new()
                .with_earliest()
                .with_max_poll_records(100000)
        );

        Ok(std::sync::Arc::new(KafkaClientConsumer {
            state: Arc::new(tokio::sync::Mutex::new(ConsumerState::Pending { consumer })),
        }))
    }
}

#[async_trait::async_trait]
impl BenchConsumer for KafkaClientConsumer {
    async fn subscribe(&self, topics: &[&str]) -> Result<(), BenchError> {
        let mut guard = self.state.lock().await;
        let consumer = match std::mem::replace(&mut *guard, ConsumerState::Subscribed { rx: mpsc::channel(1).1 }) {
            ConsumerState::Pending { consumer } => consumer,
            ConsumerState::Subscribed { .. } => {
                return Err(BenchError::ClientError("Already subscribed".into()));
            }
        };

        let topics_str: Vec<String> = topics.iter().map(|s| s.to_string()).collect();
        let mut consumer = consumer;
        consumer.subscribe(topics_str).await
            .map_err(|e| BenchError::ClientError(format!("Subscribe failed: {}", e)))?;

        tokio::time::sleep(std::time::Duration::from_millis(500)).await;

        let rx = consumer.into_stream();
        *guard = ConsumerState::Subscribed { rx };
        Ok(())
    }

    async fn next_message(&self) -> Result<Option<BenchMessage>, BenchError> {
        let mut guard = self.state.lock().await;
        let rx = match &mut *guard {
            ConsumerState::Subscribed { rx } => rx,
            ConsumerState::Pending { .. } => {
                return Err(BenchError::ClientError("Not subscribed yet".into()));
            }
        };

        match rx.recv().await {
            Some(record) => {
                let payload = record.value.to_vec();
                let key = record.key.map(|k| k.to_vec()).unwrap_or_default();
                Ok(Some(BenchMessage { payload, key }))
            }
            None => Ok(None),
        }
    }

    async fn commit(&self) -> Result<(), BenchError> {
        Ok(())
    }
}

pub async fn create_topic(config: &HashMap<String, String>, topic: &str, partition_count: usize) -> Result<(), BenchError> {
    let default_bootstrap = "localhost:9092".to_string();
    let bootstrap_servers = config.get("bootstrap.servers").unwrap_or(&default_bootstrap);
    
    let addrs: Vec<SocketAddr> = bootstrap_servers
        .split(',')
        .map(|s| s.trim().to_socket_addrs())
        .collect::<Result<Vec<_>, _>>()
        .map_err(|e| BenchError::ClientError(format!("Invalid bootstrap servers '{}': {}", bootstrap_servers, e)))?
        .into_iter()
        .flatten()
        .collect();

    if addrs.is_empty() {
        return Err(BenchError::ClientError(format!("No valid bootstrap servers found in '{}'", bootstrap_servers)));
    }

    let client = Client::builder(addrs)
        .with_plaintext()
        .build()
        .await
        .map_err(|e| BenchError::ClientError(format!("Failed to create client: {}", e)))?;

    let admin = client.admin();

    match admin.delete_topic(topic).await {
        Ok(result) => {
            if result.is_success() {
                println!("Topic '{}' deleted, recreating...", topic);
                tokio::time::sleep(std::time::Duration::from_secs(2)).await;
            } else if result.error_code == 37 {
                println!("Topic '{}' does not exist, creating...", topic);
            } else {
                println!("Failed to delete topic '{}': {}", topic, result.error_message.unwrap_or_default());
            }
        }
        Err(e) => {
            println!("Failed to delete topic '{}': {}", topic, e);
        }
    }

    let new_topic = NewTopic::new(topic, partition_count as i32, 1);
    
    match admin.create_topic(&new_topic).await {
        Ok(result) => {
            if result.is_success() {
                println!("Topic '{}' created with {} partitions", topic, partition_count);
            } else if result.already_exists() {
                println!("Topic '{}' already exists", topic);
            } else {
                return Err(BenchError::KafkaError(format!("Failed to create topic: {}", result.error_message.unwrap_or_default())));
            }
            Ok(())
        }
        Err(e) => {
            Err(BenchError::KafkaError(format!("Failed to create topic: {}", e)))
        }
    }
}