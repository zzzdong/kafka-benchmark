use std::collections::HashMap;

pub mod rdkafka;
pub mod kafka_client;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ClientType {
    RdKafka,
    KafkaClient,
}

impl std::str::FromStr for ClientType {
    type Err = String;

    fn from_str(s: &str) -> Result<Self, Self::Err> {
        match s.to_lowercase().as_str() {
            "rdkafka" => Ok(ClientType::RdKafka),
            "kafka_client" | "kafkaclient" => Ok(ClientType::KafkaClient),
            _ => Err(format!("Unknown client: {}", s)),
        }
    }
}

impl std::fmt::Display for ClientType {
    fn fmt(&self, f: &mut std::fmt::Formatter) -> std::fmt::Result {
        match self {
            ClientType::RdKafka => write!(f, "rdkafka"),
            ClientType::KafkaClient => write!(f, "kafka_client"),
        }
    }
}

#[async_trait::async_trait]
pub trait BenchProducer: Send + Sync + 'static {
    async fn send(&self, topic: &str, partition: Option<i32>, payload: &[u8], key: &[u8]) -> Result<(), BenchError>;
    async fn flush(&self) -> Result<(), BenchError>;
}

#[async_trait::async_trait]
pub trait BenchConsumer: Send + Sync + 'static {
    async fn subscribe(&self, topics: &[&str]) -> Result<(), BenchError>;
    async fn next_message(&self) -> Result<Option<Message>, BenchError>;
    async fn commit(&self) -> Result<(), BenchError>;
}

#[derive(Debug)]
pub struct Message {
    pub payload: Vec<u8>,
    pub key: Vec<u8>,
}

#[derive(Debug)]
pub enum BenchError {
    KafkaError(String),
    ClientError(String),
}

impl std::fmt::Display for BenchError {
    fn fmt(&self, f: &mut std::fmt::Formatter) -> std::fmt::Result {
        match self {
            BenchError::KafkaError(s) => write!(f, "Kafka error: {}", s),
            BenchError::ClientError(s) => write!(f, "Client error: {}", s),
        }
    }
}

impl std::error::Error for BenchError {}

pub struct ProducerConfig {
    pub client_type: ClientType,
    pub config: HashMap<String, String>,
    pub topic: String,
    pub threads: usize,
    pub message_size: usize,
    pub message_count: usize,
}

pub struct ConsumerConfig {
    pub client_type: ClientType,
    pub config: HashMap<String, String>,
    pub topic: String,
    pub message_limit: i64,
}

pub async fn create_producer(config: &ProducerConfig) -> Result<std::sync::Arc<dyn BenchProducer>, BenchError> {
    match config.client_type {
        ClientType::RdKafka => rdkafka::RdKafkaProducer::new(config),
        ClientType::KafkaClient => kafka_client::KafkaClientProducer::new(config).await,
    }
}

pub async fn create_consumer(config: &ConsumerConfig) -> Result<std::sync::Arc<dyn BenchConsumer>, BenchError> {
    match config.client_type {
        ClientType::RdKafka => rdkafka::RdKafkaConsumer::new(config),
        ClientType::KafkaClient => kafka_client::KafkaClientConsumer::new(config).await,
    }
}

pub async fn create_topic(client_type: ClientType, config: &HashMap<String, String>, topic: &str, partition_count: usize) -> Result<(), BenchError> {
    match client_type {
        ClientType::RdKafka => rdkafka::create_topic(config, topic, partition_count).await,
        ClientType::KafkaClient => kafka_client::create_topic(config, topic, partition_count).await,
    }
}