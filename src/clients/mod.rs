use std::collections::HashMap;

pub mod kafka_client;
pub mod rdkafka;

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

/// Consumer mode: assign (direct partition assignment, no group overhead)
/// vs group (consumer group protocol with rebalance).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ConsumerMode {
    Assign,
    Group,
}

impl std::str::FromStr for ConsumerMode {
    type Err = String;
    fn from_str(s: &str) -> Result<Self, Self::Err> {
        match s.to_lowercase().as_str() {
            "assign" => Ok(ConsumerMode::Assign),
            "group" => Ok(ConsumerMode::Group),
            _ => Err(format!(
                "Unknown consumer mode: {}. Use 'assign' or 'group'.",
                s
            )),
        }
    }
}

impl std::fmt::Display for ConsumerMode {
    fn fmt(&self, f: &mut std::fmt::Formatter) -> std::fmt::Result {
        match self {
            ConsumerMode::Assign => write!(f, "assign"),
            ConsumerMode::Group => write!(f, "group"),
        }
    }
}

/// Producer send mode: single message vs batch.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ProducerMode {
    Single,
    Batch,
}

impl std::str::FromStr for ProducerMode {
    type Err = String;
    fn from_str(s: &str) -> Result<Self, Self::Err> {
        match s.to_lowercase().as_str() {
            "single" => Ok(ProducerMode::Single),
            "batch" => Ok(ProducerMode::Batch),
            _ => Err(format!(
                "Unknown producer mode: {}. Use 'single' or 'batch'.",
                s
            )),
        }
    }
}

impl std::fmt::Display for ProducerMode {
    fn fmt(&self, f: &mut std::fmt::Formatter) -> std::fmt::Result {
        match self {
            ProducerMode::Single => write!(f, "single"),
            ProducerMode::Batch => write!(f, "batch"),
        }
    }
}

/// Three send semantics matching kafka_client's producer API:
///
/// | Method          | Behavior                            | Returns        |
/// |-----------------|--------------------------------------|----------------|
/// | `send`          | Buffer, wait for batch flush + ack   | `Result<()>`   |
/// | `send_direct`   | Single message into buffer, no wait  | `Result<()>`   |
/// | `send_batch`    | Batch buffer only, no per-record ack | `Result<usize>`|
///
/// 注意：`send_direct` 的语义是"单条消息进入发送缓冲区"，与 rdkafka
/// BaseProducer.send() 行为一致（不等待 ack，入队即返回）。
/// 所有实现都必须在发送序列结束后调用 `flush()` 确保送达。
#[async_trait::async_trait]
pub trait BenchProducer: Send + Sync + 'static {
    /// Buffer and wait for batch flush. Best for normal throughput.
    async fn send(
        &self,
        topic: &str,
        partition: Option<i32>,
        payload: &[u8],
        key: &[u8],
    ) -> Result<(), BenchError>;

    /// Send immediately and wait for broker acknowledgement.
    /// Best for latency-sensitive scenarios (no buffering).
    async fn send_direct(
        &self,
        topic: &str,
        partition: Option<i32>,
        payload: &[u8],
        key: &[u8],
    ) -> Result<(), BenchError> {
        // Default: fallback to buffered send
        self.send(topic, partition, payload, key).await
    }

    /// Buffer records for batch sending. Returns immediately after buffering.
    /// Does NOT wait for delivery — call `flush()` to ensure all data is sent.
    async fn send_batch(
        &self,
        topic: &str,
        records: &[(Option<i32>, Vec<u8>, Vec<u8>)],
    ) -> Result<usize, BenchError>;

    /// Wait for all buffered messages to be delivered.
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
    #[allow(dead_code)]
    pub topic: String,
    #[allow(dead_code)]
    pub threads: usize,
    #[allow(dead_code)]
    pub message_size: usize,
    #[allow(dead_code)]
    pub message_count: usize,
}

pub struct ConsumerConfig {
    pub client_type: ClientType,
    pub config: HashMap<String, String>,
    #[allow(dead_code)]
    pub topic: String,
    #[allow(dead_code)]
    pub message_limit: i64,
    pub mode: ConsumerMode,
}

pub async fn create_producer(
    config: &ProducerConfig,
) -> Result<std::sync::Arc<dyn BenchProducer>, BenchError> {
    match config.client_type {
        ClientType::RdKafka => rdkafka::RdKafkaProducer::new(config),
        ClientType::KafkaClient => kafka_client::KafkaClientProducer::new(config).await,
    }
}

pub async fn create_consumer(
    config: &ConsumerConfig,
) -> Result<std::sync::Arc<dyn BenchConsumer>, BenchError> {
    match config.client_type {
        ClientType::RdKafka => rdkafka::RdKafkaConsumer::new(config),
        ClientType::KafkaClient => kafka_client::KafkaClientConsumer::new(config).await,
    }
}

pub async fn create_topic(
    client_type: ClientType,
    config: &HashMap<String, String>,
    topic: &str,
    partition_count: usize,
) -> Result<(), BenchError> {
    match client_type {
        ClientType::RdKafka => rdkafka::create_topic(config, topic, partition_count).await,
        ClientType::KafkaClient => kafka_client::create_topic(config, topic, partition_count).await,
    }
}
