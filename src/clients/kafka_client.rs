use super::Message as BenchMessage;
use super::{
    BenchConsumer, BenchError, BenchProducer, ConsumerConfig, ConsumerMode, ProducerConfig,
};
use bytes::Bytes;
use kafka_client::{
    admin::NewTopic, Client, ConsumerConfig as KafkaConsumerConfig,
    ConsumerStream, KafkaErrorCode, Producer,
    ProducerConfig as KafkaProducerConfig, ProducerRecord,
};
use std::collections::HashMap;
use std::net::{SocketAddr, ToSocketAddrs};
use std::sync::Arc;
use std::time::Duration;

// ===========================================================================
// Shared bootstrap helper
// ===========================================================================

fn parse_bootstrap(config: &HashMap<String, String>) -> Result<Vec<SocketAddr>, BenchError> {
    let default = "localhost:9092".to_string();
    let servers = config.get("bootstrap.servers").unwrap_or(&default);
    let addrs: Vec<SocketAddr> = servers
        .split(',')
        .map(|s| s.trim().to_socket_addrs())
        .collect::<Result<Vec<_>, _>>()
        .map_err(|e| {
            BenchError::ClientError(format!("Invalid bootstrap servers '{}': {}", servers, e))
        })?
        .into_iter()
        .flatten()
        .collect();
    if addrs.is_empty() {
        return Err(BenchError::ClientError(format!(
            "No valid bootstrap servers found in '{}'",
            servers
        )));
    }
    Ok(addrs)
}

async fn connect_client(addrs: Vec<SocketAddr>) -> Result<Client, BenchError> {
    let client = Client::builder(addrs)
        .with_plaintext()
        .build()
        .await
        .map_err(|e| BenchError::ClientError(format!("Failed to create client: {}", e)))?;
    client
        .refresh_metadata()
        .await
        .map_err(|e| BenchError::ClientError(format!("Failed to refresh metadata: {}", e)))?;
    Ok(client)
}

// ===========================================================================
// Producer
// ===========================================================================

pub struct KafkaClientProducer {
    producer: Producer,
}

impl KafkaClientProducer {
    pub async fn new(config: &ProducerConfig) -> Result<Arc<dyn BenchProducer>, BenchError> {
        let addrs = parse_bootstrap(&config.config)?;
        let client = connect_client(addrs).await?;

        // Build producer config from YAML — same source as rdkafka
        let mut producer_cfg = KafkaProducerConfig::new();

        // acks: YAML "acks" -> with_acks()
        if let Some(v) = config.config.get("acks")
            && let Ok(a) = v.parse::<i16>()
        {
            producer_cfg = producer_cfg.with_acks(a);
        }

        // request.timeout.ms: YAML "request.timeout.ms" -> with_timeout()
        if let Some(v) = config.config.get("request.timeout.ms")
            && let Ok(ms) = v.parse::<i32>()
        {
            producer_cfg = producer_cfg.with_timeout(ms);
        }

        // message.send.max.retries: YAML "message.send.max.retries" -> with_retries()
        if let Some(v) = config.config.get("message.send.max.retries")
            && let Ok(r) = v.parse::<u32>()
        {
            producer_cfg = producer_cfg.with_retries(r);
        }

        // linger.ms: YAML "queue.buffering.max.ms" or "linger.ms" -> with_linger()
        if let Some(v) = config
            .config
            .get("linger.ms")
            .or_else(|| config.config.get("queue.buffering.max.ms"))
            && let Ok(ms) = v.parse::<u64>()
        {
            producer_cfg = producer_cfg.with_linger(ms);
        }

        // batch.size: YAML "batch.size" -> with_batch_size()
        // Note: queue.buffering.max.kbytes is rdkafka-specific; do NOT map it to
        // kafka_client's batch_size (the semantics are different).
        if let Some(v) = config.config.get("batch.size")
            && let Ok(bytes) = v.parse::<usize>()
        {
            producer_cfg = producer_cfg.with_batch_size(bytes);
        }

        let producer = client
            .producer(producer_cfg)
            .await;

        Ok(Arc::new(KafkaClientProducer { producer }))
    }
}

#[async_trait::async_trait]
impl BenchProducer for KafkaClientProducer {
    /// Buffer + wait for ack. Returns when the batch containing this record
    /// is flushed to the broker.
    async fn send(
        &self,
        topic: &str,
        partition: Option<i32>,
        payload: &[u8],
        key: &[u8],
    ) -> Result<(), BenchError> {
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

    /// Send a single message. 
    /// 与 rdkafka BaseProducer.send() 对等：消息进入内部缓冲区立即返回，
    /// 不等待 broker ack。调用方应在最后调用 flush() 确保送达。
    async fn send_direct(
        &self,
        topic: &str,
        partition: Option<i32>,
        payload: &[u8],
        key: &[u8],
    ) -> Result<(), BenchError> {
        let records = [(partition, payload.to_vec(), key.to_vec())];
        let n = self.send_batch(topic, &records).await?;
        if n == 1 { Ok(()) } else { Err(BenchError::KafkaError("send_direct failed".into())) }
    }

    /// Batch buffer, returns immediately (no wait for ack).
    /// Caller should call flush() to ensure delivery.
    async fn send_batch(
        &self,
        topic: &str,
        records: &[(Option<i32>, Vec<u8>, Vec<u8>)],
    ) -> Result<usize, BenchError> {
        let batch: Vec<ProducerRecord> = records
            .iter()
            .map(|(partition, payload, key)| {
                let mut record = ProducerRecord::new(topic, Bytes::from(payload.clone()));
                if let Some(p) = *partition {
                    record = record.with_partition(p);
                }
                if !key.is_empty() {
                    record = record.with_key(Bytes::from(key.clone()));
                }
                record
            })
            .collect();
        self.producer
            .send_batch(batch)
            .await
            .map_err(|e| BenchError::KafkaError(format!("{}", e)))
    }

    async fn flush(&self) -> Result<(), BenchError> {
        self.producer
            .flush()
            .await
            .map_err(|e| BenchError::KafkaError(format!("Flush failed: {}", e)))
    }
}

// ===========================================================================
// Consumer
// ===========================================================================

pub struct KafkaClientConsumer {
    bootstrap_addrs: Vec<SocketAddr>,
    stream: tokio::sync::Mutex<Option<ConsumerStream>>,
    mode: ConsumerMode,
    config: HashMap<String, String>,
}

impl KafkaClientConsumer {
    pub async fn new(config: &ConsumerConfig) -> Result<Arc<dyn BenchConsumer>, BenchError> {
        let bootstrap_addrs = parse_bootstrap(&config.config)?;
        Ok(Arc::new(KafkaClientConsumer {
            bootstrap_addrs,
            stream: tokio::sync::Mutex::new(None),
            mode: config.mode,
            config: config.config.clone(),
        }))
    }
}

#[async_trait::async_trait]
impl BenchConsumer for KafkaClientConsumer {
    async fn subscribe(&self, topics: &[&str]) -> Result<(), BenchError> {
        let topics_str: Vec<String> = topics.iter().map(|s| s.to_string()).collect();

        let client = connect_client(self.bootstrap_addrs.clone()).await?;

        // Build consumer config from YAML settings — same source as rdkafka
        let mut consumer_cfg = KafkaConsumerConfig::new();

        // Map YAML config keys to kafka_client builder API
        if let Some(v) = self.config.get("auto.offset.reset") {
            match v.to_lowercase().as_str() {
                "earliest" | "smallest" => consumer_cfg = consumer_cfg.with_earliest(),
                "latest" | "largest" => consumer_cfg = consumer_cfg.with_latest(),
                _ => {}
            }
        }
        if let Some(v) = self.config.get("enable.auto.commit")
            && let Ok(val) = v.parse::<bool>()
        {
            consumer_cfg = consumer_cfg.with_auto_commit(val);
        }
        if let Some(v) = self.config.get("session.timeout.ms")
            && let Ok(ms) = v.parse::<u64>()
        {
            consumer_cfg = consumer_cfg.with_session_timeout(Duration::from_millis(ms));
        }
        if let Some(v) = self.config.get("max.poll.records")
            && let Ok(n) = v.parse::<usize>()
        {
            consumer_cfg = consumer_cfg.with_max_poll_records(n);
        }

        // Group mode: set group.id from YAML (rdkafka reads it automatically)
        if self.mode == ConsumerMode::Group {
            let group_id = self
                .config
                .get("group.id")
                .cloned()
                .unwrap_or_else(|| "benchmark_consumer_group".to_string());
            consumer_cfg = consumer_cfg.with_group_id(group_id);
        }

        let mut consumer = client.consumer(consumer_cfg);
        consumer
            .subscribe(topics_str)
            .await
            .map_err(|e| BenchError::ClientError(format!("Subscribe failed: {}", e)))?;

        tokio::time::sleep(std::time::Duration::from_millis(500)).await;

        let stream = consumer.into_stream();
        *self.stream.lock().await = Some(stream);
        Ok(())
    }

    async fn next_message(&self) -> Result<Option<BenchMessage>, BenchError> {
        let mut guard = self.stream.lock().await;
        let stream = guard.as_mut().ok_or_else(|| {
            BenchError::ClientError("Not subscribed yet".into())
        })?;

        match stream.recv().await {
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

// ===========================================================================
// Topic management
// ===========================================================================

pub async fn create_topic(
    config: &HashMap<String, String>,
    topic: &str,
    partition_count: usize,
) -> Result<(), BenchError> {
    let addrs = parse_bootstrap(config)?;
    let client = connect_client(addrs).await?;
    let admin = client.admin();

    match admin.delete_topic(topic).await {
        Ok(result) => {
            if result.is_success() {
                println!("Topic '{}' deleted, recreating...", topic);
                tokio::time::sleep(std::time::Duration::from_secs(2)).await;
            } else if !result.is_success()
                && result.error_code != KafkaErrorCode::UNKNOWN_TOPIC_OR_PARTITION
            {
                eprintln!(
                    "Warning: failed to delete topic '{}': {}",
                    topic, result.error_code
                );
            }
        }
        Err(e) => {
            eprintln!("Warning: failed to delete topic '{}': {}", topic, e);
        }
    }

    let new_topic = NewTopic::new(topic, partition_count as i32, 1);

    let result = admin.create_topic(&new_topic).await;
    let _ = client.close().await;

    match result {
        Ok(result) => {
            if result.is_success() {
                println!(
                    "Topic '{}' created with {} partitions",
                    topic, partition_count
                );
            } else if result.already_exists() {
                println!("Topic '{}' already exists", topic);
            } else {
                return Err(BenchError::KafkaError(format!(
                    "Failed to create topic '{}': {}",
                    topic, result.error_code
                )));
            }
            Ok(())
        }
        Err(e) => Err(BenchError::KafkaError(format!(
            "Failed to create topic: {}",
            e
        ))),
    }
}
