use crate::clients::{ClientType, ConsumerConfig};
use crate::config::ConsumerScenario;
use crate::units::{Bytes, Messages, Seconds};
use std::time::{Duration, Instant};
use std::u64;

pub async fn run(config: &ConsumerScenario, client_type: ClientType) -> Result<(), Box<dyn std::error::Error>> {
    let consumer_config = ConsumerConfig {
        client_type,
        config: config.consumer_config.clone(),
        topic: config.topic.clone(),
        message_limit: config.message_limit,
    };
    
    let consumer = crate::clients::create_consumer(&consumer_config).await?;
    consumer.subscribe(&[&config.topic]).await?;
    
    println!(
        "Scenario: {}, client: {}, consuming from topic {}",
        config.topic, client_type, config.topic
    );
    
    let limit = if config.message_limit < 0 {
        u64::MAX
    } else {
        config.message_limit as u64
    };
    
    let mut start_time = Instant::now();
    let mut messages = 0;
    let mut bytes = 0;
    
    while messages < limit {
        match consumer.next_message().await {
            Ok(None) => break,
            Ok(Some(message)) => {
                if messages == 0 {
                    println!("First message received");
                    start_time = Instant::now();
                }
                messages += 1;
                bytes += message.payload.len() + message.key.len();
            }
            Err(e) => {
                eprintln!("Error: {}", e);
            }
        }
    }
    
    consumer.commit().await?;
    
    let stats = ConsumerBenchmarkStats::new(messages, bytes, start_time.elapsed());
    stats.print();
    
    Ok(())
}

struct ConsumerBenchmarkStats {
    messages: Messages,
    bytes: Bytes,
    time: Seconds,
}

impl ConsumerBenchmarkStats {
    fn new(messages: u64, bytes: usize, time: Duration) -> ConsumerBenchmarkStats {
        ConsumerBenchmarkStats {
            messages: Messages::from(messages as usize),
            bytes: Bytes::from(bytes),
            time: Seconds(time),
        }
    }
    
    fn print(&self) {
        println!("Received: {}, {}", self.messages, self.bytes);
        println!("Elapsed:  {} ({}, {})", self.time, self.messages / self.time, self.bytes / self.time)
    }
}