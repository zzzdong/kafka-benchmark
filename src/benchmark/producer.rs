use crate::clients::{ClientType, ProducerConfig};
use crate::config::ProducerScenario;
use crate::content::CachedMessages;
use crate::units::{Bytes, Messages, Seconds};
use std::sync::Arc;
use std::time::{Duration, Instant};

pub async fn run(config: &ProducerScenario, client_type: ClientType) -> Result<(), Box<dyn std::error::Error>> {
    let cache = Arc::new(CachedMessages::new(config.message_size, 1_000_000));
    
    let producer_config = ProducerConfig {
        client_type,
        config: config.producer_config.clone(),
        topic: config.topic.clone(),
        threads: config.threads,
        message_size: config.message_size,
        message_count: config.message_count,
    };
    
    let producer = crate::clients::create_producer(&producer_config).await?;
    
    println!("Creating topic '{}' with {} partitions...", config.topic, config.partition_count);
    crate::clients::create_topic(client_type, &config.producer_config, &config.topic, config.partition_count).await?;
    
    println!("Waiting for topic to be ready...");
    tokio::time::sleep(Duration::from_secs(2)).await;
    
    println!(
        "Scenario: {}, client: {}, repeat {} times, {} seconds pause after each",
        config.topic, client_type, config.repeat_times, config.repeat_pause
    );
    
    let mut benchmark_stats = ProducerBenchmarkStats::new(config);
    
    for i in 0..config.repeat_times {
        let mut handles = Vec::with_capacity(config.threads);
        
        let per_thread_messages = config.message_count / config.threads;
        let remainder = config.message_count % config.threads;
        
        let start_time = Instant::now();
        let failure_counter = Arc::new(std::sync::atomic::AtomicUsize::new(0));
        
        for thread_id in 0..config.threads {
            let thread_message_count = if thread_id == 0 {
                per_thread_messages + remainder
            } else {
                per_thread_messages
            };
            
            let producer_clone = Arc::clone(&producer);
            let cache_clone = Arc::clone(&cache);
            let topic = config.topic.clone();
            let failure_counter_clone = Arc::clone(&failure_counter);
            let partition_count = config.partition_count;
            
            let handle = tokio::spawn(async move {
                let mut failures = 0;
                for (count, content) in cache_clone.iter().take(thread_message_count).enumerate() {
                    match producer_clone.send(&topic, Some(count as i32 % partition_count as i32), content, &[]).await {
                        Ok(_) => {}
                        Err(e) => {
                            failures += 1;
                            eprintln!("Send error: {}", e);
                        }
                    }
                }
                failure_counter_clone.fetch_add(failures, std::sync::atomic::Ordering::Relaxed);
            });
            
            handles.push(handle);
        }
        
        for handle in handles {
            handle.await?;
        }
        
        producer.flush().await?;
        
        let duration = start_time.elapsed();
        let failure_count = failure_counter.load(std::sync::atomic::Ordering::Relaxed);
        
        let scenario_stats = ProducerRunStats {
            scenario: config,
            failure_count,
            duration,
        };
        
        scenario_stats.print();
        benchmark_stats.add_stat(scenario_stats);
        
        if i != config.repeat_times - 1 {
            println!("Pausing for {} seconds...", config.repeat_pause);
            tokio::time::sleep(Duration::from_secs(config.repeat_pause)).await;
        }
    }
    
    benchmark_stats.print();
    Ok(())
}

#[derive(Debug)]
struct ProducerRunStats<'a> {
    scenario: &'a ProducerScenario,
    failure_count: usize,
    duration: std::time::Duration,
}

impl<'a> ProducerRunStats<'a> {
    pub fn print(&self) {
        let time = Seconds(self.duration);
        let messages = Messages::from(self.scenario.message_count);
        let bytes = Bytes::from(self.scenario.message_count * self.scenario.message_size);
        
        if self.failure_count != 0 {
            println!(
                "Warning: {} messages failed to be delivered",
                self.failure_count
            );
        }
        
        println!(
            "* Produced {} ({}) in {} using {} thread{}\n    {}\n    {}",
            messages,
            bytes,
            time,
            self.scenario.threads,
            if self.scenario.threads > 1 { "s" } else { "" },
            messages / time,
            bytes / time
        );
    }
}

struct ProducerBenchmarkStats<'a> {
    scenario: &'a ProducerScenario,
    stats: Vec<ProducerRunStats<'a>>,
}

impl<'a> ProducerBenchmarkStats<'a> {
    pub fn new(scenario: &'a ProducerScenario) -> ProducerBenchmarkStats<'a> {
        ProducerBenchmarkStats {
            scenario,
            stats: Vec::new(),
        }
    }
    
    pub fn add_stat(&mut self, scenario_stat: ProducerRunStats<'a>) {
        self.stats.push(scenario_stat)
    }
    
    pub fn print(&self) {
        let time = Seconds(self.stats.iter().map(|stat| stat.duration).sum());
        let messages = Messages::from(self.scenario.message_count * self.stats.len());
        let bytes = Bytes(messages.0 * self.scenario.message_size as f64);
        
        println!("Average: {}, {}", messages / time, bytes / time);
    }
}