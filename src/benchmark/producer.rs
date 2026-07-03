use crate::clients::{ClientType, ProducerConfig, ProducerMode};
use crate::config::ProducerScenario;
use crate::content::{CachedMessages, PayloadMode};
use crate::report::{print_run_header, print_single_run, RunResult};
use std::sync::Arc;
use std::time::{Duration, Instant};

/// Run a single producer benchmark with configurable send mode.
pub async fn run(
    config: &ProducerScenario,
    client_type: ClientType,
    mode: ProducerMode,
) -> Result<Vec<RunResult>, Box<dyn std::error::Error>> {
    let payload_mode = PayloadMode::Sequential;
    let cache = Arc::new(CachedMessages::new(
        config.message_size,
        1_000_000,
        payload_mode,
    ));

    let producer_config = ProducerConfig {
        client_type,
        config: config.producer_config.clone(),
        topic: config.topic.clone(),
        threads: config.threads,
        message_size: config.message_size,
        message_count: config.message_count,
    };

    print_run_header("producer", &client_type.to_string(), &config.topic);
    println!(
        "  repeat {} times, {}s pause, {} threads, {} msgs x {}B, mode: {}",
        config.repeat_times,
        config.repeat_pause,
        config.threads,
        config.message_count,
        config.message_size,
        mode,
    );

    // 1. Create topic first so metadata is available when producer starts
    println!(
        "  Creating topic '{}' with {} partitions...",
        config.topic, config.partition_count
    );
    crate::clients::create_topic(
        client_type,
        &config.producer_config,
        &config.topic,
        config.partition_count,
    )
    .await?;

    println!("  Waiting for topic metadata to propagate...");
    tokio::time::sleep(Duration::from_secs(2)).await;

    // 2. Create producer (will refresh metadata and discover topic)
    let producer = crate::clients::create_producer(&producer_config).await?;

    let mut results = Vec::with_capacity(config.repeat_times as usize);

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
            let send_mode = mode;

            let handle = tokio::spawn(async move {
                match send_mode {
                    ProducerMode::Single => {
                        // send_direct: immediate send, wait for broker ack
                        let mut failures = 0;
                        for (count, content) in cache_clone.iter().take(thread_message_count).enumerate() {
                            let partition = Some(count as i32 % partition_count as i32);
                            if let Err(e) = producer_clone.send_direct(&topic, partition, &content, &[]).await {
                                failures += 1;
                                eprintln!("Send error: {}", e);
                            }
                        }
                        failure_counter_clone.fetch_add(failures, std::sync::atomic::Ordering::Relaxed);
                    }
                    ProducerMode::Batch => {
                        // send_batch: buffer only, no per-record ack.
                        // Outer flush() after all threads ensures delivery.
                        let mut failures = 0;
                        let mut batch: Vec<(Option<i32>, Vec<u8>, Vec<u8>)> =
                            Vec::with_capacity(thread_message_count);
                        for (count, content) in cache_clone.iter().take(thread_message_count).enumerate() {
                            let partition = count as i32 % partition_count as i32;
                            batch.push((Some(partition), content.to_vec(), Vec::new()));
                        }
                        match producer_clone.send_batch(&topic, &batch).await {
                            Ok(n) if n == batch.len() => {}
                            Ok(n) => failures += batch.len() - n,
                            Err(e) => {
                                failures += batch.len();
                                eprintln!("Send batch error: {}", e);
                            }
                        }
                        failure_counter_clone.fetch_add(failures, std::sync::atomic::Ordering::Relaxed);
                    }
                }
            });
            handles.push(handle);
        }

        for handle in handles {
            handle.await?;
        }

        producer.flush().await?;

        let duration = start_time.elapsed();
        let failure_count = failure_counter.load(std::sync::atomic::Ordering::Relaxed);

        let run_num = i + 1;
        let label = format!("[{}/{}] Produced ({})", run_num, config.repeat_times, mode);
        print_single_run(
            config.message_count as u64,
            (config.message_count * config.message_size) as u64,
            duration,
            failure_count as u64,
            &label,
        );

        results.push(RunResult::new(
            &client_type.to_string(),
            "producer",
            &config.topic,
            duration,
            config.message_count as u64,
            (config.message_count * config.message_size) as u64,
            failure_count as u64,
        ));

        if i != config.repeat_times - 1 {
            println!("  Pausing for {} seconds...", config.repeat_pause);
            tokio::time::sleep(Duration::from_secs(config.repeat_pause)).await;
        }
    }

    if config.repeat_times > 1 {
        let total_dur: Duration = results.iter().map(|r| Duration::from_secs_f64(r.duration_secs)).sum();
        let total_msgs: u64 = results.iter().map(|r| r.total_messages).sum();
        let total_bytes: u64 = results.iter().map(|r| r.total_bytes).sum();
        print_single_run(
            total_msgs,
            total_bytes,
            total_dur,
            results.iter().map(|r| r.failures).sum(),
            &format!("Average across runs ({})", mode),
        );
    }

    Ok(results)
}
