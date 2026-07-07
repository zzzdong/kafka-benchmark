use crate::clients::{ClientType, ConsumerConfig, ConsumerMode};
use crate::config::ConsumerScenario;
use crate::report::{RunResult, print_run_header, print_single_run};
use crate::verify;
use std::time::{Duration, Instant};

/// Run a single consumer benchmark.
/// Captures all message payloads for optional verification.
pub async fn run(
    config: &ConsumerScenario,
    client_type: ClientType,
    mode: ConsumerMode,
) -> Result<Vec<RunResult>, Box<dyn std::error::Error>> {
    let consumer_config = ConsumerConfig {
        client_type,
        config: config.consumer_config.clone(),
        topic: config.topic.clone(),
        message_limit: config.message_limit,
        mode,
    };
    // Log which mode we're using
    print_run_header("consumer", &client_type.to_string(), &config.topic);
    println!("  mode: {}", mode);

    print_run_header("consumer", &client_type.to_string(), &config.topic);
    println!(
        "  repeat {} times, {}s pause, limit {} msgs",
        config.repeat_times, config.repeat_pause, config.message_limit,
    );

    let mut results = Vec::with_capacity(config.repeat_times as usize);

    for run_idx in 0..config.repeat_times {
        let consumer = crate::clients::create_consumer(&consumer_config).await?;
        consumer.subscribe(&[&config.topic]).await?;

        // Delay to let the consumer join the group / seek to beginning
        tokio::time::sleep(Duration::from_millis(500)).await;

        let limit = if config.message_limit < 0 {
            u64::MAX
        } else {
            config.message_limit as u64
        };

        let mut messages: u64 = 0;
        let mut bytes: u64 = 0;
        let mut first_received = false;
        let mut received_payloads: Vec<Vec<u8>> = Vec::new();
        let start_time = Instant::now();

        while messages < limit {
            match tokio::time::timeout(Duration::from_secs(3), consumer.next_message()).await {
                Ok(Ok(None)) => break,
                Ok(Ok(Some(msg))) => {
                    if !first_received {
                        first_received = true;
                    }
                    messages += 1;
                    bytes += msg.payload.len() as u64 + msg.key.len() as u64;
                    received_payloads.push(msg.payload);
                }
                Ok(Err(e)) => {
                    eprintln!("Consumer error: {}", e);
                }
                Err(_) => {
                    eprintln!(
                        "⚠ Consumer timeout: no message for 3 seconds (got {}/{})",
                        messages, limit
                    );
                    break;
                }
            }
        }

        consumer.commit().await?;

        let duration = start_time.elapsed();

        // Verification
        let verification = if messages > 0 && verify::has_sequence_number(&received_payloads[0]) {
            let outcome = verify::collect_seq_nums(&received_payloads);
            // Use message_limit as expected count if set, otherwise use actual count.
            // This verifies we received exactly the expected set of sequence numbers
            // (only meaningful when consuming the entire produced set).
            let expected = if config.message_limit > 0 {
                config.message_limit as u64
            } else {
                messages
            };
            let allow_missing = config.message_limit <= 0;
            let (missing, dup, ooo, corrupt, all_ok) =
                verify::verify_sequence_integrity(&outcome.received_seqs, expected, allow_missing);
            Some(crate::report::VerificationResult {
                expected_messages: expected,
                received_messages: outcome.received_seqs.len() as u64,
                missing_count: missing,
                duplicate_count: dup,
                out_of_order_count: ooo,
                payload_corrupt_count: corrupt,
                all_match: all_ok,
            })
        } else {
            None
        };

        // Report this run
        let label = format!("[{}/{}] Consumed", run_idx + 1, config.repeat_times);
        print_single_run(messages, bytes, duration, 0, &label);

        let mut run_result = RunResult::new(
            &client_type.to_string(),
            "consumer",
            &config.topic,
            duration,
            messages,
            bytes,
            0,
        );
        if let Some(v) = verification {
            if !v.all_match {
                let min_seq = received_payloads
                    .iter()
                    .filter_map(|p| verify::extract_seq_num(p))
                    .min()
                    .unwrap_or(0);
                let max_seq = received_payloads
                    .iter()
                    .filter_map(|p| verify::extract_seq_num(p))
                    .max()
                    .unwrap_or(0);
                println!(
                    "  ⚠ Verification: missing={}, dup={}, ooo={}, corrupt={} | seq range: {}..={}",
                    v.missing_count,
                    v.duplicate_count,
                    v.out_of_order_count,
                    v.payload_corrupt_count,
                    min_seq,
                    max_seq
                );
            } else {
                println!("  ✓ Verification passed: all {} messages valid", messages);
            }
            run_result = run_result.with_verification(v);
        }
        results.push(run_result);

        if run_idx != config.repeat_times - 1 {
            println!("  Pausing for {} seconds...", config.repeat_pause);
            tokio::time::sleep(Duration::from_secs(config.repeat_pause)).await;
        }
    }

    // Print average if multiple runs
    if config.repeat_times > 1 {
        let total_dur: Duration = results
            .iter()
            .map(|r| Duration::from_secs_f64(r.duration_secs))
            .sum();
        let total_msgs: u64 = results.iter().map(|r| r.total_messages).sum();
        let total_bytes: u64 = results.iter().map(|r| r.total_bytes).sum();
        print_single_run(total_msgs, total_bytes, total_dur, 0, "Average across runs");
    }

    Ok(results)
}
