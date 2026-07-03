use crate::benchmark;
use crate::clients::{ClientType, ConsumerMode, ProducerMode};
use crate::config::{ConsumerScenario, ProducerScenario};
use crate::report::{
    ClientScenarioReport, ComparisonReport, FullReport, write_json_report,
};

/// Run the same producer scenario on both clients and compare results.
pub async fn compare_producer(
    config: &ProducerScenario,
    mode: ProducerMode,
    json_output: Option<String>,
) -> Result<(), Box<dyn std::error::Error>> {
    println!(
        "\n═══════════════════════════════════════════\n\
         Compare Producer: {} ({}B, {} msgs, {} threads, mode: {})\n\
         ═══════════════════════════════════════════\n",
        config.topic, config.message_size, config.message_count, config.threads, mode,
    );

    // Run rdkafka first
    println!("\n─── rdkafka (mode: {}) ───\n", mode);
    let rdkafka_results = benchmark::producer::run(config, ClientType::RdKafka, mode).await?;

    // Small pause between runs
    tokio::time::sleep(std::time::Duration::from_secs(5)).await;

    // Run kafka_client
    println!("\n─── kafka_client (mode: {}) ───\n", mode);
    let kc_results = benchmark::producer::run(config, ClientType::KafkaClient, mode).await?;

    // Build report
    let report_a = ClientScenarioReport::from_runs(
        "rdkafka",
        "producer",
        &config.topic,
        rdkafka_results,
    );
    let report_b = ClientScenarioReport::from_runs(
        "kafka_client",
        "producer",
        &config.topic,
        kc_results,
    );

    let rate_diff = if report_a.avg_message_rate > 0.0 {
        (report_b.avg_message_rate - report_a.avg_message_rate) / report_a.avg_message_rate * 100.0
    } else {
        0.0
    };
    let tp_diff = if report_a.avg_throughput > 0.0 {
        (report_b.avg_throughput - report_a.avg_throughput) / report_a.avg_throughput * 100.0
    } else {
        0.0
    };
    let winner = if report_b.avg_message_rate > report_a.avg_message_rate {
        "kafka_client"
    } else {
        "rdkafka"
    };

    let comparison = ComparisonReport {
        scenario: config.topic.clone(),
        role: "producer".to_string(),
        client_a: report_a,
        client_b: report_b,
        rate_diff_pct: rate_diff,
        throughput_diff_pct: tp_diff,
        winner: winner.to_string(),
    };

    let full_report = FullReport {
        timestamp: chrono_now(),
        config_file: String::new(),
        comparisons: vec![comparison],
    };

    println!("\n{}", full_report);

    if let Some(path) = json_output {
        write_json_report(&full_report, &path)?;
    }

    Ok(())
}

/// Run the same consumer scenario on both clients and compare results.
pub async fn compare_consumer(
    config: &ConsumerScenario,
    mode: ConsumerMode,
    json_output: Option<String>,
) -> Result<(), Box<dyn std::error::Error>> {
    println!(
        "\n═══════════════════════════════════════════\n\
         Compare Consumer: {} (limit {} msgs, mode: {})\n\
         ═══════════════════════════════════════════\n",
        config.topic, config.message_limit, mode,
    );

    // Run rdkafka first
    println!("\n─── rdkafka (mode: {}) ───\n", mode);
    let rdkafka_results = benchmark::consumer::run(config, ClientType::RdKafka, mode).await?;

    // Small pause between runs
    tokio::time::sleep(std::time::Duration::from_secs(3)).await;

    // Run kafka_client
    println!("\n─── kafka_client (mode: {}) ───\n", mode);
    let kc_results = benchmark::consumer::run(config, ClientType::KafkaClient, mode).await?;

    // Build report
    let report_a = ClientScenarioReport::from_runs(
        "rdkafka",
        "consumer",
        &config.topic,
        rdkafka_results,
    );
    let report_b = ClientScenarioReport::from_runs(
        "kafka_client",
        "consumer",
        &config.topic,
        kc_results,
    );

    let rate_diff = if report_a.avg_message_rate > 0.0 {
        (report_b.avg_message_rate - report_a.avg_message_rate) / report_a.avg_message_rate * 100.0
    } else {
        0.0
    };
    let tp_diff = if report_a.avg_throughput > 0.0 {
        (report_b.avg_throughput - report_a.avg_throughput) / report_a.avg_throughput * 100.0
    } else {
        0.0
    };
    let winner = if report_b.avg_message_rate > report_a.avg_message_rate {
        "kafka_client"
    } else {
        "rdkafka"
    };

    let comparison = ComparisonReport {
        scenario: config.topic.clone(),
        role: "consumer".to_string(),
        client_a: report_a,
        client_b: report_b,
        rate_diff_pct: rate_diff,
        throughput_diff_pct: tp_diff,
        winner: winner.to_string(),
    };

    let full_report = FullReport {
        timestamp: chrono_now(),
        config_file: String::new(),
        comparisons: vec![comparison],
    };

    println!("\n{}", full_report);

    if let Some(path) = json_output {
        write_json_report(&full_report, &path)?;
    }

    Ok(())
}

fn chrono_now() -> String {
    // Simple timestamp without external dependency
    let now = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .unwrap_or_default();
    let secs = now.as_secs();
    let days = secs / 86400;
    let time_secs = secs % 86400;
    let hours = time_secs / 3600;
    let minutes = (time_secs % 3600) / 60;
    let seconds = time_secs % 60;

    // Approximate date from Unix epoch days
    let mut y = 1970i64;
    let mut remaining_days = days as i64;
    loop {
        let days_in_year = if is_leap(y) { 366 } else { 365 };
        if remaining_days < days_in_year {
            break;
        }
        remaining_days -= days_in_year;
        y += 1;
    }
    let months_days: &[i64] = if is_leap(y) {
        &[31, 29, 31, 30, 31, 30, 31, 31, 30, 31, 30, 31]
    } else {
        &[31, 28, 31, 30, 31, 30, 31, 31, 30, 31, 30, 31]
    };
    let mut m = 1;
    for &md in months_days {
        if remaining_days < md {
            break;
        }
        remaining_days -= md;
        m += 1;
    }
    let d = remaining_days + 1;

    format!(
        "{:04}-{:02}-{:02}T{:02}:{:02}:{:02}Z",
        y, m, d, hours, minutes, seconds
    )
}

fn is_leap(year: i64) -> bool {
    (year % 4 == 0 && year % 100 != 0) || year % 400 == 0
}
