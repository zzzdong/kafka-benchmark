use crate::units::{Bytes, Messages, Rate, Seconds};
use serde::Serialize;
use std::time::Duration;

/// Single run result for producer or consumer
#[derive(Debug, Clone, Serialize)]
pub struct RunResult {
    pub client: String,
    pub role: String, // "producer" | "consumer"
    pub scenario: String,
    pub duration_secs: f64,
    pub total_messages: u64,
    pub total_bytes: u64,
    pub failures: u64,
    pub message_rate: f64, // msgs/s
    pub throughput: f64,   // bytes/s
    pub avg_latency_ms: Option<f64>,
    pub p50_latency_ms: Option<f64>,
    pub p99_latency_ms: Option<f64>,
    pub max_latency_ms: Option<f64>,
    pub verification: Option<VerificationResult>,
}

/// Verification check result
#[derive(Debug, Clone, Serialize)]
pub struct VerificationResult {
    pub expected_messages: u64,
    pub received_messages: u64,
    pub missing_count: u64,
    pub duplicate_count: u64,
    pub out_of_order_count: u64,
    pub payload_corrupt_count: u64,
    pub all_match: bool,
}

/// Group of runs for one scenario on one client
#[derive(Debug, Clone, Serialize)]
pub struct ClientScenarioReport {
    pub client: String,
    pub role: String,
    pub scenario: String,
    pub runs: Vec<RunResult>,
    pub avg_message_rate: f64,
    pub avg_throughput: f64,
    pub min_message_rate: f64,
    pub max_message_rate: f64,
    pub stddev_message_rate: f64,
    pub total_failures: u64,
    pub verification: Option<VerificationResult>,
}

/// Full comparison report between two clients
#[derive(Debug, Clone, Serialize)]
pub struct ComparisonReport {
    pub scenario: String,
    pub role: String,
    pub client_a: ClientScenarioReport,
    pub client_b: ClientScenarioReport,
    pub rate_diff_pct: f64, // (b - a) / a * 100
    pub throughput_diff_pct: f64,
    pub winner: String,
}

/// Multi-scenario comparison
#[derive(Debug, Clone, Serialize)]
pub struct FullReport {
    pub timestamp: String,
    pub config_file: String,
    pub comparisons: Vec<ComparisonReport>,
}

// ─── Builder ────────────────────────────────────────────────────────────────

impl RunResult {
    pub fn new(
        client: &str,
        role: &str,
        scenario: &str,
        duration: Duration,
        total_messages: u64,
        total_bytes: u64,
        failures: u64,
    ) -> Self {
        let secs = duration.as_secs_f64();
        Self {
            client: client.to_string(),
            role: role.to_string(),
            scenario: scenario.to_string(),
            duration_secs: secs,
            total_messages,
            total_bytes,
            failures,
            message_rate: total_messages as f64 / secs,
            throughput: total_bytes as f64 / secs,
            avg_latency_ms: None,
            p50_latency_ms: None,
            p99_latency_ms: None,
            max_latency_ms: None,
            verification: None,
        }
    }

    #[allow(dead_code)]
    pub fn with_latency(mut self, avg: f64, p50: f64, p99: f64, max: f64) -> Self {
        self.avg_latency_ms = Some(avg);
        self.p50_latency_ms = Some(p50);
        self.p99_latency_ms = Some(p99);
        self.max_latency_ms = Some(max);
        self
    }

    pub fn with_verification(mut self, v: VerificationResult) -> Self {
        self.verification = Some(v);
        self
    }
}

impl ClientScenarioReport {
    pub fn from_runs(client: &str, role: &str, scenario: &str, runs: Vec<RunResult>) -> Self {
        let count = runs.len() as f64;
        let rates: Vec<f64> = runs.iter().map(|r| r.message_rate).collect();
        let throughputs: Vec<f64> = runs.iter().map(|r| r.throughput).collect();
        let avg_rate = rates.iter().sum::<f64>() / count;
        let avg_tp = throughputs.iter().sum::<f64>() / count;
        let min_rate = rates.iter().cloned().fold(f64::MAX, f64::min);
        let max_rate = rates.iter().cloned().fold(f64::MIN, f64::max);
        let variance = rates.iter().map(|v| (v - avg_rate).powi(2)).sum::<f64>() / count;
        let total_failures = runs.iter().map(|r| r.failures).sum();

        // Merge verification: use first available
        let verification = runs.iter().find_map(|r| r.verification.clone());

        Self {
            client: client.to_string(),
            role: role.to_string(),
            scenario: scenario.to_string(),
            runs,
            avg_message_rate: avg_rate,
            avg_throughput: avg_tp,
            min_message_rate: min_rate,
            max_message_rate: max_rate,
            stddev_message_rate: variance.sqrt(),
            total_failures,
            verification,
        }
    }
}

// ─── Display ────────────────────────────────────────────────────────────────

impl std::fmt::Display for RunResult {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        let time = Seconds(Duration::from_secs_f64(self.duration_secs));
        let msgs = Messages(self.total_messages as f64);
        let rate = Rate::new(Messages(self.message_rate), Duration::from_secs(1));
        let tp = Rate::new(Bytes(self.throughput), Duration::from_secs(1));

        write!(
            f,
            "  {} {} | {} in {} | {} msg/s | {}",
            self.client, self.role, msgs, time, rate, tp,
        )?;

        if self.failures > 0 {
            write!(f, " | WARN: {} failures", self.failures)?;
        }

        if let Some(ref v) = self.verification {
            if !v.all_match {
                write!(
                    f,
                    " | VERIFY FAIL: missing={} dup={} ooo={} corrupt={}",
                    v.missing_count,
                    v.duplicate_count,
                    v.out_of_order_count,
                    v.payload_corrupt_count
                )?;
            } else {
                write!(f, " | verify OK")?;
            }
        }

        if let Some(avg_lat) = self.avg_latency_ms {
            write!(
                f,
                " | lat avg={:.1}ms p50={:.1}ms p99={:.1}ms max={:.1}ms",
                avg_lat,
                self.p50_latency_ms.unwrap_or(0.0),
                self.p99_latency_ms.unwrap_or(0.0),
                self.max_latency_ms.unwrap_or(0.0),
            )?;
        }

        writeln!(f)
    }
}

impl std::fmt::Display for ClientScenarioReport {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        writeln!(
            f,
            "── {} {} (scenario: {}) ──",
            self.client, self.role, self.scenario
        )?;
        for (i, run) in self.runs.iter().enumerate() {
            write!(f, "  [{}/{}] ", i + 1, self.runs.len())?;
            write!(f, "{}", run)?;
        }
        if self.runs.len() > 1 {
            writeln!(
                f,
                "  avg: {:.0} msg/s | {:.0} B/s | min={:.0} max={:.0} σ={:.0}",
                self.avg_message_rate,
                self.avg_throughput,
                self.min_message_rate,
                self.max_message_rate,
                self.stddev_message_rate
            )?;
        }
        if self.total_failures > 0 {
            writeln!(
                f,
                "  WARN: total {} failures across all runs",
                self.total_failures
            )?;
        }
        Ok(())
    }
}

impl std::fmt::Display for ComparisonReport {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        writeln!(f, "═══════════════════════════════════════════")?;
        writeln!(f, "  Comparison: {} {}", self.scenario, self.role)?;
        writeln!(f, "═══════════════════════════════════════════")?;
        write!(f, "{}", self.client_a)?;
        writeln!(f)?;
        write!(f, "{}", self.client_b)?;
        writeln!(f, "── Summary ──")?;
        writeln!(
            f,
            "  {}: {:.0} msg/s | {:.0} B/s",
            self.client_a.client, self.client_a.avg_message_rate, self.client_a.avg_throughput
        )?;
        writeln!(
            f,
            "  {}: {:.0} msg/s | {:.0} B/s",
            self.client_b.client, self.client_b.avg_message_rate, self.client_b.avg_throughput
        )?;
        writeln!(
            f,
            "  Diff: {:.1}% msg/s | {:.1}% B/s",
            self.rate_diff_pct, self.throughput_diff_pct
        )?;
        writeln!(f, "  Winner: {} ⭐", self.winner)?;
        if let Some(ref v) = self.client_a.verification {
            if v.all_match {
                writeln!(f, "  Verification: {} ✓", self.client_a.client)?;
            } else {
                writeln!(
                    f,
                    "  Verification: {} ✗ (missing={})",
                    self.client_a.client, v.missing_count
                )?;
            }
        }
        if let Some(ref v) = self.client_b.verification {
            if v.all_match {
                writeln!(f, "  Verification: {} ✓", self.client_b.client)?;
            } else {
                writeln!(
                    f,
                    "  Verification: {} ✗ (missing={})",
                    self.client_b.client, v.missing_count
                )?;
            }
        }
        Ok(())
    }
}

impl std::fmt::Display for FullReport {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        for cmp in &self.comparisons {
            write!(f, "{}", cmp)?;
            writeln!(f)?;
        }
        Ok(())
    }
}

// ─── Output helpers ─────────────────────────────────────────────────────────

/// Print a simple run result to stdout (original-style output)
pub fn print_run_header(role: &str, client: &str, scenario: &str) {
    println!("─── {} {} | scenario: {} ───", role, client, scenario);
}

pub fn print_single_run(
    total_messages: u64,
    total_bytes: u64,
    duration: Duration,
    failures: u64,
    label: &str,
) {
    let time = Seconds(duration);
    let msgs = Messages(total_messages as f64);
    let bytes = Bytes(total_bytes as f64);

    if failures != 0 {
        println!(
            "Warning: {} messages failed to deliver ({})",
            failures, label
        );
    }

    println!(
        "* {} {} ({}) in {} ({:.0} msg/s, {:.0} B/s)",
        label,
        msgs,
        bytes,
        time,
        msgs / time,
        bytes / time,
    );
}

// ─── JSON output ────────────────────────────────────────────────────────────

pub fn write_json_report(
    report: &FullReport,
    path: &str,
) -> Result<(), Box<dyn std::error::Error>> {
    let json = serde_json::to_string_pretty(report)?;
    std::fs::write(path, json)?;
    println!("Report saved to {}", path);
    Ok(())
}
