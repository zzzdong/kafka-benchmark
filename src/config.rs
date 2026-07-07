use serde::{Deserialize, Serialize};
use std::collections::HashMap;
use std::fs::File;

fn or_expect<T: Clone>(first: &Option<T>, second: &Option<T>, name: &str) -> T {
    first
        .as_ref()
        .cloned()
        .or_else(|| second.clone())
        .unwrap_or_else(|| panic!("Missing configuration parameter: {}", name))
}

#[derive(Debug, Serialize, Deserialize)]
struct ProducerBenchmarkFileConfig {
    default: ProducerScenarioFileConfig,
    scenarios: HashMap<String, ProducerScenarioFileConfig>,
}

#[derive(Debug, Serialize, Deserialize)]
struct ProducerScenarioFileConfig {
    repeat_times: Option<u64>,
    repeat_pause: Option<u64>,
    threads: Option<usize>,
    message_size: Option<usize>,
    message_count: Option<usize>,
    topic: Option<String>,
    partition_count: Option<usize>,
    producer_config: Option<HashMap<String, String>>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct ProducerScenario {
    pub repeat_times: u64,
    pub repeat_pause: u64,
    pub threads: usize,
    pub message_size: usize,
    pub message_count: usize,
    pub topic: String,
    pub partition_count: usize,
    pub producer_config: HashMap<String, String>,
}

impl ProducerScenario {
    fn from_file_config(
        default: &ProducerScenarioFileConfig,
        scenario: &ProducerScenarioFileConfig,
    ) -> ProducerScenario {
        let mut producer_config = default.producer_config.clone().unwrap_or_default();
        if let Some(ref config) = scenario.producer_config {
            for (key, value) in config {
                producer_config.insert(key.clone(), value.clone());
            }
        }
        if producer_config.is_empty() {
            panic!("No producer configuration provided")
        }
        ProducerScenario {
            repeat_times: or_expect(
                &scenario.repeat_times,
                &default.repeat_times,
                "repeat_times",
            ),
            repeat_pause: or_expect(
                &scenario.repeat_pause,
                &default.repeat_pause,
                "repeat_pause",
            ),
            threads: or_expect(&scenario.threads, &default.threads, "threads"),
            message_size: or_expect(
                &scenario.message_size,
                &default.message_size,
                "message_size",
            ),
            message_count: or_expect(
                &scenario.message_count,
                &default.message_count,
                "message_count",
            ),
            topic: or_expect(&scenario.topic, &default.topic, "topic"),
            partition_count: scenario
                .partition_count
                .or(default.partition_count)
                .unwrap_or(3),
            producer_config,
        }
    }
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct ProducerBenchmark {
    pub scenarios: HashMap<String, ProducerScenario>,
}

impl ProducerBenchmark {
    pub fn from_file(path: &str) -> ProducerBenchmark {
        let input_file = File::open(path).expect("Failed to open configuration file");
        let raw_config: ProducerBenchmarkFileConfig =
            serde_yaml::from_reader(input_file).expect("Failed to parse configuration file");
        let defaults = raw_config.default;
        ProducerBenchmark {
            scenarios: raw_config
                .scenarios
                .into_iter()
                .map(|(name, scenario)| {
                    (
                        name,
                        ProducerScenario::from_file_config(&defaults, &scenario),
                    )
                })
                .collect(),
        }
    }
}

#[derive(Debug, Serialize, Deserialize)]
struct ConsumerBenchmarkFileConfig {
    default: ConsumerScenarioFileConfig,
    scenarios: HashMap<String, ConsumerScenarioFileConfig>,
}

#[derive(Debug, Serialize, Deserialize)]
struct ConsumerScenarioFileConfig {
    repeat_times: Option<u64>,
    repeat_pause: Option<u64>,
    message_limit: Option<i64>,
    topic: Option<String>,
    consumer_config: Option<HashMap<String, String>>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct ConsumerScenario {
    pub repeat_times: u64,
    pub repeat_pause: u64,
    pub message_limit: i64,
    pub topic: String,
    pub consumer_config: HashMap<String, String>,
}

impl ConsumerScenario {
    fn from_file_config(
        default: &ConsumerScenarioFileConfig,
        scenario: &ConsumerScenarioFileConfig,
    ) -> ConsumerScenario {
        let mut consumer_config = default.consumer_config.clone().unwrap_or_default();
        if let Some(ref config) = scenario.consumer_config {
            for (key, value) in config {
                consumer_config.insert(key.clone(), value.clone());
            }
        }
        if consumer_config.is_empty() {
            panic!("No consumer configuration provided")
        }
        ConsumerScenario {
            repeat_times: or_expect(
                &scenario.repeat_times,
                &default.repeat_times,
                "repeat_times",
            ),
            repeat_pause: or_expect(
                &scenario.repeat_pause,
                &default.repeat_pause,
                "repeat_pause",
            ),
            message_limit: or_expect(
                &scenario.message_limit,
                &default.message_limit,
                "message_limit",
            ),
            topic: or_expect(&scenario.topic, &default.topic, "topic"),
            consumer_config,
        }
    }
}

pub struct ConsumerBenchmark {
    pub scenarios: HashMap<String, ConsumerScenario>,
}

impl ConsumerBenchmark {
    pub fn from_file(path: &str) -> ConsumerBenchmark {
        let input_file = File::open(path).expect("Failed to open configuration file");
        let raw_config: ConsumerBenchmarkFileConfig =
            serde_yaml::from_reader(input_file).expect("Failed to parse configuration file");
        let defaults = raw_config.default;
        ConsumerBenchmark {
            scenarios: raw_config
                .scenarios
                .into_iter()
                .map(|(name, scenario)| {
                    (
                        name,
                        ConsumerScenario::from_file_config(&defaults, &scenario),
                    )
                })
                .collect(),
        }
    }
}
