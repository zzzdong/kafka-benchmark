use clap::{Parser, Subcommand};

mod benchmark;
mod clients;
mod config;
mod content;
mod report;
mod units;
mod verify;

#[derive(Parser)]
#[command(
    name = "kafka-benchmark",
    version = "0.4.0",
    about = "A tool to benchmark Kafka clusters and compare client libraries"
)]
struct Cli {
    #[command(subcommand)]
    command: Commands,
}

#[derive(Subcommand)]
enum Commands {
    /// Run a single-client producer benchmark
    Producer {
        #[arg(long, default_value = "rdkafka")]
        client: clients::ClientType,

        #[arg(short = 'c', long, required = true)]
        config: String,

        #[arg(short = 's', long, required = true)]
        scenario: String,

        /// Producer mode: "single" (one-by-one) or "batch" (all at once)
        #[arg(long, default_value = "single")]
        mode: clients::ProducerMode,
    },

    /// Run a single-client consumer benchmark
    Consumer {
        #[arg(long, default_value = "rdkafka")]
        client: clients::ClientType,

        #[arg(short = 'c', long, required = true)]
        config: String,

        #[arg(short = 's', long, required = true)]
        scenario: String,

        /// Consumer mode: "assign" (direct, no group) or "group" (consumer group)
        #[arg(long, default_value = "assign")]
        mode: clients::ConsumerMode,
    },

    /// Compare both clients on the same producer scenario
    CompareProducer {
        #[arg(short = 'c', long, required = true)]
        config: String,

        #[arg(short = 's', long, required = true)]
        scenario: String,

        /// Producer mode: "single" (one-by-one) or "batch" (all at once)
        #[arg(long, default_value = "single")]
        mode: clients::ProducerMode,

        /// Save structured results to a JSON file
        #[arg(long)]
        json: Option<String>,
    },

    /// Compare both clients on the same consumer scenario
    CompareConsumer {
        #[arg(short = 'c', long, required = true)]
        config: String,

        #[arg(short = 's', long, required = true)]
        scenario: String,

        /// Consumer mode: "assign" (direct, no group) or "group" (consumer group)
        #[arg(long, default_value = "assign")]
        mode: clients::ConsumerMode,

        /// Save structured results to a JSON file
        #[arg(long)]
        json: Option<String>,
    },
}

#[tokio::main]
async fn main() -> Result<(), Box<dyn std::error::Error>> {
    env_logger::init();

    let cli = Cli::parse();

    match cli.command {
        Commands::Producer {
            client,
            config,
            scenario,
            mode,
        } => {
            let benchmark_config = config::ProducerBenchmark::from_file(&config);
            let scenario_config = benchmark_config
                .scenarios
                .get(&scenario)
                .expect("The specified scenario cannot be found");

            benchmark::producer::run(scenario_config, client, mode).await?;
        }

        Commands::Consumer {
            client,
            config,
            scenario,
            mode,
        } => {
            let benchmark_config = config::ConsumerBenchmark::from_file(&config);
            let scenario_config = benchmark_config
                .scenarios
                .get(&scenario)
                .expect("The specified scenario cannot be found");

            benchmark::consumer::run(scenario_config, client, mode).await?;
        }

        Commands::CompareProducer {
            config,
            scenario,
            mode,
            json,
        } => {
            let benchmark_config = config::ProducerBenchmark::from_file(&config);
            let scenario_config = benchmark_config
                .scenarios
                .get(&scenario)
                .expect("The specified scenario cannot be found");

            benchmark::compare::compare_producer(scenario_config, mode, json).await?;
        }

        Commands::CompareConsumer {
            config,
            scenario,
            mode,
            json,
        } => {
            let benchmark_config = config::ConsumerBenchmark::from_file(&config);
            let scenario_config = benchmark_config
                .scenarios
                .get(&scenario)
                .expect("The specified scenario cannot be found");

            benchmark::compare::compare_consumer(scenario_config, mode, json).await?;
        }
    }

    Ok(())
}
