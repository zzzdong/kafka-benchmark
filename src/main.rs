use clap::{Parser, Subcommand};
use env_logger;

mod benchmark;
mod clients;
mod config;
mod content;
mod units;

#[derive(Parser)]
#[command(name = "kafka-benchmark", version = "0.3.0", about = "A tool to benchmark Kafka clusters")]
struct Cli {
    #[command(subcommand)]
    command: Commands,
}

#[derive(Subcommand)]
enum Commands {
    Producer {
        #[arg(long, default_value = "rdkafka")]
        client: clients::ClientType,
        
        #[arg(short = 'c', long, required = true)]
        config: String,
        
        #[arg(short = 's', long, required = true)]
        scenario: String,
    },
    
    Consumer {
        #[arg(long, default_value = "rdkafka")]
        client: clients::ClientType,
        
        #[arg(short = 'c', long, required = true)]
        config: String,
        
        #[arg(short = 's', long, required = true)]
        scenario: String,
    },
}

#[tokio::main]
async fn main() -> Result<(), Box<dyn std::error::Error>> {
    env_logger::init();
    
    let cli = Cli::parse();
    
    match cli.command {
        Commands::Producer { client, config, scenario } => {
            let benchmark_config = config::ProducerBenchmark::from_file(&config);
            let scenario_config = benchmark_config
                .scenarios
                .get(&scenario)
                .expect("The specified scenario cannot be found");
            
            benchmark::producer::run(scenario_config, client).await?;
        }
        
        Commands::Consumer { client, config, scenario } => {
            let benchmark_config = config::ConsumerBenchmark::from_file(&config);
            let scenario_config = benchmark_config
                .scenarios
                .get(&scenario)
                .expect("The specified scenario cannot be found");
            
            benchmark::consumer::run(scenario_config, client).await?;
        }
    }
    
    Ok(())
}