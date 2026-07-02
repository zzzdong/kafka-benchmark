#!/bin/bash
set -o pipefail

RED='\033[0;31m'
GREEN='\033[0;32m'
YELLOW='\033[1;33m'
NC='\033[0m'

BENCHMARK_BIN="./target/release/kafka-benchmark"
PRODUCER_CONFIG="config/quick_producer.yaml"
CONSUMER_CONFIG="config/quick_consumer.yaml"
SCENARIOS=("quick_10B" "quick_1KB" "quick_10KB")
CLIENTS=("rdkafka" "kafka_client")
BOOTSTRAP_SERVERS="localhost:9092"
KAFKA_TOPICS_SH="/usr/bin/kafka-topics.sh"

delete_topic() {
    local topic=$1
    echo -n "  Deleting topic '$topic'..."
    
    if [ -x "$KAFKA_TOPICS_SH" ]; then
        $KAFKA_TOPICS_SH --delete --topic "$topic" --bootstrap-server "$BOOTSTRAP_SERVERS" >/dev/null 2>&1
        if [ $? -eq 0 ]; then
            echo -e "${GREEN} done${NC}"
        else
            echo -e "${YELLOW} already deleted${NC}"
        fi
    else
        echo -e "${RED} kafka-topics.sh not found${NC}"
    fi
}

cleanup_all_topics() {
    echo -e "${YELLOW}Cleaning up existing topics...${NC}"
    for scenario in "${SCENARIOS[@]}"; do
        topic=$(grep -A5 "  $scenario:" "$PRODUCER_CONFIG" | grep "topic:" | sed 's/.*topic: //')
        if [ -n "$topic" ]; then
            delete_topic "$topic"
        fi
    done
    sleep 2
    echo ""
}

echo -e "${YELLOW}===========================================${NC}"
echo -e "${YELLOW} Kafka Client Benchmark Comparison${NC}"
echo -e "${YELLOW}===========================================${NC}"
echo ""

echo -e "${GREEN}1. Building release binary...${NC}"
if ! cargo build --release 2>&1 | grep -q "Finished"; then
    echo -e "${RED}Build failed!${NC}"
    exit 1
fi
echo -e "${GREEN}   Done!${NC}"
echo ""

echo -e "${GREEN}2. Checking Kafka connectivity...${NC}"
if timeout 3 bash -c "exec 3<>/dev/tcp/localhost/9092 2>/dev/null && exec 3>&-"; then
    echo -e "${GREEN}   Kafka is reachable${NC}"
else
    echo -e "${YELLOW}   Warning: Could not verify Kafka connectivity${NC}"
    echo -e "${YELLOW}   Proceeding anyway...${NC}"
fi
echo ""

cleanup_all_topics

for scenario in "${SCENARIOS[@]}"; do
    echo -e "${YELLOW}===========================================${NC}"
    echo -e "${YELLOW} Scenario: $scenario${NC}"
    echo -e "${YELLOW}===========================================${NC}"
    echo ""

    echo -e "${GREEN}Step 1: Producing test data with rdkafka...${NC}"
    timeout 60 $BENCHMARK_BIN producer --client rdkafka --config "$PRODUCER_CONFIG" --scenario "$scenario" 2>&1
    echo ""
    sleep 2

    echo -e "${GREEN}Step 2: Consumer benchmark${NC}"
    echo ""
    
    for client in "${CLIENTS[@]}"; do
        echo -e "${GREEN}Running consumer with ${YELLOW}$client${GREEN}...${NC}"
        echo ""
        
        start_time=$(date +%s)
        
        timeout 60 $BENCHMARK_BIN consumer --client "$client" --config "$CONSUMER_CONFIG" --scenario "$scenario" 2>&1
        
        exit_code=$?
        end_time=$(date +%s)
        elapsed=$((end_time - start_time))
        
        echo ""
        if [ $exit_code -eq 0 ]; then
            echo -e "${GREEN}✓ $client completed in ${YELLOW}$elapsed${GREEN} seconds${NC}"
        elif [ $exit_code -eq 124 ]; then
            echo -e "${RED}✗ $client timed out (${YELLOW}$elapsed${RED} seconds)${NC}"
        else
            echo -e "${RED}✗ $client failed with exit code $exit_code (took ${YELLOW}$elapsed${RED} seconds)${NC}"
        fi
        
        echo ""
        
        sleep 2
    done
    
    echo ""
done

echo -e "${YELLOW}===========================================${NC}"
echo -e "${YELLOW} Benchmark completed!${NC}"
echo -e "${YELLOW}===========================================${NC}"