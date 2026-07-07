#!/bin/bash
set -o pipefail

RED='\033[0;31m'
GREEN='\033[0;32m'
YELLOW='\033[1;33m'
BLUE='\033[0;34m'
NC='\033[0m'

BENCHMARK_BIN="./target/release/kafka-benchmark"
PRODUCER_CONFIG="config/quick_producer.yaml"
CONSUMER_CONFIG="config/quick_consumer.yaml"
SCENARIOS=("quick_10B" "quick_1KB" "quick_10KB")
CLIENTS=("rdkafka" "kafka_client")
BOOTSTRAP_SERVERS="localhost:9092"
KAFKA_TOPICS_SH="/usr/bin/kafka-topics.sh"

# Round counter for group ID uniqueness across multiple runs
ROUND=1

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

get_topic() {
    local scenario=$1
    grep -A5 "  $scenario:" "$PRODUCER_CONFIG" | grep "topic:" | sed 's/.*topic: //'
}

# Run a single consumer test with randomized order
run_consumer_test() {
    local mode=$1
    local scenario=$2
    local topic=$3

    # Randomize client order: if $RANDOM is even, rdkafka first; else kafka_client first
    local first second
    if [ $((RANDOM % 2)) -eq 0 ]; then
        first="rdkafka"
        second="kafka_client"
    else
        first="kafka_client"
        second="rdkafka"
    fi

    echo -e "${BLUE}Order: ${YELLOW}$first${BLUE} first, then ${YELLOW}$second${NC}"

    for client in "$first" "$second"; do
        local config_file="$CONSUMER_CONFIG"
        # Use unique group ID for each client in group mode to avoid offset interference
        if [ "$mode" = "group" ]; then
            local tmp_config="/tmp/consumer_${scenario}_${client}_r${ROUND}.yaml"
            local group_id="benchmark_${client}_r${ROUND}"
            sed "s/group\.id:.*/group.id: '$group_id'/" "$CONSUMER_CONFIG" > "$tmp_config"
            config_file="$tmp_config"
        fi

        echo ""
        echo -e "${GREEN}  [$mode] $client...${NC}"
        echo ""

        local start_time
        start_time=$(date +%s)

        timeout 60 $BENCHMARK_BIN consumer --client "$client" --config "$config_file" --scenario "$scenario" --mode "$mode" 2>&1

        local exit_code=$?
        local end_time
        end_time=$(date +%s)
        local elapsed=$((end_time - start_time))

        echo ""
        if [ $exit_code -eq 0 ]; then
            echo -e "${GREEN}  ✓ $client ($mode) completed in ${YELLOW}$elapsed${GREEN}s${NC}"
        elif [ $exit_code -eq 124 ]; then
            echo -e "${RED}  ✗ $client ($mode) timed out (${YELLOW}$elapsed${RED}s)${NC}"
        else
            echo -e "${RED}  ✗ $client ($mode) failed with exit $exit_code (${YELLOW}$elapsed${RED}s)${NC}"
        fi
        echo ""
        sleep 1
    done

    ROUND=$((ROUND + 1))
}

# ── Main ──

echo -e "${YELLOW}====================================================${NC}"
echo -e "${YELLOW}   Kafka Client Benchmark — Full Comparison${NC}"
echo -e "${YELLOW}====================================================${NC}"
echo ""

echo -e "${GREEN}[1] Building release binary...${NC}"
if ! cargo build --release 2>&1 | grep -q "Finished"; then
    echo -e "${RED}Build failed!${NC}"
    exit 1
fi
echo -e "${GREEN}    Done!${NC}"
echo ""

cleanup_all_topics

for scenario in "${SCENARIOS[@]}"; do
    topic=$(get_topic "$scenario")
    echo ""
    echo -e "${YELLOW}════════════════════════════════════════════════${NC}"
    echo -e "${YELLOW}  Scenario: $scenario ($topic)${NC}"
    echo -e "${YELLOW}════════════════════════════════════════════════${NC}"
    echo ""

    # ── Produce data ──
    echo -e "${GREEN}[Produce] Creating test data with rdkafka...${NC}"
    timeout 30 $BENCHMARK_BIN producer --client rdkafka --config "$PRODUCER_CONFIG" --scenario "$scenario" 2>&1
    echo ""
    sleep 2

    # ── Assign mode ──
    echo -e "${BLUE}━━━ Consumer Mode: assign ━━━${NC}"
    run_consumer_test "assign" "$scenario" "$topic"

    # ── Group mode: re-produce data for fresh start ──
    echo -e "${BLUE}━━━ Consumer Mode: group ━━━${NC}"
    delete_topic "$topic"
    sleep 1
    echo -e "${GREEN}[Produce] Re-creating test data for group mode...${NC}"
    timeout 30 $BENCHMARK_BIN producer --client rdkafka --config "$PRODUCER_CONFIG" --scenario "$scenario" 2>&1
    echo ""
    sleep 2

    run_consumer_test "group" "$scenario" "$topic"
done

echo -e "${YELLOW}====================================================${NC}"
echo -e "${YELLOW}  Benchmark completed!${NC}"
echo -e "${YELLOW}====================================================${NC}"
