#!/bin/bash

# Tinystream Benchmark
echo "=========================================="
echo "            Tinystream Benchmark"
echo "=========================================="
echo ""

HOST="localhost"
PORT="9092"
TOPIC="benchmark"
MESSAGES=1000

find_process() {
    pgrep -f "tinykafka|tinystream|target/debug/tinykafka|target/release/tinykafka" | head -1
}

if ! nc -z $HOST $PORT 2>/dev/null; then
    echo "[ERROR] Server not running on $HOST:$PORT"
    echo "        Start with: cargo run --release"
    exit 1
fi

echo "[OK] Server running"
echo ""

echo "[TOPICS]"
if [ -d "data" ]; then
    for topic in $(ls -d data/*/ 2>/dev/null | sed 's/data\///' | sed 's/\/$//'); do
        partitions=$(ls -d data/$topic/partition_*/ 2>/dev/null | wc -l)
        echo "  $topic: $partitions partition(s)"
    done
else
    echo "  No topics found"
fi
echo ""

echo "[PRODUCE]"
start=$(date +%s%N)
for i in $(seq 1 $MESSAGES); do
    echo "{\"type\":\"Produce\",\"topic\":\"$TOPIC\",\"key\":\"key$i\",\"value\":\"message$i\"}" | nc -N $HOST $PORT > /dev/null 2>&1
done
end=$(date +%s%N)
duration=$((($end - $start) / 1000000))
throughput=$((MESSAGES * 1000 / duration))
echo "  $MESSAGES messages in ${duration}ms = ${throughput} msg/sec"
echo ""

echo "[CONSUME]"
start=$(date +%s%N)
for i in $(seq 0 $((MESSAGES - 1))); do
    echo "{\"type\":\"Consume\",\"topic\":\"$TOPIC\",\"partition\":0,\"offset\":$i}" | nc -N $HOST $PORT > /dev/null 2>&1
done
end=$(date +%s%N)
duration=$((($end - $start) / 1000000))
throughput=$((MESSAGES * 1000 / duration))
echo "  $MESSAGES messages in ${duration}ms = ${throughput} msg/sec"
echo ""

echo "[LATENCY]"
latencies=()
for i in $(seq 1 100); do
    start=$(date +%s%N)
    echo "{\"type\":\"Produce\",\"topic\":\"$TOPIC\",\"key\":\"lat\",\"value\":\"test\"}" | nc -N $HOST $PORT > /dev/null 2>&1
    end=$(date +%s%N)
    latency=$((($end - $start) / 1000000))
    latencies+=($latency)
done

IFS=$'\n' sorted=($(sort -n <<<"${latencies[*]}"))
unset IFS
count=${#sorted[@]}

p50=${sorted[$((count * 50 / 100))]}
p95=${sorted[$((count * 95 / 100))]}
p99=${sorted[$((count * 99 / 100))]}

echo "  p50: ${p50}ms"
echo "  p95: ${p95}ms"
echo "  p99: ${p99}ms"
echo ""

echo "[STORAGE]"
data_files=$(find data -name "log" -type f 2>/dev/null)
if [ -n "$data_files" ]; then
    total_size=0
    for file in $data_files; do
        size=$(stat -c%s "$file" 2>/dev/null || stat -f%z "$file" 2>/dev/null)
        total_size=$((total_size + size))
    done
    echo "  Disk usage: $(($total_size / 1024))KB"
    
    echo ""
    echo "  Per topic:"
    for topic_dir in data/*/; do
        if [ -d "$topic_dir" ]; then
            topic=$(basename "$topic_dir")
            topic_size=0
            for file in $(find "$topic_dir" -name "log" -type f 2>/dev/null); do
                sz=$(stat -c%s "$file" 2>/dev/null || stat -f%z "$file" 2>/dev/null)
                topic_size=$((topic_size + sz))
            done
            if [ $topic_size -gt 0 ]; then
                echo "    $topic: $(($topic_size / 1024))KB"
            fi
        fi
    done
else
    echo "  No data files found"
fi
echo ""

echo "[MEMORY]"
pid=$(find_process)
if [ -n "$pid" ]; then
    mem=$(ps -o rss= -p $pid 2>/dev/null | tr -d ' ')
    echo "  RSS Memory: $(($mem / 1024))MB"
else
    echo "  Process not found"
fi
echo ""

echo "=========================================="
echo "Benchmark complete"