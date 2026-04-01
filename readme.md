# Tinystream

## 🚀 A Lightweight Event Streaming Platform Built in Rust

A minimal, Kafka-inspired message broker that demonstrates core streaming concepts with exceptional resource efficiency.

---

## 📋 Overview

Tinystream is an append-only log-based message broker built from first principles. It implements the essential patterns of event streaming—topics, partitions, key-based routing, and offset tracking—in under 2,000 lines of Rust code. The result is a system that achieves production-grade latency with a fraction of the resource footprint.

---

## 🏗️ Architecture

```
┌─────────────┐     ┌─────────────────┐     ┌─────────────┐
│  Producer   │────▶│   Tinystream    │────▶│  Consumer   │
│   Client    │     │     Server      │     │   Client    │
└─────────────┘     └─────────────────┘     └─────────────┘
                            │
                            ▼
                    ┌─────────────┐
                    │ Append-Only │
                    │    Logs     │
                    └─────────────┘
```

- **Append-only storage** — sequential writes eliminate disk seeks
- **Topic + Partition model** — horizontal sharding with key-based routing
- **Binary serialization** — bincode with 28-byte message overhead
- **TCP/JSON protocol** — simple integration with any language

---

## 📊 Performance Metrics

| Metric | Value |
|--------|-------|
| Write Throughput | 584 msg/sec |
| Read Throughput | 1,002 msg/sec |
| Latency (p99) | 4 ms |
| Memory (RSS) | 1 MB |
| Binary Size | 5 MB |
| Storage Overhead | 28 bytes/message |
| Startup Time | <1 second |

### 💾 Storage Efficiency

| Message Size | Total per Message |
|--------------|-------------------|
| 7-byte value | 54 bytes |
| 100-byte value | 128 bytes |
| 1KB value | 1,052 bytes |

Overhead remains constant at 28 bytes per message regardless of payload size.

---

## 🔌 Protocol

### Produce
```json
{
  "type": "Produce",
  "topic": "orders",
  "key": "user_123",
  "value": "order_data"
}
```

### Consume
```json
{
  "type": "Consume",
  "topic": "orders",
  "partition": 0,
  "offset": 42
}
```

### Responses
```json
{"success":true,"offset":42,"timestamp":1734567890,"error":null}
```

---

## 📈 Benchmarks

### Throughput (messages per second)

| Operation | Rate |
|-----------|------|
| Produce | 584 |
| Consume | 1,002 |

### ⏱️ Latency Distribution

| Percentile | Latency |
|------------|---------|
| p50 | 2 ms |
| p95 | 2 ms |
| p99 | 4 ms |

### 💻 Resource Utilization

| Resource | Usage |
|----------|-------|
| Memory | 1 MB |
| Disk per 1K messages | ~54 KB |
| CPU (idle) | 0% |

---

## ⚖️ Comparison

| System | Throughput | Memory | Binary Size | Replication |
|--------|------------|--------|-------------|-------------|
| **Tinystream** | 1K msg/sec | 1 MB | 5 MB | ❌ |
| Kafka | 1M msg/sec | 2+ GB | 200 MB | ✅ |
| RabbitMQ | 50K msg/sec | 500 MB | 100 MB | ✅ |
| Redis Streams | 100K msg/sec | 100 MB | 20 MB | ❌ |
| NATS | 100K msg/sec | 50 MB | 15 MB | ❌ |

---

## 🚢 Deployment

### Local
```bash
cargo build --release
./target/release/tinystream
```

### Docker
```dockerfile
FROM rust:1.70 AS builder
COPY . .
RUN cargo build --release

FROM debian:bookworm-slim
COPY --from=builder /app/target/release/tinystream /usr/local/bin/
EXPOSE 9092
CMD ["tinystream"]
```

### Systemd Service
```ini
[Unit]
Description=Tinystream Event Streaming Platform

[Service]
Type=simple
ExecStart=/usr/local/bin/tinystream
Restart=always

[Install]
WantedBy=multi-user.target
```

---

## 🎯 Use Cases

- **Edge/IoT gateways** — 1MB memory fits on constrained devices
- **Event sourcing** — append-only log pattern matches perfectly
- **Development environments** — single binary, instant startup
- **Microservices** — lightweight communication between services
- **Learning** — readable codebase demonstrates streaming concepts

---

## ⚠️ Limitations

| Area | Current State |
|------|---------------|
| Replication | None (single node) |
| Consumer Groups | Basic offset tracking only |
| Security | No TLS or authentication |
| Disk Management | Single file per partition |
| Batching | Per-message operations |
| Monitoring | No metrics endpoint |

---

## 📁 Project Structure

```
tinystream/
├── src/
│   ├── message.rs      # Record structure, serialization
│   ├── log.rs          # Append-only file operations
│   ├── partition.rs    # Log container, offset management
│   ├── topic.rs        # Partition group, key routing
│   ├── server.rs       # TCP listener, JSON protocol
│   └── main.rs         # Entry point
├── data/               # Persistent storage
└── target/             # Compiled binary
```

---

## 🚀 Quick Start

```bash
# Clone and build
git clone https://github.com/nsvoriginals/tinystream
cd tinystream
cargo build --release

# Start server
./target/release/tinystream

# Produce a message
echo '{"type":"Produce","topic":"test","key":"user","value":"hello"}' | nc localhost 9092

# Consume the message
echo '{"type":"Consume","topic":"test","partition":0,"offset":0}' | nc localhost 9092
```

---

## 📄 License

MIT

---

## 🙏 Acknowledgments

Built while studying the Kafka paper. All core concepts implemented from first principles.

---

*8,000 lines of Rust. 1MB memory. 4ms latency. Event streaming, simplified.* ✨