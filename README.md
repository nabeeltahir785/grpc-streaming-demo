# gRPC vs REST — Performance Benchmark + Streaming Pipeline Demo

A Java project demonstrating all **4 gRPC communication patterns** side-by-side with **REST/JSON equivalents**, including:
- A **benchmarking suite** that proves gRPC's serialization efficiency
- A **full streaming data pipeline**: gRPC/REST → Kafka → Flink → Cassandra

## Architecture

```
┌──────────────┐    ┌─────────────────┐    ┌────────────┐    ┌────────────┐    ┌───────────┐
│  Pipeline    │    │  gRPC Server    │    │            │    │            │    │           │
│  Client      │───→│  + Kafka Prod   │───→│   Kafka    │───→│   Flink    │───→│ Cassandra │
│  (gRPC       │    │  :9090          │    │  "events-  │    │   Job      │    │  "events" │
│   stream)    │    │                 │    │   grpc"    │    │  (enrich   │    │   table   │
└──────────────┘    └─────────────────┘    │            │    │   + sink)  │    │           │
                                           │            │    │            │    │           │
┌──────────────┐    ┌─────────────────┐    │            │    │            │    │           │
│  Pipeline    │    │  REST Server    │    │  "events-  │    │            │    │           │
│  Client      │───→│  + Kafka Prod   │───→│   rest"    │───→│            │───→│           │
│  (HTTP/JSON) │    │  :8080          │    │            │    │            │    │           │
└──────────────┘    └─────────────────┘    └────────────┘    └────────────┘    └───────────┘
                                            :9092             embedded          :9042
```

## Features

### Benchmark Mode (no infrastructure needed)
Compares gRPC vs REST across 4 communication patterns:
| # | Pattern | gRPC RPC | REST Equivalent |
|---|---------|----------|-----------------|
| 1 | **Unary** | `rpc Unary(DataRequest) returns (DataResponse)` | `POST /api/benchmark/unary` |
| 2 | **Server Streaming** | `rpc ServerStream(DataRequest) returns (stream DataChunk)` | `GET /api/benchmark/server-stream` |
| 3 | **Client Streaming** | `rpc ClientStream(stream DataChunk) returns (DataResponse)` | `POST /api/benchmark/client-stream` |
| 4 | **Bidirectional** | `rpc BiDirectionalStream(stream DataChunk) returns (stream DataChunk)` | `POST /api/benchmark/bidi-stream` |

### Pipeline Mode (requires Docker)
Full streaming pipeline with IoT sensor telemetry:
| # | Component | Technology | Purpose |
|---|-----------|-----------|---------|
| 1 | **Ingestion (gRPC)** | gRPC Client Streaming | Streams `SensorEvent` via `StreamEvents` RPC |
| 2 | **Ingestion (REST)** | Spring Boot + Jackson | `POST /api/pipeline/ingest` batch endpoint |
| 3 | **Message Queue** | Apache Kafka (KRaft) | Topics: `events-grpc`, `events-rest` |
| 4 | **Processing** | Apache Flink (embedded) | Enrichment + anomaly detection (temp > 50°C) |
| 5 | **Storage** | Apache Cassandra | `pipeline.sensor_events` table |

## Prerequisites

- Java 17+
- Maven 3.8+
- Docker & Docker Compose (for pipeline mode)

## Quick Start — Benchmark Mode

```bash
# Build
mvn clean compile

# Terminal 1: gRPC Server
mvn exec:java -Dexec.mainClass="com.example.grpc.server.GrpcServer"

# Terminal 2: REST Server
mvn exec:java -Dexec.mainClass="com.example.grpc.rest.RestServer"

# Terminal 3: Run Benchmark
mvn exec:java -Dexec.mainClass="com.example.grpc.client.BenchmarkClient"
```

## Quick Start — Pipeline Mode

```bash
# 1. Start infrastructure
docker-compose up -d kafka cassandra

# 2. Wait for services to be healthy (~30s)
docker-compose ps

# 3. Build
mvn clean compile

# 4. Initialize Cassandra schema
mvn exec:java -Dexec.mainClass="com.example.grpc.pipeline.CassandraInit"

# 5. Start Flink job (Terminal 1) — runs embedded, consumes from Kafka
mvn exec:java -Dexec.mainClass="com.example.grpc.flink.EventProcessingJob"

# 6. Start gRPC Server (Terminal 2)
mvn exec:java -Dexec.mainClass="com.example.grpc.server.GrpcServer"

# 7. Start REST Server (Terminal 3)
mvn exec:java -Dexec.mainClass="com.example.grpc.rest.RestServer"

# 8. Run Pipeline Client (Terminal 4)
mvn exec:java -Dexec.mainClass="com.example.grpc.client.PipelineClient"
```

## Data Model

```
SensorEvent {
  event_id:    UUID
  source:      "grpc" | "rest"
  sensor_id:   "sensor-001"
  temperature: 23.5
  humidity:    65.2
  timestamp:   epoch millis
  processed:   false → true     (set by Flink)
  process_ts:  0 → epoch millis (set by Flink)
  anomaly:     false → true     (if temp > 50°C)
}
```

## Main Classes

| Class | Purpose |
|-------|---------|
| `GrpcServer` | gRPC server (benchmark + pipeline), port 9090 |
| `RestServer` | Spring Boot REST server, port 8080 |
| `BenchmarkClient` | Serde/latency/payload comparison |
| `PipelineClient` | E2E pipeline verification |
| `EventProcessingJob` | Flink consumer (embedded) |
| `CassandraInit` | Schema initialization |

## Tech Stack

- **gRPC**: 1.63.0 + Protobuf 3.25.0
- **REST**: Spring Boot 2.7.18 + Jackson
- **Kafka**: Confluent 7.6.0 (KRaft mode, no Zookeeper)
- **Flink**: 1.18.1 (embedded, no cluster needed)
- **Cassandra**: 4.1 + DataStax Driver 4.17.0
- **Build**: Maven + protobuf-maven-plugin
- **Java**: 17
