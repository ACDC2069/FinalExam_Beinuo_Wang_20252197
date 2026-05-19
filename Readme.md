
## 1. Overview

* **Objectives:** Build an end-to-end telemetry ingestion and processing grid that enforces physical threshold validation, detects complex stream anomalies in real time, organizes a structured multi-zone data lake with high-efficiency layout schemas, and exposes data layers via a secure REST API.
* **Scope:** Real-time stream processing of temperature, humidity, and atmospheric pressure metrics derived from edge telemetry stations, integrated with structured archival batch layers for historical analytical reporting.
* **Technology Stack Topology:** Python Mock Ingestion Edge, Apache Kafka Distributed Broker Cluster (3-Node Topology), Apache Spark Structured Streaming Core Engine, Spark SQL Catalog Core, Parquet/Snappy Columnar File Storage System, Flask WSGI Gateway Interface, and Docker Container Infrastructure.

---

## 2. Platform Architecture

```text

  [ Python Edge Producer ] (Parametrized Generation & 15% Anomaly Injection)
             │
             ▼ (Key-Based Routing: murmurHash2 on sensor_type)
  [ Apache Kafka Distributed Cluster ] (3 Brokers, Partitioned Queue Log)
             │
             ▼ (Micro-Batch Consumption & JSON Explicit Schema Parsing)
  [ Apache Spark Structured Streaming Engine ] 
             │
             ├─► (Ingestion Time Driven Partitioning) ──► [ RAW ZONE ] (Raw JSON Append-Only)
             ├─► (Event Time Driven 4-Level Splits) ────► [ CURATED ZONE ] (Snappy Columnar Parquet)
             └─► (2-Min Watermark + 5-Min Aggregates) ──► [ CONSUMPTION ZONE ] (Windowed Metrics Parquet)
                                                                 │
                                                                 ▼ (High-Speed Columnar IO)
                                                      [ Flask REST API Gateway ] 
                                                                 │
                                                                 ▼ (Unified JSON Serialization)
                                                      [ Endpoints / Test Suite Clients ]
```

### Component Breakdown

* **Ingestion Layer (Edge Mock Core):** Multi-threaded stateful generation driving deterministic ranges wrapped inside custom Python Kafka emitters with high-reliability configurations.
* **Message Broker Layer (Kafka Cluster):** A distributed commit log composed of 3 isolated cluster nodes providing fault-tolerant topic storage and data durability.
* **Processing & Analytics Layer (Spark Core):** State-machine executor running Structured Streaming APIs to enforce schema validation, stateful aggregations, and compute-optimized filesystem write actions.
* **Serving Layer (REST Gateway):** A decoupled Flask microservice acting as a stateless proxy that parses RESTful endpoints and extracts Parquet slices via vectorized column filtering.

---

## 3. Installation and Execution Instructions

### Prerequisites

* Docker Desktop & Compose V2 Engine installed.
* Python 3.11+ Runtime Virtual Environment activated.
* Java Development Kit (JDK) 17 with binary tools mapped to native system paths.

### Step-by-Step Production Deployment

#### Step 1: Initialize the Distributed Container Infrastructure

Launch the multi-node message broker cluster in decoupled background daemon mode:

**Bash**

```
docker compose up -d
```

#### Step 2: Spin Up the Real-Time Processing Engine

Activate your localized Python virtual execution layer and execute the streaming pipeline script:

**PowerShell**

```
.\venv\Scripts\Activate.ps1
python src/spark_pipeline.py
```

#### Step 3: Trigger High-Velocity Edge Stream Ingestion

Open a second terminal window, reactivate the environment, and stream 500 validated records at a rate of 20 events per second with an explicit source tag:

**PowerShell**

```
.\venv\Scripts\Activate.ps1
python src/producer.py --count 500 --rate 20 --source "site-A-rack-12"
```

#### Step 4: Launch the REST API Gateway Interface

Open a third terminal window, reactivate the environment, and start the Flask web gateway interface:

**PowerShell**

```
.\venv\Scripts\Activate.ps1
python src/api/app.py
```

#### Step 5: Execute the Automated Production Test Suite

Open a fourth terminal window, activate the environment, and execute the full-scale `curl` test pipeline to audit compliance across all mandatory REST endpoints and error boundaries:

**PowerShell**

```
# [Endpoint 1] Health Check Validation (Expects 200 OK)
curl.exe -s -w "\nHTTP Status: %{http_code}\n\n" http://localhost:5000/api/v1/health

# [Endpoint 2] Domain Domain Discovery List (Expects 200 OK)
curl.exe -s -w "\nHTTP Status: %{http_code}\n\n" http://localhost:5000/api/v1/sensors

# [Endpoint 3] Real-Time Kafka Stream Tail Fetch (Expects 200 OK)
curl.exe -s -w "\nHTTP Status: %{http_code}\n\n" http://localhost:5000/api/v1/sensors/temperature/latest

# [Endpoint 4] Data Lake Aggregation Retrieval (Expects 200 OK)
curl.exe -s -w "\nHTTP Status: %{http_code}\n\n" http://localhost:5000/api/v1/sensors/temperature/stats?days=7

# [Endpoint 5] Analytical Anomaly Tracking Extract (Expects 200 OK)
curl.exe -s -w "\nHTTP Status: %{http_code}\n\n" "http://localhost:5000/api/v1/anomalies?sensor=temperature&limit=5"

# [Endpoint 6] Ingestion Payload Write Injection (Expects 201 Created)
curl.exe -s -w "\nHTTP Status: %{http_code}\n\n" -X POST http://localhost:5000/api/v1/readings -H "Content-Type: application/json" -d "{\`"sensor\`":\`"temperature\`",\`"value\`":28.5}"

# [Robustness 7] Malformed Parameter Structure Filtering (Expects 400 Bad Request)
curl.exe -s -w "\nHTTP Status: %{http_code}\n\n" http://localhost:5000/api/v1/sensors/temperature/stats?days=not_an_int

# [Robustness 8] Semantic Operational Range Boundary Filtering (Expects 422 Unprocessable Entity)
curl.exe -s -w "\nHTTP Status: %{http_code}\n\n" http://localhost:5000/api/v1/sensors/temperature/stats?days=150

# [Robustness 9] Post Payload Structure White-List Filtering (Expects 422 Unprocessable Entity)
curl.exe -s -w "\nHTTP Status: %{http_code}\n\n" -X POST http://localhost:5000/api/v1/readings -H "Content-Type: application/json" -d "{\`"sensor\`":\`"invalid_type\`",\`"value\`":12.3}"

# [Robustness 10] Global Error Interceptor Validation (Expects 404 Not Found)
curl.exe -s -w "\nHTTP Status: %{http_code}\n\n" http://localhost:5000/api/v1/invalid_route
```

---

## 4. Technical Choices and Design Justifications

* **The Partitioning Strategy Chosen for the Curated Zone:** The curated layer implements a 4-level Hive-style physical split directory tree: `sensor_type/year/month/day`. *Justification:* This strategy directly empowers Spark SQL with partition pruning optimizations, entirely bypassing disk reads for irrelevant physical files during specialized timeline lookups. *Alternatives Considered:* Partitioning by `sensor_type/hour` was discarded because high-velocity streaming writes on minute granularities would cause severe "small files problem" overhead on the local filesystem, destroying metadata storage performance.
* **The Spark Structured Streaming outputMode:** The system explicitly configures `.outputMode("append")` across all sinks. *Justification:* Raw and Curated targets are strict transactional records, meaning incoming events are immutable append-only blocks. For the Consumption aggregation layer, the use of `append` forces Spark to only commit compiled metrics once the 2-minute watermark completely passes the window edge, ensuring Parquet splits remain final and immutable. *Alternatives Considered:* `Complete Mode` was rejected because it recomputes and overrides the entire state log during every micro-batch interval, introducing a severe processing and memory bottleneck as data scale increases.
* **The Replication Factor and min.insync.replicas Setting:** A Replication Factor of `3` is defined for topics, coupled with a Kafka broker config of `min.insync.replicas=2` and an producer setting of `acks=all`. *Justification:* This configuration enforces a highly strict durability matrix across the multi-node infrastructure, guaranteeing that at least two cluster nodes must acknowledge writes before a commit is finalized, preventing silent message loss if a single broker fails. *Alternatives Considered:* A replication factor of 1 was rejected because it creates a single point of failure where any localized network drop or disk crash results in permanent telemetry data loss.
* **The Use of event_time vs ingestion_time Across Zones:** The Raw layer uses `ingestion_time` (broker intake timestamp), while the Curated and Consumption layers rely on `event_time` extracted from the physical IoT payload clock. *Justification:* Raw storage must act as an auditing log representing when the pipeline received data. Curated and Consumption layers must analyze environmental phenomena based on when the events actually occurred in the physical world, shielding metrics from network latency skews or processing delays. *Alternatives Considered:* Utilizing `ingestion_time` across all zones was discarded because any prolonged cluster downtime or stream replay action would assign artificial current timestamps to old historical logs, invalidating analytics accuracy.
* **The End-to-End Delivery Semantics Chosen:** The system guarantees strict **Exactly-Once** delivery semantics. *Justification:* This is accomplished by combining Kafka’s offset commit checkpoints, Spark’s transactional write metadata logs, and utilizing unique file commit hashes on immutable downstream sinks. Duplicate records resulting from transient network-level retries are systematically neutralized during file commits. *Limitations:* The primary limitation is the increased disk IO and commit latency introduced by Spark's transactional logging system, which trades raw throughput speed for absolute data consistency.

---

## 5. Quantified Performance Results

### Spark SQL Analytical Queries Excerpts (from `src/analytics.py`)

During execution, the analytical engine successfully computed baseline insights on the curated Parquet splits with absolute logical coherence:

* **Q1 (Anomalous Peaks):** Isolated May 19th at 09:00 as the single most critical failure vector across all assets, accumulating 292 structural anomalies within a single hourly bucket.
* **Q2 (Statistical Profiles):** Calculated unified variance across 500 high-velocity inputs, revealing a global temperature mean of 31.61°C with an inherent anomaly drift of 39.89%, while humidity maintained a tighter normal variance (~3.46% anomaly rate).
* **Q4 (Partition Pruning Quantified Proof):** Running a count query over a fixed date predicate achieved immediate execution acceleration:
  * *Execution Time WITHOUT Partition Pruning (Full Scan):* **0.3714 seconds**
  * *Execution Time WITH Partition Pruning (Directory Hit):* **0.2269 seconds**
  * *Empirical Quantified Acceleration Factor:* **1.64x Speedup**

### Sample Standard API JSON Payload Response

When querying historical stats via the REST proxy (`GET /api/v1/sensors/temperature/stats?days=7`), the gateway yields a highly structural, self-consistent schema:


## 6. System Limitations and Technical Debt

* **Stateless API Inefficiency (Filesystem Over-Polling):** The REST API gateway currently reads directly from physical Parquet files on disk during every inbound query. In an enterprise system, fetching `/latest` real-time observations should be cached inside an in-memory datastore . Under current technical debt, frequent endpoint polling places heavy IO stress on storage controllers.
* **Static Schema Inflexibility:** The explicit parsing schema used inside `spark_pipeline.py` is hard-coded via a strict compile-time `StructType`. If a downstream sensor updates its transmission structure or introduces new floating-point tags, the stream engine fails silently or rejects the rows.
* **Two-Day Strategic Extension Roadmap:** If granted two additional development days, I would:
  1. Integrate a **Redis Caching Layer** into `src/api/` to decouple real-time endpoints (`/latest`) from disk IO operations, caching the latest incoming message directly from the stream.
  2. Implement an automated **Schema Evolution framework** using an external Schema Registry, allowing the pipeline to safely adjust to modifications in JSON telemetry payloads without manual script rewrites.
