
# Distributed Key-Value Store

A distributed key-value storage service built with **Java 17, Python, Docker Compose, and Kubernetes**. This project explores distributed systems concepts including consistent hashing, data replication, quorum-based consistency, persistent storage, concurrent request handling, and node failure recovery.

The system runs as a three-node Java cluster and provides an HTTP API for storing, retrieving, and deleting records. A Python client and asynchronous benchmarking framework are included to test correctness, performance, and fault tolerance.

> **Note:** This is an educational distributed systems prototype, not a production-ready database.

## Key Features

- **Distributed Architecture:** Three Java server nodes communicate over HTTP to store and retrieve distributed records.
- **Consistent Hashing:** SHA-256-based consistent hash ring with virtual nodes for replica placement.
- **Configurable Replication:** Supports replication factors from 1 to 3.
- **Consistency Policies:** Supports `ONE` and `QUORUM` acknowledgement policies.
- **Persistent Storage:** Each node maintains its own persistent record file using Docker volumes.
- **Versioned Records:** Timestamp-versioned records and delete tombstones help prevent stale data from being restored.
- **Read Repair:** Reconciles replica data when a read identifies outdated or missing records.
- **Concurrent Requests:** Configurable Java HTTP thread pool and asynchronous Python benchmarking.
- **Fault Tolerance Testing:** Includes a node outage demonstration to evaluate quorum availability and read repair.
- **Containerized Deployment:** Docker Compose configuration and Kubernetes StatefulSet deployment examples.

## Architecture

The system consists of three Java server nodes, a Python client, and independent persistent storage for each node.

```mermaid
flowchart TD
    C[Python Client / Async Benchmark]
    C -->|HTTP PUT / GET / DELETE| N1[Java Node 1]

    N1 --> H[Consistent Hash Ring]
    H --> N1
    H --> N2[Java Node 2]
    H --> N3[Java Node 3]

    N1 <-->|Replication / Read Repair| N2
    N1 <-->|Replication / Read Repair| N3
    N2 <-->|Replication / Read Repair| N3

    N1 --> D1[(Persistent Storage)]
    N2 --> D2[(Persistent Storage)]
    N3 --> D3[(Persistent Storage)]
```

### Request Processing

1. A client sends an HTTP request to one of the available Java nodes.
2. The receiving node uses the consistent hash ring to determine the replica nodes responsible for the requested key.
3. For writes, versioned records are sent to the selected replicas.
4. The receiving node evaluates the number of successful acknowledgements against the configured consistency policy.
5. For reads, the system retrieves available replica values and selects the newest timestamp version.
6. Read repair updates stale replicas when discrepancies are detected.

### Replication and Consistency

| Policy | Description |
|---|---|
| `ONE` | Requires at least one successful replica acknowledgement. |
| `QUORUM` | Requires a majority of the configured replica set to acknowledge the operation. |

The replication factor determines how many nodes are selected to store a record.

For a three-node cluster, a replication factor of 3 stores records across all three selected replicas.

## Demo

The following screenshots demonstrate the running distributed key-value store, its dashboard, record operations, architecture, and testing results.

### Cluster Dashboard

![Cluster Dashboard](screenshots/cluster-dashboard.png)

The web dashboard provides an overview of the three-node cluster, including node health, replication factor, consistency policy, and the current state of the application.

### Key-Value Operations

![JSON Key-Value Operations](screenshots/json-kv-store.png)

Demonstrates interacting with the REST API through the dashboard by submitting JSON key-value records and viewing operation responses.

### Stored Records

![Stored Records](screenshots/records.png)

Displays the records tracked during the dashboard session, including their keys, values, versions, and available actions. This demonstrates the application's record management interface.

### Built-in Capabilities

![Built-in Capabilities](screenshots/capabilities.png)

Highlights the distributed system's core capabilities, including consistent hashing, replication, consistency policies, persistent storage, read repair, and performance benchmarking.

### Testing and Benchmark Results

![Testing and Benchmark Results](screenshots/test-results.png)

Shows the project's testing and benchmark output. The benchmark evaluates PUT and GET operations under concurrent workloads and reports request success, throughput, latency, and failures.

### System Architecture

![Distributed Key-Value Store Architecture](screenshots/diagram.png)

Illustrates the distributed architecture, showing how client requests are processed by Java server nodes, routed through the consistent hash ring, and replicated across the cluster.

## Technology Stack

| Component | Technology |
|---|---|
| Backend | Java 17 |
| HTTP Server | Java HTTP Server |
| Client | Python |
| Communication | HTTP / JSON |
| Hashing | SHA-256 |
| Containerization | Docker |
| Orchestration | Docker Compose, Kubernetes |
| Testing | Python unittest |
| Benchmarking | Python asynchronous HTTP client |
| Build Tool | Maven |

## Getting Started

### Requirements

- Docker Desktop
- Docker Compose v2
- Python 3.9+
- Java 17 and Maven (only when running the Java server outside Docker)
- Kubernetes cluster (optional)

### 1. Clone the Repository

```bash
git clone https://github.com/USERNAME/REPOSITORY.git
cd REPOSITORY
```

### 2. Start the Cluster

Build and start the three-node Docker Compose cluster:

```bash
docker compose up --build -d
```

Verify that the containers are running:

```bash
docker compose ps
```

The default node endpoints are:

| Node | Endpoint |
|---|---|
| Node 1 | http://localhost:8084 |
| Node 2 | http://localhost:8085 |
| Node 3 | http://localhost:8086 |

### 3. Verify Node Health

```bash
curl http://localhost:8084/health
curl http://localhost:8085/health
curl http://localhost:8086/health
```

Each node should return a healthy response.

View container logs:

```bash
docker compose logs -f
```

To stop the cluster:

```bash
docker compose down
```

To stop the cluster and remove its persistent demo volumes:

```bash
docker compose down -v
```

## Python Client

The Python client provides an interface for interacting with the distributed key-value store.

### Installation

From the repository root:

```bash
cd python-client
python3 -m pip install -r requirements.txt
```

### Example Usage

Create a file named `run_client.py` inside the `python-client` directory:

```python
from client import KVClient

kv = KVClient([
    "http://localhost:8084",
    "http://localhost:8085",
    "http://localhost:8086"
])

# Store a record
print(kv.put("name", "Alice"))

# Retrieve a record
print("GET:", kv.get("name"))

# Delete a record
print(kv.delete("name"))

# Verify deletion
print("After delete:", kv.get("name"))
```

Run the example:

```bash
python3 run_client.py
```

## HTTP API

The Java servers expose an HTTP API supporting PUT, GET, DELETE, and health-check operations.

### PUT - Store a Record

```bash
curl -i -X PUT http://localhost:8084/kv/user%3A42 \
  -H 'Content-Type: application/json' \
  -d '{"value":"Ada"}'
```

### GET - Retrieve a Record

```bash
curl -i http://localhost:8085/kv/user%3A42
```

A successful response resembles:

```json
{
  "key": "user:42",
  "value": "Ada",
  "version": 123456789
}
```

The version field represents the record's timestamp version.

### DELETE - Remove a Record

```bash
curl -i -X DELETE http://localhost:8086/kv/user%3A42
```

Deletes are represented using tombstones rather than simply removing the record. This helps prevent older replica values from resurrecting deleted data.

### Health Check

```bash
curl http://localhost:8084/health
```

### API Response Behavior

| Response | Description |
|---|---|
| 2xx | Successful operation |
| 404 | Missing or tombstoned key |
| 503 | Insufficient replica responses |

## Configuration

The cluster supports environment-based configuration.

| Environment Variable | Default | Description |
|---|---|---|
| `REPLICATION_FACTOR` | `3` | Number of replicas, from 1 to 3 |
| `CONSISTENCY` | `QUORUM` | Acknowledgement policy: `ONE` or `QUORUM` |
| `HTTP_THREADS` | `256` | Java HTTP worker thread pool size |

### Example: Change Replication Configuration

From the repository root:

```bash
docker compose down

REPLICATION_FACTOR=2 CONSISTENCY=QUORUM \
docker compose up -d --build
```

**Note:** The cluster uses static membership. Changing the replication factor does not add nodes or automatically rebalance existing data.

## Testing and Performance Evaluation

The project includes correctness tests, asynchronous performance benchmarks, and failure demonstrations.

### Correctness Tests

With the Docker cluster running, navigate to the Python client:

```bash
cd python-client
python3 -m pip install -r requirements.txt
```

Run the test suite:

```bash
KV_NODES=http://localhost:8084,http://localhost:8085,http://localhost:8086 \
python3 -m unittest -v
```

### Benchmarking

The asynchronous Python benchmark evaluates how replication and consistency configurations affect performance and reliability.

The default benchmark workload includes:

- 10,000 PUT operations.
- 10,000 GET operations.
- Up to 1,000 concurrent requests.
- Separate write and read performance measurements.

The benchmark records:

| Metric | Description |
|---|---|
| Successful Requests | Number of completed requests |
| Failed Requests | Number of unsuccessful requests |
| Throughput | Successful requests per second |
| Average Latency | Mean request response time |
| p50 Latency | Median request latency |
| p95 Latency | Latency below which 95% of requests complete |
| p99 Latency | Latency below which 99% of requests complete |
| HTTP Status Codes | Distribution of successful and unsuccessful responses |

Results are saved as JSON and CSV files in:

```text
python-client/benchmark-results/
```

### Benchmark Configurations

| Configuration | Replication Factor | Consistency |
|---|---:|---|
| Baseline | 1 | ONE |
| Replication Test | 2 | QUORUM |
| Full Replication | 3 | QUORUM |

#### Replication Factor 1

From the repository root:

```bash
docker compose down

REPLICATION_FACTOR=1 CONSISTENCY=ONE \
docker compose up -d --build

cd python-client

python3 benchmark.py \
  --concurrency 1000 \
  --operations 10000 \
  --rf 1 \
  --consistency ONE
```

#### Replication Factor 2

```bash
cd ..

docker compose down

REPLICATION_FACTOR=2 CONSISTENCY=QUORUM \
docker compose up -d --build

cd python-client

python3 benchmark.py \
  --concurrency 1000 \
  --operations 10000 \
  --rf 2 \
  --consistency QUORUM
```

#### Replication Factor 3

```bash
cd ..

docker compose down

REPLICATION_FACTOR=3 CONSISTENCY=QUORUM \
docker compose up -d --build

cd python-client

python3 benchmark.py \
  --concurrency 1000 \
  --operations 10000 \
  --rf 3 \
  --consistency QUORUM
```

**Important:** The Docker Compose environment variables configure the actual Java server. The benchmark's `--rf` argument identifies the benchmark configuration and does not independently reconfigure the running cluster.

### Benchmark Results

Populate the following table using actual results generated by the benchmark framework.

| Replication Factor | Consistency | PUT req/s | GET req/s | PUT p95 (ms) | GET p95 (ms) | Failures |
|---:|---|---:|---:|---:|---:|---:|
| 1 | ONE | TBD | TBD | TBD | TBD | TBD |
| 2 | QUORUM | TBD | TBD | TBD | TBD | TBD |
| 3 | QUORUM | TBD | TBD | TBD | TBD | TBD |

For meaningful comparisons:

- Use the same machine and Docker resource allocation.
- Keep the workload and concurrency settings consistent.
- Use the same JVM warm-up procedure.
- Repeat each configuration where possible.
- Record successful and failed requests alongside throughput and latency.
- Do not interpret throughput from runs with substantial request failures as successful system capacity.

## Failure Recovery Demonstration

The project includes a failure exercise to evaluate cluster availability when one replica becomes unavailable.

The automated test requires replication factor 3 and QUORUM consistency.

It performs the following operations:

1. Stops `node-3`.
2. Attempts 200 writes and reads through `node-1`.
3. Restarts `node-3`.
4. Reads the same keys to exercise read repair.

Run the automated failure test from `python-client`:

```bash
python3 benchmark.py \
  --concurrency 100 \
  --operations 1000 \
  --rf 3 \
  --consistency QUORUM \
  --failure-test
```

The script requires Docker Compose access from the same project directory and restarts `node-3` in a `finally` block if the test fails.

### Manual Failure Demonstration

Stop the third node:

```bash
docker compose stop node-3
```

Attempt a write while the node is unavailable:

```bash
curl -i -X PUT http://localhost:8084/kv/failover-demo \
  -H 'Content-Type: application/json' \
  -d '{"value":"still available"}'
```

Restart the node:

```bash
docker compose start node-3
```

Retrieve the record:

```bash
curl -i http://localhost:8084/kv/failover-demo
```

With RF=3 and QUORUM, two successful replica acknowledgements can satisfy the majority requirement. A subsequent read exercises read repair after the node returns.

## Kubernetes Deployment

The project includes Kubernetes deployment manifests using a StatefulSet and persistent volume claims.

Build the Docker image:

```bash
docker build -t distributed-kv-store:latest .
```

Apply the Kubernetes configuration:

```bash
kubectl apply -f kubernetes/deployment.yaml
```

Verify the deployment:

```bash
kubectl get pods -l app=kv
kubectl get services
```

For deployment to a remote Kubernetes cluster, push the Docker image to a container registry and update the image reference in the manifest.

The Kubernetes configuration includes:

- StatefulSet deployment.
- Headless service.
- Persistent volume claims.
- Readiness probes.
- Liveness probes.

## Known Limitations

This project is an educational implementation and has several limitations:

- **Static Cluster Membership:** Nodes cannot dynamically join or leave the cluster, and data is not automatically rebalanced.
- **Sequential Replica Communication:** Replica requests are sent sequentially rather than concurrently.
- **Consistency Guarantees:** `ONE` and `QUORUM` define acknowledgement thresholds but do not guarantee linearizability.
- **Clock Synchronization:** Wall-clock timestamps may produce conflicts under clock skew or concurrent writes.
- **Read Repair Limitations:** Repair occurs when affected keys are read after a replica returns. There is no background anti-entropy, hinted handoff, or complete replica bootstrap.
- **Persistence Overhead:** Storage rewrites the full TSV file rather than using a write-ahead log or compaction.
- **Recovery Limitations:** The outage demonstration evaluates quorum availability and read repair, not production-grade automatic recovery.
- **Security:** Authentication, TLS, and rate limiting are not implemented.
- **Monitoring:** No production monitoring or metrics stack is included.

## Future Improvements

Potential next steps include:

- Implementing write-ahead logging for more efficient persistence.
- Introducing hybrid logical clocks or vector clocks for improved version management.
- Parallelizing replica communication to reduce write latency.
- Adding background anti-entropy for replica synchronization.
- Supporting dynamic cluster membership and partition rebalancing.
- Integrating Prometheus metrics and monitoring.
- Adding authentication, authorization, and TLS support.

## Project Goals

This project was developed to explore practical distributed systems engineering concepts, particularly:

- Distributed data storage and partitioning.
- Consistent hashing and replica placement.
- Replication and acknowledgement policies.
- Fault tolerance and recovery.
- Concurrent request processing.
- Performance benchmarking and reliability evaluation.
- Container orchestration and deployment.

The implementation provides a foundation for experimenting with distributed storage architecture and understanding the tradeoffs between performance, consistency, and availability.
