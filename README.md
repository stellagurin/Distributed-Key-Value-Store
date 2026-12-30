# Distributed Key-Value Store

A learning-focused distributed key-value storage service built with **Java 17**,
**Python**, **Docker Compose**, and **Kubernetes**. It demonstrates consistent-hash
replica placement, acknowledgement policies, persistent records, read repair,
concurrent clients, load measurement, and a one-node outage exercise.

> Educational prototype, not a production database. See limitations below.

## Architecture

```mermaid
flowchart TD
    C[Python client / async benchmark] -->|HTTP PUT GET DELETE| N1[Java node 1]
    N1 --> H[Consistent hash ring]
    H --> N1
    H --> N2[Java node 2]
    H --> N3[Java node 3]
    N1 <-->|replicate / read repair| N2
    N1 <-->|replicate / read repair| N3
    N2 <-->|replicate / read repair| N3
    N1 --> D1[(Persistent file)]
    N2 --> D2[(Persistent file)]
    N3 --> D3[(Persistent file)]
```

A request reaches a Java node, which uses a consistent-hash ring with virtual nodes
to select the key's replica set. Writes synchronously send versioned records to the
selected replicas and check an acknowledgement threshold. Reads gather available
replica values, select the newest timestamp version, and perform read repair.

## Features

- Java HTTP API: `PUT`, `GET`, `DELETE`, and `/health`.
- SHA-256 consistent hashing with virtual nodes.
- Configurable replication factor (1–3 in the included three-node cluster).
- `ONE` and `QUORUM` acknowledgement policies.
- Timestamp-versioned records and delete tombstones.
- Per-node TSV persistence on Docker volumes.
- Read repair on reads after a replica returns.
- Python client, concurrent correctness tests, and async load benchmark.
- Docker Compose and Kubernetes StatefulSet deployment examples.

## Requirements

- Docker Desktop / Docker Compose v2
- Python 3.9+
- Java 17 and Maven only for running the server outside Docker
- Kubernetes cluster only for the Kubernetes deployment

## Run the cluster

From the repository root:

```bash
docker compose up --build -d
docker compose ps
```

Node endpoints: `http://localhost:8084`, `http://localhost:8085`,
`http://localhost:8086`.

```bash
curl http://localhost:8084/health
docker compose logs -f
```

Stop containers with `docker compose down`. Remove demo data too with
`docker compose down -v`.

## Python client

```bash
cd python-client
python3 -m pip install -r requirements.txt
```

Create `run_client.py` inside `python-client`:

```python
from client import KVClient

kv = KVClient([
    "http://localhost:"8084",
    "http://localhost:8085",
    "http://localhost:8086",
])
print(kv.put("name", "Alice"))
print("GET:", kv.get("name"))
print(kv.delete("name"))
print("After delete:", kv.get("name"))  # None
```

Run with `python3 run_client.py`.

## API

### PUT

```bash
curl -i -X PUT http://localhost:8084/kv/user%3A42 \
  -H 'Content-Type: application/json' -d '{"value":"Ada"}'
```

### GET

```bash
curl -i http://localhost:8085/kv/user%3A42
```

Success response resembles `{"key":"user:42","value":"Ada","version":...}`.
Missing/tombstoned keys return 404; insufficient replica responses return 503.

### DELETE and health

```bash
curl -i -X DELETE http://localhost:8086/kv/user%3A42
curl http://localhost:8084/health
```

DELETE stores a tombstone so older replicas do not resurrect the deleted value.

## Configuration

| Environment variable | Default | Meaning |
|---|---:|---|
| `REPLICATION_FACTOR` | `3` | Replica count, 1–3 for this cluster |
| `CONSISTENCY` | `QUORUM` | `ONE` or `QUORUM` |
| `HTTP_THREADS` | `256` | Java HTTP worker thread pool size |

Recreate the cluster to change settings:

```bash
docker compose down
REPLICATION_FACTOR=2 CONSISTENCY=QUORUM docker compose up -d --build
```

The cluster membership is static. Changing the replica factor does not add nodes or
rebalance data.

## Correctness tests

With the cluster running, from `python-client`:

```bash
python3 -m pip install -r requirements.txt
KV_NODES=http://localhost:8084,http://localhost:8085,http://localhost:8086 \
  python3 -m unittest -v
```

## Performance benchmark

`python-client/benchmark.py` uses asynchronous HTTP requests. By default it runs
10,000 PUTs followed by 10,000 GETs, with up to 1,000 requests in flight. It records
success/failure counts, status codes, wall-clock throughput, average latency, and
p50/p95/p99 latency. JSON and CSV reports are saved to
`python-client/benchmark-results/`.

### RF=1

From the repository root:

```bash
docker compose down
REPLICATION_FACTOR=1 CONSISTENCY=ONE docker compose up -d --build
cd python-client
python3 -m pip install -r requirements.txt
python3 benchmark.py --concurrency 1000 --operations 10000 --rf 1 --consistency ONE
```

### RF=2

```bash
cd ..
docker compose down
REPLICATION_FACTOR=2 CONSISTENCY=QUORUM docker compose up -d --build
cd python-client
python3 benchmark.py --concurrency 1000 --operations 10000 --rf 2 --consistency QUORUM
```

### RF=3

```bash
cd ..
docker compose down
REPLICATION_FACTOR=3 CONSISTENCY=QUORUM docker compose up -d --build
cd python-client
python3 benchmark.py --concurrency 1000 --operations 10000 --rf 3 --consistency QUORUM
```

For fair comparisons, keep the host machine, Docker resource allocation, workload,
and JVM warm-up procedure consistent. Check the success counts: do not interpret
throughput from a run with substantial request failures as successful capacity.

### Results table

Fill this table using values from your generated JSON/CSV reports. No benchmark
numbers are pre-filled because actual performance depends on the machine and runtime.

| Replication factor | Consistency | PUT req/s | GET req/s | PUT p95 ms | GET p95 ms | Failures |
|---:|---|---:|---:|---:|---:|---:|
| 1 | ONE | TBD | TBD | TBD | TBD | TBD |
| 2 | QUORUM | TBD | TBD | TBD | TBD | TBD |
| 3 | QUORUM | TBD | TBD | TBD | TBD | TBD |

## Failure demonstration

The automated failure test requires RF=3 and QUORUM. It stops `node-3`, attempts
200 writes and reads through node-1, starts node-3, then reads the same keys to
exercise read repair.

From `python-client`:

```bash
python3 benchmark.py --concurrency 100 --operations 1000 --rf 3 \
  --consistency QUORUM --failure-test
```

The script requires Docker Compose access from the same working project. It restarts
node-3 in a `finally` block if the test fails.

Manual demonstration:

```bash
docker compose stop node-3
curl -i -X PUT http://localhost:8084/kv/failover-demo \
  -H 'Content-Type: application/json' -d '{"value":"still available"}'
docker compose start node-3
curl -i http://localhost:8084/kv/failover-demo
```

With RF=3 and QUORUM, two of the three replicas can satisfy the majority threshold.
The post-restart GET invokes read repair for the key.

## Kubernetes

```bash
docker build -t distributed-kv-store:latest .
kubectl apply -f kubernetes/deployment.yaml
kubectl get pods -l app=kv
kubectl get services
```

For a remote cluster, push the image to a registry and update the image reference.
The manifest uses a StatefulSet, headless service, persistent volume claims, and
readiness/liveness probes.

## Known limitations / next steps

- Static cluster membership; no dynamic join/leave or partition rebalancing.
- Replica calls are sequential, not parallel.
- `ONE` and `QUORUM` are acknowledgement thresholds, not linearizability guarantees.
- Wall-clock timestamps can conflict under clock skew or concurrent writes.
- Read repair only occurs for keys read after a replica returns; no background
  anti-entropy, hinted handoff, or complete replica bootstrap.
- Persistence rewrites the full TSV file; there is no WAL or compaction.
- The outage exercise demonstrates quorum availability and read repair, not
  production-grade automatic recovery.
- No authentication, TLS, rate limiting, or production monitoring stack.

Potential next engineering work: write-ahead logging, hybrid logical clocks or
vector clocks, parallel replica fan-out, background anti-entropy, dynamic
membership/rebalancing, and Prometheus metrics.

## Benchmark Testing and Evaluation

### Testing objectives

The benchmark evaluates how replication and consistency configurations affect the performance and reliability of the distributed key-value store. The experiments focus on:

- **Write performance:** Measure PUT throughput and latency when storing records across replicas.
- **Read performance:** Measure GET throughput and latency when retrieving records.
- **Replication overhead:** Compare performance as the replication factor increases from 1 to 3.
- **Consistency overhead:** Evaluate the impact of `ONE` versus `QUORUM` acknowledgement policies.
- **Concurrent workload handling:** Measure how the system performs with multiple requests executing simultaneously.
- **Failure tolerance:** Evaluate whether the cluster continues serving requests when one replica becomes unavailable.

### Experimental setup

All benchmark configurations use the same three-node Docker Compose cluster. The benchmark client generates PUT and GET requests against the Java HTTP API.

| Parameter | Configuration |
|---|---|
| Cluster size | 3 Java nodes |
| Workload | 10,000 PUT + 10,000 GET |
| Maximum concurrency | 1,000 requests |
| Replication factors | 1, 2, 3 |
| Consistency policies | ONE, QUORUM |
| Storage | Per-node persistent Docker volumes |
| Benchmark client | Python asynchronous HTTP client |

For a fair comparison, each experiment should use the same machine, Docker resource allocation, workload size, and concurrency settings. Run each configuration multiple times and report the average results where possible.

### Metrics collected

The benchmark records the following measurements:

| Metric | Description |
|---|---|
| Successful requests | Number of requests completed successfully |
| Failed requests | Number of requests that returned errors or failed |
| Throughput (req/s) | Number of successful requests processed per second |
| Average latency | Mean time required to complete a request |
| p50 latency | Median request latency |
| p95 latency | Latency below which 95% of requests complete |
| p99 latency | Latency below which 99% of requests complete |
| HTTP status codes | Distribution of successful and unsuccessful HTTP responses |

PUT and GET measurements are reported separately to identify differences between write and read performance.

### Test procedure

Each benchmark configuration follows the same procedure:

1. Stop the existing Docker Compose cluster.
2. Restart the cluster with the desired replication factor and consistency policy.
3. Verify that all three nodes respond successfully to their `/health` endpoints.
4. Execute the benchmark with 1,000 concurrent requests and 10,000 operations per workload.
5. Record PUT and GET throughput, latency percentiles, and request success/failure counts.
6. Save the generated JSON and CSV reports.
7. Repeat the experiment for the next configuration.

Example health checks:

```bash
curl http://localhost:8084/health
curl http://localhost:8085/health
curl http://localhost:8086/health
```

## Running Tests and Benchmarks

### 1. Start the Project

Navigate to the project directory and start the Docker containers:

```bash
cd [directory]/distributed-kv-store-updated

docker compose up --build -d

docker compose ps
```
### 2. Verify Node Health

Check that all three nodes are running:

```bash
curl http://localhost:8084/health
curl http://localhost:8085/health
curl http://localhost:8086/health
```

Each command should return a healthy response.

### 3. Run the Python Tests

Navigate to the Python client directory:
```bash
cd python-client
```

Run the test suite:
```bash
python3 -m pytest -v
```

If pytest is not installed, install it first:
```bash
python3 -m pip install pytest
python3 -m pytest -v
```

### 4. Run a Small Benchmark
Before running the full benchmark, run a smaller workload to verify that the system is working:
```bash
python3 benchmark.py --concurrency 50 --operations 1000 --rf 1 --consistency ONE
```
### 5. Run the Full Benchmark
Run the larger benchmark with 1,000 concurrent clients and 10,000 operations:

```bash
python3 benchmark.py --concurrency 1000 --operations 10000 --rf 1 --consistency QUORUM
```

### 6. Test Different Replication Factors
The replication factor is configured through Docker Compose environment variables. Restart the cluster when changing configurations.

Replication Factor 2:
```bash
cd ..
docker compose down

REPLICATION_FACTOR=2 CONSISTENCY=QUORUM docker compose up --build -d

cd python-client

python3 benchmark.py --concurrency 50 --operations 1000 --rf 2 --consistency QUORUM
```

Replication Factor 3:
```bash
cd ..
docker compose down

REPLICATION_FACTOR=3 CONSISTENCY=QUORUM docker compose up --build -d

cd python-client

python3 benchmark.py --concurrency 50 --operations 1000 --rf 3 --consistency QUORUM
```

### 7. View Benchmark Results
Benchmark results should be saved in the benchmark-results/ directory.

To view the generated files:
```bash
ls -lah benchmark-results/
```

The output may include:
- JSON files containing benchmark results.
- CSV files containing performance measurements.

### 8. Benchmark Metrics
The benchmark evaluates the following metrics:

| Metric              | Description                                        |
|---------------------|----------------------------------------------------|
| Successful Requests | Number of requests completed successfully          |
| Failed Requests     | Number of requests that failed                     |
| Throughput          | Number of requests processed per second            |
| Average Latency     | Average request response time                      |
| p50 Latency         | Median response time                               |
| p95 Latency         | Response time below which 95% of requests complete |
| p99 Latency         | Response time below which 99% of requests complete |
| HTTP Status Codes   | Distribution of successful and failed responses    |

### **9. Testing Configurations**

The following configurations can be compared:

| Test                  | Replication Factor | Consistency |
|-----------------------|--------------------|-------------|
| Baseline              | 1                  | ONE         |
| Replication Test      | 2                  | QUORUM      |
| Full Replication Test | 3                  | QUORUM      |

These experiments help evaluate the performance overhead of replication and the effect of consistency requirements on throughput, latency, and request success rates.

### **10. Important Notes**

- Ensure Docker Desktop is running before starting the cluster.
- Verify that all three nodes are healthy before running benchmarks.
- The `--rf` benchmark argument may label the benchmark run but does not necessarily configure the Java server.
- Configure the actual replication factor and consistency level through Docker Compose environment variables.
- Run each configuration separately and record the actual benchmark output.
- Do not compare results from different configurations unless the workload and test conditions are consistent.