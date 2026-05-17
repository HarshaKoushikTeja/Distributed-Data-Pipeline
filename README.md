# Distributed Data Processing Pipeline

A real-time streaming analytics pipeline that ingests NYC taxi trip data through Apache Kafka, transforms it via Kafka Connect, persists it as a graph in Neo4j, and runs PageRank and BFS algorithms — all orchestrated on Kubernetes.

## Architecture

```
data_producer.py (host)
        │  kubectl port-forward :9092
        ▼
┌───────────────── Kubernetes (Minikube) ──────────────────┐
│                                                          │
│  ┌──────────────┐      ┌──────────────┐                  │
│  │   Zookeeper  │◄────►│    Kafka     │                  │
│  │   :2181      │      │  :9092/29092 │                  │
│  └──────────────┘      └──────┬───────┘                  │
│                               │                          │
│                               ▼                          │
│                    ┌──────────────────┐                   │
│                    │  Kafka Connect   │                   │
│                    │  + Neo4j Sink    │                   │
│                    │  Connector       │                   │
│                    └────────┬─────────┘                   │
│                             │ Cypher MERGE               │
│                             ▼                            │
│                    ┌──────────────────┐                   │
│                    │     Neo4j        │                   │
│                    │  (Helm/GDS)      │                   │
│                    │  :7474 / :7687   │                   │
│                    └──────────────────┘                   │
│                             │                            │
└─────────────────────────────│────────────────────────────┘
                              │  kubectl port-forward :7687
                              ▼
                    interface.py / tester.py (host)
                    PageRank · BFS
```

## Tech Stack

| Component | Technology | Purpose |
|-----------|-----------|---------|
| Orchestration | Kubernetes (Minikube) | Container scheduling, service discovery, self-healing |
| Messaging | Apache Kafka 7.3.3 | Durable, ordered event stream between producer and database |
| Coordination | Zookeeper | Kafka broker metadata and leader election |
| Stream Bridge | Kafka Connect + Neo4j Sink | Translates JSON messages into Cypher MERGE statements |
| Graph Database | Neo4j (Helm, Community Edition) | Stores taxi zones as nodes, trips as relationships |
| Algorithms | Neo4j GDS (Graph Data Science) | PageRank and BFS over the trip graph |
| Producer | Python (confluent-kafka) | Streams Bronx taxi trip records from Parquet into Kafka |

## Project Structure

```
├── k8s/                          # Kubernetes manifests
│   ├── zookeeper-setup.yaml      # Zookeeper Deployment + Service
│   ├── kafka-setup.yaml          # Kafka Deployment + Service (dual-listener)
│   ├── neo4j-values.yaml         # Helm values for Neo4j (password, GDS, resources)
│   ├── neo4j-service.yaml        # ClusterIP Service for Neo4j (7474, 7687)
│   ├── kafka-neo4j-connector.yaml  # Kafka Connect Deployment
│   └── kafka-connect-service.yaml  # Service for Connect REST API
├── src/
│   ├── data_producer.py          # Streams Parquet data into Kafka topic
│   ├── interface.py              # PageRank and BFS via Neo4j GDS
│   └── tester.py                 # Automated test suite
├── scripts/
│   └── step3.sh                  # Post-install: label Neo4j pod + register connector
├── docs/
│   └── architecture.md           # Extended design notes
├── .gitignore
└── README.md
```

## Prerequisites

- [Docker Desktop](https://www.docker.com/products/docker-desktop/) (8+ GB RAM allocated)
- [Minikube](https://minikube.sigs.k8s.io/docs/start/)
- [Helm](https://helm.sh/docs/intro/install/)
- [kubectl](https://kubernetes.io/docs/tasks/tools/)
- Python 3.9+ with: `confluent-kafka`, `pyarrow`, `pandas`, `neo4j`

## Quick Start

### 1. Start the cluster

```bash
minikube start --cpus=4 --memory=7000 --driver=docker
helm repo add neo4j https://helm.neo4j.com/neo4j && helm repo update
```

### 2. Deploy infrastructure

```bash
kubectl apply -f k8s/zookeeper-setup.yaml
kubectl apply -f k8s/kafka-setup.yaml

# Wait for Zookeeper + Kafka to be Running
kubectl get pods -w

# Deploy Neo4j via Helm
helm install my-neo4j-release neo4j/neo4j -f k8s/neo4j-values.yaml
kubectl apply -f k8s/neo4j-service.yaml

# Wait for Neo4j pod to be Ready (~2-3 min for GDS plugin download)
kubectl wait --for=condition=Ready pod/my-neo4j-release-0 --timeout=300s

# Label the pod so neo4j-service selector matches
kubectl label pod my-neo4j-release-0 app=neo4j-standalone --overwrite

# Deploy Kafka Connect
kubectl apply -f k8s/kafka-neo4j-connector.yaml
kubectl apply -f k8s/kafka-connect-service.yaml
kubectl wait --for=condition=Ready pod -l app=kafka-neo4j-connector --timeout=300s
```

### 3. Expose services (separate terminals)

```bash
# Terminal A
kubectl port-forward svc/neo4j-service 7474:7474 7687:7687

# Terminal B
kubectl port-forward svc/kafka-service 9092:9092
```

### 4. Stream data and run analytics

```bash
# Download the dataset (~50 MB)
wget https://d37ci6vzurychx.cloudfront.net/trip-data/yellow_tripdata_2022-03.parquet

# Stream Bronx taxi trips into Kafka
python src/data_producer.py

# Run the test suite
python src/tester.py
```

## How It Works

### Data Flow

1. **Producer** reads the NYC Yellow Taxi Parquet file (March 2022), filters to 43 Bronx zones, and publishes each trip as a JSON message to the `nyc_taxicab_data` Kafka topic.

2. **Kafka Connect** (with the Neo4j Sink Connector) subscribes to the topic and executes this Cypher template for each message:
   ```cypher
   MERGE (a:Location {name: value.PULocationID})
   MERGE (b:Location {name: value.DOLocationID})
   MERGE (a)-[r:TRIP]->(b)
   SET r.distance = value.trip_distance, r.fare = value.fare_amount
   ```

3. **Neo4j** accumulates a graph of `(:Location)-[:TRIP]->(:Location)` relationships representing taxi traffic between Bronx zones.

### Algorithms

**PageRank** — Identifies the most "important" taxi zones (high inbound traffic from other important zones). Runs via `gds.pageRank.stream` with configurable edge weights (`distance` or `fare`).

**BFS (Breadth-First Search)** — Explores the graph layer-by-layer from a starting zone. Runs via `gds.bfs.stream` and returns an ordered traversal list.

Both use the Neo4j Graph Data Science library's standard project → stream → drop pattern.

### Kafka Dual-Listener Configuration

Kafka is configured with two advertised listeners because external clients (via `kubectl port-forward`) see `localhost:9092`, while in-cluster clients (Kafka Connect) see `kafka-service:29092`. A single listener cannot satisfy both.

## Key Design Decisions

- **Helm for Neo4j** — StatefulSets with PVCs, init containers, and plugin management are complex; the Helm chart handles it correctly.
- **Separate Kafka Connect pod** — Decouples the streaming bridge from both Kafka and Neo4j, allowing independent scaling and restarts.
- **GDS over manual Cypher** — The Graph Data Science library provides optimized, in-memory algorithm execution rather than traversal-based Cypher queries.
- **MERGE over CREATE** — Idempotent graph writes allow safe message replay without duplicate nodes.

## Cleanup

```bash
kubectl delete -f k8s/kafka-neo4j-connector.yaml
kubectl delete -f k8s/kafka-connect-service.yaml
helm uninstall my-neo4j-release
kubectl delete pvc --all
kubectl delete -f k8s/kafka-setup.yaml
kubectl delete -f k8s/zookeeper-setup.yaml
minikube stop
```

## License

MIT
