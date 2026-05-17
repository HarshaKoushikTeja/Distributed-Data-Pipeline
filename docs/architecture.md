# Architecture Notes

## Why Two Kafka Listeners?

Kafka's wire protocol returns an "advertised address" after the initial client handshake. All subsequent traffic flows to that address. The problem: external clients (data_producer.py on the host) reach Kafka via `kubectl port-forward`, so from their perspective the broker is at `localhost:9092`. But in-cluster clients (the Kafka Connect pod) cannot reach `localhost` — they need `kafka-service:29092`.

A single advertised listener satisfies one population and breaks the other. The solution is two listeners:
- `PLAINTEXT://localhost:9092` — advertised to external clients
- `PLAINTEXT_INTERNAL://kafka-service:29092` — advertised to in-cluster clients

Both are mapped to the `PLAINTEXT` security protocol via `KAFKA_LISTENER_SECURITY_PROTOCOL_MAP`.

## Service Discovery and Label Selectors

The provided `neo4j-service.yaml` selects pods with `app: neo4j-standalone`, but the Neo4j Helm chart creates pods with `app: my-neo4j-release`. This mismatch causes the Service to have zero endpoints — connections to `neo4j-service:7687` silently fail.

The fix is a post-install `kubectl label pod my-neo4j-release-0 app=neo4j-standalone --overwrite` command, integrated into `scripts/step3.sh`.

This is a general Kubernetes lesson: Services and Pods are connected only through label selectors evaluated at runtime. Any mismatch manifests as missing connectivity, not as a configuration error.

## Neo4j Auth Rate Limiting

Neo4j's authentication rate-limiter triggers an exponential lockout after repeated failed attempts. When combined with Kafka Connect's aggressive retry loop (`errors.tolerance: all`), a transient connectivity issue during startup can cascade into a permanent lockout where every retry fails, extending the lockout, causing the next retry to fail.

Mitigation strategies:
1. Ensure Neo4j is fully healthy before deploying the connector
2. Verify the `neo4j-service` endpoints are populated before any client connects
3. If lockout occurs: delete the Neo4j PVC + secret, reinstall fresh, and redeploy the connector AFTER verifying auth works

## Graph Data Model

```
(:Location {name: <int zone_id>})
    -[:TRIP {distance: <float>, fare: <float>}]->
(:Location {name: <int zone_id>})
```

- 43 Bronx taxi zones → up to 43 Location nodes
- Each unique (pickup, dropoff) pair → one TRIP relationship
- MERGE semantics: last-write-wins on properties, no duplicate nodes
