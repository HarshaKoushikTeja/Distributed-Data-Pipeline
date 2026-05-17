#!/bin/bash
# step3.sh - Apply the Kafka Connect deployment, ensure the Neo4j pod
# has the `app: neo4j-standalone` label that neo4j-service.yaml selects
# on, and wait until the Neo4j sink connector is registered and RUNNING.
#
# Why the kubectl label step:
#   The provided neo4j-service.yaml (which we cannot modify) selects
#   pods with `app: neo4j-standalone`. The Neo4j Helm chart (current
#   versions) gives the pod its own labels (`app: my-neo4j-release`,
#   etc.) and the key for injecting custom pod labels has shifted
#   across chart versions. Applying the label explicitly with
#   kubectl after install is the version-independent way to make
#   neo4j-service route correctly.

set -euo pipefail

echo ">> Ensuring Neo4j pod has the label 'app=neo4j-standalone' so"
echo "   neo4j-service.yaml's selector can find it ..."
# Wait for the Neo4j pod to exist before trying to label it.
kubectl wait --for=condition=Ready \
  pod/my-neo4j-release-0 \
  --timeout=300s || true
kubectl label pod my-neo4j-release-0 app=neo4j-standalone --overwrite || true

echo ">> Applying kafka-neo4j-connector.yaml ..."
kubectl apply -f kafka-neo4j-connector.yaml

echo ">> Waiting for kafka-connect pod to be Ready ..."
kubectl wait --for=condition=Ready pod -l app=kafka-neo4j-connector --timeout=300s

echo ">> kafka-connect pod is Ready. Waiting for the sink connector"
echo "   to finish self-registration (init.sh runs inside the pod) ..."

# Port-forward the Connect REST API to localhost so we can poll it.
kubectl port-forward svc/kafka-connect-service 8083:8083 >/dev/null 2>&1 &
PF_PID=$!
trap "kill $PF_PID 2>/dev/null || true" EXIT

# Give the port-forward a moment to establish.
sleep 5

echo ">> Creating Neo4j sink connector manually..."

curl -X POST http://localhost:8083/connectors \
  -H "Content-Type: application/json" \
  -d '{
    "name": "Neo4jSinkConnectorJSONString",
    "config": {
      "connector.class": "streams.kafka.connect.sink.Neo4jSinkConnector",
      "topics": "nyc_taxicab_data",
      "tasks.max": "1",

      "neo4j.server.uri": "bolt://my-neo4j-release:7687",
      "neo4j.authentication.type": "BASIC",
      "neo4j.authentication.basic.username": "neo4j",
      "neo4j.authentication.basic.password": "processingpipeline",

      "key.converter": "org.apache.kafka.connect.storage.StringConverter",
      "value.converter": "org.apache.kafka.connect.json.JsonConverter",
      "value.converter.schemas.enable": "false",

      "neo4j.topic.cypher.nyc_taxicab_data": "MERGE (a:Location {name: value.PULocationID}) MERGE (b:Location {name: value.DOLocationID}) MERGE (a)-[r:TRIP]->(b) SET r.distance = value.trip_distance, r.fare = value.fare_amount"
    }
  }'

# Poll until the connector reports RUNNING (init.sh inside the pod
# may take 60-120s to finish the curl POST on a cold start).
ATTEMPTS=0
MAX_ATTEMPTS=60
while [ $ATTEMPTS -lt $MAX_ATTEMPTS ]; do
  STATE=$(curl -s http://localhost:8083/connectors/Neo4jSinkConnectorJSONString/status \
            2>/dev/null \
          | python3 -c "import sys,json; \
              d=json.load(sys.stdin); \
              print(d.get('connector',{}).get('state','MISSING'))" \
            2>/dev/null \
          || echo "MISSING")

  if [ "$STATE" = "RUNNING" ]; then
    echo ">> Neo4j sink connector is RUNNING. Pipeline is live."
    exit 0
  fi

  echo "   (attempt $((ATTEMPTS+1))/$MAX_ATTEMPTS) connector state: $STATE"
  ATTEMPTS=$((ATTEMPTS+1))
  sleep 5
done

echo "!! Connector did not reach RUNNING state within the timeout."
echo "!! Inspect with: kubectl logs -l app=kafka-neo4j-connector --tail=200"
exit 1
