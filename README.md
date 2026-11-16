# Kafka Event Pipeline on Kubernetes

Java producer -> Kafka `sample-events` (three partitions) -> Java consumer.
Producer and consumer run as Deployments; Strimzi manages the Kafka broker/controller infrastructure.

## Versions and guarantees

This disposable demo pins **Strimzi 0.46.0**, **Kafka 4.0.0** and KRaft metadata version **4.0-IV3**, following the [release's single-node example](https://github.com/strimzi/strimzi-kafka-operator/blob/0.46.0/examples/kafka/kafka-single-node.yaml). It uses one combined controller/broker and ephemeral storage. It has **no broker-failure tolerance or data retention guarantee across broker replacement**. `acks=all` acknowledges only this one replica. Do not apply these resources as a migration of an existing ZooKeeper or data-bearing cluster.

Containers build and run on Java 21; Maven compiles against the Java 17 API/bytecode target. Kafka clients also use 4.0.0. Local Maven builds require JDK 17+ and Maven 3.9+. CI uses Java 21 and Kubernetes 1.32.2.

CI pins [Kind 0.27.0 and its Kubernetes 1.32.2 node image](https://github.com/kubernetes-sigs/kind/releases/tag/v0.27.0) together, including the image digest. Kind 0.26 cannot load application images into these containerd 2.x nodes.

## Fresh Minikube setup

Prerequisites: Docker, Minikube, kubectl and Helm 3. Python 3 is needed for the automated delivery check. Commands below use Bash; run them from the repository root (on Windows use Git Bash or WSL with access to Docker).

```bash
minikube start -p kafka-pipeline --kubernetes-version=v1.32.2 --cpus=4 --memory=6144
kubectl create namespace kafka
helm upgrade --install strimzi-cluster-operator strimzi-kafka-operator \
  --repo https://strimzi.io/charts/ --version 0.46.0 -n kafka --wait --timeout=300s
kubectl wait deployment/strimzi-cluster-operator -n kafka --for=condition=Available --timeout=300s
kubectl wait crd/kafkas.kafka.strimzi.io crd/kafkanodepools.kafka.strimzi.io crd/kafkatopics.kafka.strimzi.io --for=condition=Established --timeout=60s
kubectl apply -f k8s/kafka-node-pool.yaml -f k8s/kafka-cluster.yaml
kubectl wait kafka/my-cluster -n kafka --for=condition=Ready --timeout=600s
kubectl apply -f k8s/topics.yaml
kubectl wait kafkatopic/sample-events -n kafka --for=condition=Ready --timeout=120s

docker build -t sample-producer:v1 ./producer
docker build -t sample-consumer:v1 ./consumer
minikube -p kafka-pipeline image load sample-producer:v1
minikube -p kafka-pipeline image load sample-consumer:v1
helm install event-pipeline ./helm/event-pipeline -n kafka \
  --set producer.image=sample-producer:v1 \
  --set consumer.image=sample-consumer:v1 \
  --set producer.imagePullPolicy=Never \
  --set consumer.imagePullPolicy=Never
kubectl rollout status deployment/event-pipeline-producer -n kafka --timeout=180s
kubectl rollout status deployment/event-pipeline-consumer -n kafka --timeout=180s
python3 scripts/verify_delivery.py
```

The delivery check waits for an event UUID to appear in both application logs with identical topic, partition, offset, key and JSON payload. This also exercises resolution of the advertised broker addresses from application pods. It fails on missing delivery or application startup errors after a bounded wait. For manual inspection:

```bash
kubectl get kafkatopic sample-events -n kafka -o yaml
kubectl logs -f deployment/event-pipeline-consumer -n kafka
```

## Registry images

CI publishes the **exact images used in the Kubernetes smoke test** as `ghcr.io/<owner>/<repo>/producer:<full-commit-sha>` and `consumer:<full-commit-sha>`, only after unit, broker integration and cluster smoke jobs succeed on main. PRs do not log in or publish. Use the lowercase repository path and a successful run's full commit SHA; no moving `latest` tag is needed.

```bash
IMAGE_PREFIX=ghcr.io/sourabhteli6-sudo/kafka-k8s-pipeline
COMMIT=<full-commit-sha-from-successful-CI>
helm upgrade --install event-pipeline ./helm/event-pipeline -n kafka \
  --set producer.image="$IMAGE_PREFIX/producer:$COMMIT" \
  --set consumer.image="$IMAGE_PREFIX/consumer:$COMMIT" \
  --set producer.imagePullPolicy=IfNotPresent \
  --set consumer.imagePullPolicy=IfNotPresent \
  --wait --timeout=180s
python3 scripts/verify_delivery.py
```

For private packages, create a namespace-local registry Secret using your registry's credentials and add `--set 'imagePullSecrets[0].name=ghcr-pull'`. Credentials are not included in the chart or images. Registry mode requires no image preloading. The automated smoke job uses loaded images; registry authentication and registry-mode startup require validation in your target environment.

## Application behavior

Events have a UUID `eventId`, a process-local `sequence`, `type`, `source` and epoch-millisecond `timestamp`. Sequence numbers restart; UUIDs distinguish events across replicas/restarts. Jackson serializes the defined Java event record. The three repeating keys demonstrate Kafka's hash-based key ordering; they do **not** guarantee equal distribution or one key per partition. Ordering applies within a partition, not across independent producers.

| Environment variable | Default | Meaning |
| --- | --- | --- |
| `KAFKA_BOOTSTRAP_SERVERS` | `my-cluster-kafka-bootstrap.kafka:9092` | Internal plaintext listener |
| `KAFKA_TOPIC` | `sample-events` | Source topic |
| `PUBLISH_INTERVAL_MS` | `2000` | Nonnegative producer delay after acknowledgement |
| `MAX_EVENTS` | `0` | Producer event limit; zero means unlimited (useful for process tests) |
| `KAFKA_GROUP_ID` | `sample-consumer-group` standalone | Consumer group; Helm defaults to `<release>-consumer` |

Helm exposes replica counts, resources, image policies, pull secrets, interval and termination grace period in `values.yaml`. Each release selects its own pods. Independent releases use independent groups; set `kafka.consumerGroupId` explicitly to distribute work between releases.

The consumer's successful operation is a checked console write. Automatic offset commits are disabled. A complete successful batch commits the **next offset per partition**. Any processing/commit failure exits the application, closes the consumer and leaves uncommitted records for replay on restart. A failed record blocks the batch, including otherwise successful partitions. This fail-fast policy deliberately has no retry loop, skip or DLQ. Console lines can repeat after a failure; console output is not a durable business sink, and manual commits do not provide exactly-once processing. A future durable sink must deduplicate by `eventId` in the same transaction as its business write.

Processing remains synchronous on the poll thread, with at most 100 records per poll and Kafka's default five-minute poll interval. Rebalances cannot commit beyond completed batches: any commit rejected after ownership loss fails the process and causes replay. There are no asynchronous in-flight tasks to drain. Custom processors must finish within the poll interval or reduce batch size/adjust that interval.

SIGTERM signals the producer's interruptible delay and lets bounded sends finish before a five-second close. The consumer hook signals shutdown and calls `wakeup()`; its owning thread closes it. A shutdown during commit can replay the processed batch. Unexpected wakeups and application errors fail the process. Keep `terminationGracePeriodSeconds` at least 30 seconds for the configured timeouts. These hooks do not handle SIGKILL.

## Tests and CI

```bash
mvn --batch-mode -f producer/pom.xml clean install
mvn --batch-mode -f consumer/pom.xml clean install
# Requires a working Docker daemon; starts apache/kafka-native:4.0.0.
mvn --batch-mode -f tests/integration/pom.xml verify
helm lint helm/event-pipeline --strict
helm template event-pipeline helm/event-pipeline
```

Unit tests cover event identity/serialization, configuration, offsets, processing failure and shutdown wakeups. The Testcontainers suite publishes a unique event on a unique topic/group, forces a failure before commit, verifies replay, commits and verifies restart, and checks bounded failure with an unavailable broker. No durable-side-effect deduplication is claimed.

Integration tests pin [Testcontainers 1.21.4](https://github.com/testcontainers/testcontainers-java/releases/tag/1.21.4) for compatibility with recent Docker Engine API requirements. Earlier versions such as 1.20.6 can report `Could not find a valid Docker environment` because they request API 1.32, which newer engines reject. CI prints `docker version` before the tests to make this mismatch visible.

For the full smoke test, create a **fresh disposable** cluster, build/load the two default images, then run `bash scripts/smoke.sh`. It installs the pinned Strimzi resources, verifies three partitions and delivery for two isolated Helm releases, sends SIGTERM through pod deletion, checks shutdown logs and verifies delivery after pod replacement. CI provisions a disposable Kind cluster for this. It gates image publishing, but does not deploy to a persistent external environment.

Local verification status for this change is recorded in [docs/implementation-status.md](docs/implementation-status.md). A configured CI workflow is not evidence that its cluster tests have passed; check the actual run before claiming a verified deployment.

## Upgrading the old chart

The new instance label changes immutable Deployment selectors. For a **disposable demo only**, uninstall the old application release, then reinstall using the setup or registry command above:

```bash
helm uninstall event-pipeline -n kafka
# Re-run helm install with the desired image settings.
```

This briefly stops both applications. It does not migrate an existing Kafka cluster or its data. Use a new disposable Minikube profile for the KRaft demo instead of overwriting a ZooKeeper deployment. To roll back an application-only upgrade after the new selectors are in place, use `helm history event-pipeline -n kafka` then `helm rollback event-pipeline <revision> -n kafka --wait`, followed by the delivery check. This rollback does not roll back broker versions or data.

## Roadmap outside Phases 1-2

- Kafka Exporter, Prometheus/Grafana, application progress metrics and reliable health probes.
- mTLS identities and least-privilege ACLs, including tested certificate rotation.
- Schema Registry and Avro with compatibility and JSON migration tests.
- Meaningful validation/processing, bounded retries, DLQ and controlled replay.
- Environment-specific deployment credentials, release promotion and external deployment automation.
- Persistent storage and multi-broker replication, with data-retention and broker-loss tests.

## Cleanup

Stopping Minikube preserves the cluster for reuse:

```bash
minikube stop -p kafka-pipeline
```

**Destructive cleanup:** the following deletes the entire disposable profile and all its data:

```bash
minikube delete -p kafka-pipeline
```
