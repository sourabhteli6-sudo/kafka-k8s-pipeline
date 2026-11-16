#!/usr/bin/env bash
set -euo pipefail
# Run only against a disposable cluster. Images must already be loaded into its nodes.
kubectl create namespace kafka --dry-run=client -o yaml | kubectl apply -f -
helm upgrade --install strimzi-cluster-operator strimzi-kafka-operator \
  --repo https://strimzi.io/charts/ --version 0.46.0 -n kafka --wait --timeout=300s
kubectl wait -n kafka deployment/strimzi-cluster-operator --for=condition=Available --timeout=300s
kubectl wait crd/kafkas.kafka.strimzi.io crd/kafkanodepools.kafka.strimzi.io crd/kafkatopics.kafka.strimzi.io --for=condition=Established --timeout=60s
kubectl apply -f k8s/kafka-node-pool.yaml -f k8s/kafka-cluster.yaml
kubectl wait -n kafka kafka/my-cluster --for=condition=Ready --timeout=600s
kubectl apply -f k8s/topics.yaml
kubectl wait -n kafka kafkatopic/sample-events --for=condition=Ready --timeout=120s
partitions=$(kubectl get kafkatopic sample-events -n kafka -o jsonpath='{.spec.partitions}')
test "$partitions" = 3
helm template registry ./helm/event-pipeline -n kafka \
  --set producer.image=ghcr.io/example/producer:test \
  --set consumer.image=ghcr.io/example/consumer:test \
  --set producer.imagePullPolicy=IfNotPresent \
  --set consumer.imagePullPolicy=IfNotPresent \
  --set 'imagePullSecrets[0].name=registry' | kubectl apply --dry-run=server -n kafka -f -
helm upgrade --install event-pipeline ./helm/event-pipeline -n kafka --wait --timeout 180s
python3 scripts/verify_delivery.py --timeout 120
# A second release must select only its own pods, with an independent consumer group.
helm install isolation ./helm/event-pipeline -n kafka --wait --timeout 180s
python3 scripts/verify_delivery.py --release isolation --timeout 120
for release in event-pipeline isolation; do
  for component in producer consumer; do
    selector=$(kubectl get deployment "$release-$component" -n kafka -o jsonpath='{.spec.selector.matchLabels.app\.kubernetes\.io/instance}')
    test "$selector" = "$release"
  done
done
# SIGTERM through a rollout must invoke the hooks and stay inside the pod grace period.
for component in producer consumer; do
  pod=$(kubectl get pod -n kafka -l "app.kubernetes.io/instance=event-pipeline,component=$component" -o jsonpath='{.items[0].metadata.name}')
  kubectl logs -f "$pod" -n kafka > "/tmp/$component-shutdown.log" 2>&1 &
  log_pid=$!
  sleep 1
  kubectl delete pod "$pod" -n kafka --wait=true --timeout=40s
  wait "$log_pid" || true
  grep -Eq '(Producer stopping normally|Consumer stopped normally)' "/tmp/$component-shutdown.log"
done
kubectl rollout status deployment/event-pipeline-producer -n kafka --timeout=180s
kubectl rollout status deployment/event-pipeline-consumer -n kafka --timeout=180s
python3 scripts/verify_delivery.py --timeout 120
