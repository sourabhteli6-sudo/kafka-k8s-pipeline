# Implementation and verification status

Implemented on 16 November 2026 from the Kafka Kubernetes Pipeline implementation review, with the selected scope of Phases 1-2 plus CI gating. Phase 3 remains future work.

| Review item | Implementation | Verification |
| --- | --- | --- |
| 1. Strimzi/Kafka compatibility | Pinned Strimzi 0.46.0, Kafka 4.0.0, KRaft node pool; ordered readiness waits | Compared with official release example; fresh cluster execution pending CI |
| 2. Images/policies | Matching local defaults, configurable policies and pull secrets, full commit registry tags | Local and registry Helm renders pass; registry startup not executed locally |
| 3. Release isolation | Instance labels in all selectors/pod labels; configurable resources; separate default consumer groups | Helm lint passes; two-release runtime isolation check added to smoke test |
| 4. Event behavior | UUID identity, separate sequence, Jackson event model, key hashing, configurable interval | Producer unit tests pass |
| 5. Processing/offsets | Extracted processor, manual per-partition next offsets after complete batch; fail-fast replay policy | Consumer unit tests pass; real broker replay/restart test added, execution pending Docker |
| 6. Shutdown | Signaling hooks, consumer wakeup, bounded producer send and client close, 30-second pod grace | Consumer wakeup unit tests pass; SIGTERM/pod replacement checks added to cluster smoke |
| 7. Tests/CI | Unit tests, Testcontainers suite, disposable Kind/Strimzi smoke, publication gated on tests | Seven unit tests pass; integration suite compiles; unavailable-broker test passes; Docker and cluster tests pending CI |

Local checks: both Maven packages build on Java 21 with release target 17; Helm 3.17.3 lint and local/registry template rendering pass; actionlint 1.7.7 and Bash syntax validation pass. The broker-unavailable test confirms Kafka's metadata timeout is returned as the cause of the failed send future. Its expected duration is about five seconds.

This workstation has no Docker daemon, kubectl or local Kubernetes cluster. Therefore no successful container startup, fresh-cluster installation, live event delivery, broker-backed replay or SIGTERM result is claimed here. The CI workflow contains those checks and must pass before treating the demo as verified. Its registry-mode manifest is also checked by Kubernetes server dry-run; actual registry pull authentication is environment-specific.

Console processing has no durable business side effects and can print duplicates on replay. Durable sink deduplication and exactly-once processing are not implemented. The single broker's ephemeral storage does not retain data across broker replacement. Monitoring, application health probes, mTLS, Avro, DLQ, persistent storage, broker fault tolerance and deployment into an external environment remain outside the selected scope.
