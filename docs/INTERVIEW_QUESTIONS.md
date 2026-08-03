# Kafka Interview Questions & Answers

This file contains common Kafka- and project-related interview questions with concise answers. Use it as interview prep or to include with your repo.

---

## 1. What is Apache Kafka and how does it differ from a traditional message queue?

- Answer: Kafka is a distributed event streaming platform that stores records in immutable logs (topics). Unlike point-to-point queues, Kafka allows multiple consumers to independently read the same data, supports high throughput, durability, and message replay.

## 2. Core concepts: producer, consumer, topic, partition, offset

- Answer: Producer writes messages to a topic; consumer reads messages. A topic groups similar messages and is split into partitions for parallelism. Each record in a partition has a monotonically increasing offset that uniquely identifies it.

## 3. Why partitions?

- Answer: Partitions provide horizontal scalability and parallelism and define ordering guarantees (ordering only within a partition).

## 4. What is a consumer group?

- Answer: A consumer group is a set of consumers that coordinate to consume a topic; each partition is assigned to only one consumer in the group, enabling load balancing and fault tolerance.

## 5. Message key and headers: why use them?

- Answer: `key` controls partitioning (used to route related messages to the same partition) and preserve order for a key. `headers` carry metadata (e.g., event type, trace IDs) without changing the message payload.

## 6. Delivery semantics: at-least-once vs exactly-once

- Answer: At-least-once (default) may produce duplicates on retries. Exactly-once requires Kafka transactions and idempotent producers—more complex but achievable for strict guarantees.

## 7. How do you produce messages in Node.js with `kafkajs`?

- Answer: Create a producer, connect, and call `producer.send({ topic, messages: [{ key, value, headers }] })`. Ensure topic exists and handle connection errors and retries.

## 8. How do you consume reliably in `kafkajs`?

- Answer: Use a consumer with `groupId`, subscribe to the topic, process messages in `eachMessage`, and commit offsets after successful processing (or use autoCommit with care).

## 9. How is batching beneficial?

- Answer: Sending multiple messages in one request reduces network overhead, increases throughput, and can improve producer latency under load.

## 10. Common production issues and mitigations

- Kafka unavailable: implement retries with backoff and health checks.
- Topic not found: create topics during deployment or use admin APIs to ensure creation.
- Consumer lag: scale consumers, increase partitions, or optimize processing.
- Serialization errors: standardize schemas (JSON, Avro) and validate before producing.

## 11. Why have `/health` endpoints?

- Answer: Health endpoints let orchestration and monitoring systems verify service readiness and liveness and can be used in deployment readiness probes.

## 12. When should you partition your topic more?

- Answer: Increase partitions when you need higher parallelism for consumers or expect higher throughput; note this changes ordering guarantees across partitions.

## 13. How to approach testing locally?

- Answer: Use Docker Compose to run Kafka and Zookeeper locally, run the producer and consumer servers, and test via HTTP endpoints. Add integration tests that spin up Kafka in CI if possible.

## 14. Design & behavioral questions (short prompts you may be asked)

- Describe how you would make the system resilient to broker failures.
- How would you perform schema evolution safely for messages in production?
- Discuss tradeoffs between exactly-once and at-least-once delivery in our project context.
- Walk me through how you'd debug consumer lag in production.

---

If you want these organized as flashcards or JSON for programmatic display on your GitHub pages, tell me which format you prefer and I'll add it.

---

## Advanced & Operational Questions

### 15. What is replication in Kafka and why is it important?

- Answer: Replication copies partitions across multiple brokers (replicas). It provides fault tolerance — if a broker fails, another replica can serve as leader. Replication factor should be >= 2 (commonly 3) for production.

### 16. What is ISR (in-sync replica) and why does it matter?

- Answer: ISR is the set of replicas that are fully caught up with the leader. Kafka only guarantees durability from replicas in ISR. If ISR shrinks, durability and availability tradeoffs change.

### 17. What are `acks` in the producer config and their tradeoffs?

- Answer: `acks=0` (no ack, fastest, lossy), `acks=1` (leader ack only, moderate durability), `acks=all` (waits for ISR, highest durability). Use `acks=all` plus proper replication for safety.

### 18. How do `min.insync.replicas` and `acks=all` work together?

- Answer: `min.insync.replicas` defines how many replicas must acknowledge writes for `acks=all` to succeed. It helps prevent data loss during broker failures if set >1.

### 19. What causes consumer rebalances and how to mitigate them?

- Answer: Rebalances occur when consumers join/leave the group, partitions change, or session timeouts expire. Mitigate by increasing `session.timeout.ms`, using static group membership, reducing frequency of consumer restarts, and optimizing partition assignment strategy.

### 20. How does Kafka ensure message ordering?

- Answer: Ordering is guaranteed per partition. Messages with the same key map to the same partition (if using default partitioner), preserving their order.

### 21. What is log compaction vs time/size-based retention?

- Answer: Log compaction keeps the latest value for each key indefinitely (useful for changelogs), while retention policies (time-based/size-based) delete older messages after thresholds.

### 22. Explain producer idempotence and retries.

- Answer: Idempotent producers (enable `enable.idempotence=true` in some clients) assign sequence numbers to prevent duplicates on retries. Combined with acks and retries configuration, they reduce duplicates.

### 23. What are Kafka transactions and when to use them?

- Answer: Transactions allow exactly-once semantics across multiple partitions and topics by grouping writes and consumer offsets together. Use when end-to-end exactly-once guarantees are required (e.g., financial transfers).

### 24. How do you perform schema management and evolve schemas safely?

- Answer: Use a schema registry (Avro/Protobuf/JSON Schema) with backward/forward/compatible rules. Version schemas, validate before producing, and use compatibility checks to prevent breaking consumers.

### 25. What is a SerDe and why is it important?

- Answer: Serializer/Deserializer (SerDe) converts between bytes on the wire and in-memory objects. Proper SerDes ensure compatibility and efficient wire formats.

### 26. How to secure Kafka? (authentication, authorization, encryption)

- Answer: Use TLS for encryption, SASL (SCRAM, OAuth, Kerberos) for authentication, and ACLs for authorization. Ensure broker/client configs and certificates are managed securely.

### 27. How do you monitor Kafka health and performance?

- Answer: Monitor broker metrics (request rates, ISR size, under-replicated partitions), producer/consumer client metrics (outgoing/lag), and system metrics (disk, CPU, network). Use Prometheus + Grafana or a hosted solution.

### 28. What is consumer lag and how do you track it?

- Answer: Consumer lag is the difference between latest partition offset and consumer offset. Track via consumer group offsets (`kafka-consumer-groups.sh`), monitoring metrics, or Kafka UI.

### 29. How do you handle poison messages?

- Answer: Implement retry with exponential backoff, move failing messages to a dead-letter topic after threshold, add validation and schema checks, and provide visibility for manual inspection.

### 30. How to scale producers and consumers?

- Answer: Scale producers horizontally (stateless) behind load balancers; scale consumers by adding instances in the same consumer group and increasing topic partitions.

### 31. How do you back up or export Kafka data?

- Answer: Use `kafka-exporter` tools, MirrorMaker 2 for cross-cluster replication, or consumer-side export jobs. For long-term storage, stream to S3 or a data lake.

### 32. How do you run integration tests that require Kafka?

- Answer: Use Docker Compose to spin up Kafka/Zookeeper in test suites, or use lightweight embedded Kafka test harnesses (Java). In CI, run a Kafka container or use managed test clusters.

### 33. What is MirrorMaker and why use it?

- Answer: MirrorMaker (2) replicates topics across clusters for geo-replication, migration, or cross-region failover.

### 34. How do you tune Kafka performance?

- Answer: Tune batch sizes, linger.ms, compression (snappy/lz4), broker JVM and OS settings, network and disk throughput, and partition count. Profile bottlenecks first.

### 35. What's the role of Zookeeper historically and KRaft now?

- Answer: Historically Kafka used Zookeeper for metadata and leader election. Newer Kafka versions support KRaft (Kafka Raft) mode to remove Zookeeper and manage metadata natively.

### 36. What operational runbooks should you have for Kafka?

- Answer: Rebalance handling, broker failure recovery, restoring from backups, handling under-replicated partitions, rolling upgrades, and certificate/key rotation.

### 37. What are common CI/CD considerations for Kafka clients?

- Answer: Ensure tests run against a Kafka test instance, avoid testing against prod Kafka, automate schema registry validation, and include health checks and graceful shutdown handling in deployments.

### 38. How do you design for observability in this project?

- Answer: Expose metrics (message rates, latencies, errors), structured logs (with correlation IDs), distributed tracing for end-to-end flows, and add alerting for lag/under-replicated partitions.

### 39. Explain partitioning strategies beyond default hashing

- Answer: Custom partitioners can route based on business keys (user id, geo). Other strategies include round-robin, sticky partitioning for batching, or consistent hashing for rebalancing minimization.

### 40. Security question: how to protect sensitive data in messages?

- Answer: Avoid sending PII when possible; use tokenization or encrypt sensitive fields client-side; restrict access using ACLs; ensure logs and backups are encrypted.

---

If you'd like, I can also:

- Generate flashcard JSON/CSV of these questions for practice tools.
- Create a short `docs/INTERVIEW_PREP.md` with study tips and links.
- Add a link to `docs/INTERVIEW_QUESTIONS.md` in `README.md` and a short note about the `.bat` files.

Tell me which of these you'd like next and I'll update the repo.
