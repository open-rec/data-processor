# OpenRec Data Processor v0.2.7

- Separate serializable records, catalog validation, projection logic and utility classes in feature-core.
- Share the same message processing and serving projections between Spark and Flink. Preserve the serialized record names and identifiers from v0.2.6.
- Build both jobs against rec-proto 0.2.7. Keep the Kafka envelope and Hive tables unchanged.

## Upgrade and rollback

Install the matching rec-server protocol before building. Submit either
`rec-spark-0.2.7.jar` or `rec-flink-0.2.7.jar` with the corresponding
engine. Update direct imports of processing helpers to the new packages.

Stop the previous job and retain its checkpoints and offsets before cutover.
Verify projections, deletions and history on the selected engine. For rollback,
stop the new job and restore the previous JAR with its saved state.
