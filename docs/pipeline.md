# Pipeline and delivery

[OpenRec Real-Time Data Processor](../README.md)

## Pipeline organization

Both engines use `source/`, `process/`, `sink/`, and `job/` packages. Sources expose native
`DataStream<String>` (Flink) or a `Dataset<Row>` with a `json` column (Spark); jobs accept these
streams independently of their source. Add another source by producing the same input contract.
Spark's `HistoryEntitySource` supplies bounded mutation history for recovery.

- `EntityProjectionJob` assembles entity serving projection and durable history writes.
- `FeatureAggregationJob` assembles event updates, engine-managed state, and snapshot sinks.
- Spark's `FeatureRebuildJob` coordinates the existing startup recovery from durable history,
  including refreshing inactive entities. It is part of startup, not a separate submitted job.

`feature-core` owns engine-neutral feature computation and `process.ServingProjection` owns
shared user/item/event serving rules. Its `Store` port isolates these rules from Redis clients;
engine adapters own connections and the existing Redis mutation fence. Engine-specific state
stays in Flink's `EventFeatureProcessFunction` and Spark's `FeatureAggregationProcess`.
Storage-specific sinks own Elasticsearch, Redis, HBase, and HDFS writes. Spark composite sinks retain one
`foreachBatch` boundary and the existing history-before-serving write order; they do not provide
a transaction across stores.

`DpJob` and `SparkFeatureJob` share the `NewItemProjection` document and
version rules in this repository's `feature-core` module. The rec-server
protocol supplies only entity and mutation types. The Spark driver prepares
the Elasticsearch index once before starting the item stream. Flink prepares
it when opening each item sink. Executors need HTTPS access for writes.
Rehearse checkpoint recovery before upgrading a live job.

## Delivery and compatibility

The two engines implement the same projection contract but are alternative deployments, not an
active/active pair. Their default consumer groups are distinct, so starting both processes every
message twice. Redis user/item writes and HBase user/item row keys are idempotent; event history and
Hive/HDFS output are append-oriented and can contain duplicates after retries or dual-engine runs.
Offline readers must collapse mutations by entity id and event time and apply the latest DELETE
tombstone.

Flink checkpoints every 60 seconds and allows 30 seconds of event-time disorder by default. Spark
uses the HDFS checkpoint path configured in `dp.properties`. Preserve or deliberately migrate these
locations during an engine upgrade; checkpoint files are recovery state, not training input.

Spark feature state now uses `features-json-v1-catalog-<version>` beneath that root.
The old `features` Kryo checkpoint is retained, since changing feature classes can make its
binary state unreadable only when an old entity next receives an event. On first start without
a committed checkpoint in the new namespace, the job reconstructs state from all durable
`hdfs.output/hive/event` mutation history, refreshes inactive Redis feature snapshots, then
replays retained Kafka events with the same identity/tombstone deduplication. Raw user/item/event
checkpoints are unchanged. Recovery requires complete history; a legacy checkpoint with no
history fails explicitly. Keep history and old checkpoints for rollback. Bump the JSON state
namespace when making incompatible accumulator changes, even if the catalog version is unchanged.

This repository currently builds Java 21 bytecode against Flink 2.2.1, Spark 4.0.4/Scala 2.13,
HBase 2.5.10, and the Kafka endpoints supplied by `bigdata-platform`. Compile-time success on a newer
JDK does not establish cluster-runtime compatibility; upgrade the corresponding platform image and
run the cluster deletion, persistence, and recall acceptance flows together.

For existing installations, stop jobs and back up checkpoints before replacing engines. Do not mix
Spark 3/Scala 2.12 drivers with Spark 4/Scala 2.13 workers. A synthetic Spark 3.5.3 to 4.0.4 JSON-state
restore was verified, but actual installation state still needs a copy-based rehearsal. Flink 1.x to
2.x savepoint compatibility is not guaranteed; preserve old savepoints and complete mutation history.
