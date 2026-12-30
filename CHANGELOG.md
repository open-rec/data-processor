# Changelog

## 0.2.7 — 2026-12-30

- Separate serializable records, catalog validation, projection logic and utility classes in feature-core.
- Share the same message processing and serving projections between Spark and Flink. Preserve the serialized record names and identifiers from v0.2.6.
- Build both jobs against rec-proto 0.2.7. Keep the Kafka envelope and Hive tables unchanged.

## 0.2.6 — 2026-12-29

- Build both streaming engines against rec-proto 0.2.6 and pin CI to the matching rec-server revision.
- Keep the existing Kafka envelope, streaming projections and history schemas. Use the matching versioned Spark and Flink JARs.

## 0.2.5 — 2026-12-29

- Route experiment decisions and outcomes from Kafka to UTC history partitions in both Flink and Spark.
- Preserve attribution fields on event history. Deploy the matching rec-server contract and topic configuration before enrolling traffic.

## 0.2.3 — 2026-12-28

- Project item changes into the live Elasticsearch index for New from both Spark and Flink. The shared feature-core module owns document versions, deletion and visibility semantics.
- Publish feature changes for incremental rank-engine refresh. Flink can use event time for historical replay and a configured filesystem checkpoint directory.
- Build with the matching rec-server protocol. Grant both drivers and workers access to Elasticsearch, review checkpoint compatibility and rehearse recovery before upgrading.

## 0.2.2 — 2026-12-27

- Build Flink and Spark jobs with the matching v0.2.2 protocol artifact. The versioned Kafka envelope and feature definitions are unchanged.
- Follow the catalog synchronization guide in the distribution's `model/feature/catalog` directory. Rebuild both streaming engines with JDK 21.

## 0.2.1 — 2026-12-26

- Exclude future events from all online aggregates until an eligible snapshot, including preferences, histograms and source watermarks.
- Count invalid event values and normalize them to zero. Verify recovery with Flink and Spark parity tests.

## 0.2.0 — 2026-10-18

- Refactor Flink and Spark jobs into source, process and sink layers.
- Preserve versioned mutation, online feature and offline history contracts across both engines.

## 0.1.0 — 2026-10-05

First coordinated release. See [release notes](https://github.com/open-rec/data-processor/blob/v0.1.0/RELEASE_NOTES.md) for features, compatibility and known limitations.
