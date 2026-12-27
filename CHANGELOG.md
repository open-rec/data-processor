# Changelog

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
