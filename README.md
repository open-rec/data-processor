# OpenRec Real-Time Data Processor

[![CI](https://github.com/open-rec/data-processor/actions/workflows/ci.yml/badge.svg)](https://github.com/open-rec/data-processor/actions/workflows/ci.yml)
![Java](https://img.shields.io/badge/Java-21-ED8B00?logo=openjdk&logoColor=white)
![Flink](https://img.shields.io/badge/Flink-2.2.1-E6526F?logo=apacheflink&logoColor=white)
![Spark](https://img.shields.io/badge/Spark-4.0.4-E25A1C?logo=apachespark&logoColor=white)

Turn Kafka mutations into online features and training history in OpenRec Cluster.
Choose Flink or Spark Structured Streaming. Both engines update Redis, project
live New arrivals into Elasticsearch and retain history for offline jobs.

## Build and run

`mvn clean test` checks both engines locally with JDK 21. See the [job commands](docs/running.md)
and [runtime settings](config/README.md) before submitting to a cluster.
Standalone writes directly to Redis and needs no streaming job.

| Guide | What you can do |
|---|---|
| [Build and run](docs/running.md) | Build the Java 21 modules, select an engine and submit a job. |
| [Pipeline and delivery](docs/pipeline.md) | Trace an update through the engines and handle retries, deletes and upgrades. |
| [Online features](docs/features.md) | Check the feature contract, the Redis change stream and time windows. |
| [Training and experiment history](docs/history.md) | Find HBase data, Hive partitions and the dedicated A/B event stream. |
| [Testing](docs/testing.md) | Check engine parity and distinguish local tests from Cluster acceptance. |

[Shared features](feature-core) · [Flink](flink) · [Spark](spark) · [Hive tables](sql)

[OpenRec quick start](https://github.com/open-rec/openrec#quick-start) · [Release notes](RELEASE_NOTES.md) · [Changelog](CHANGELOG.md) · [Q&A](https://github.com/open-rec/openrec/discussions/categories/q-a)
