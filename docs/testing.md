# Testing

[OpenRec Real-Time Data Processor](../README.md)

`feature-core` unit tests validate user/item aggregation, rolling windows, action counts,
click-rate semantics, deduplication, and mutation-aware retraction. The shared golden fixture is
executed by Python, feature-core, a real Flink keyed-state harness, and a Spark micro-batch test,
including item-side expected rows, duplicates, invalid/future events, out-of-order insert/delete,
and equal-time delete precedence. When changing a feature in `rec-algorithm`, update the shared
contract and every fixture copy in the same change so online and offline definitions stay aligned.

`mvn clean test` is the local unit boundary. Redis, Kafka, HBase, Hive, checkpoint recovery, and
DELETE tombstones are verified by the distribution-level cluster acceptance flow in
[the distribution](https://github.com/open-rec/openrec); do not treat one engine's unit suite as complete
contract validation.
