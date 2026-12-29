# data-processor v0.2.6

- Build both streaming engines against rec-proto 0.2.6 and pin CI to the matching rec-server revision.
- Keep the existing Kafka envelope, streaming projections and history schemas. Use the matching versioned Spark and Flink JARs.

For deployment and rollback, follow the [OpenRec v0.2.6 release notes](https://github.com/open-rec/openrec/blob/v0.2.6/RELEASE_NOTES.md).
