# data-processor v0.2.3

Part of the OpenRec v0.2.3 source distribution.

- Project item changes into the live Elasticsearch index for New from both Spark and Flink. The shared feature-core module owns document versions, deletion and visibility semantics.
- Publish feature changes for incremental rank-engine refresh. Flink can use event time for historical replay and a configured filesystem checkpoint directory.
- Build with the matching rec-server protocol. Grant both drivers and workers access to Elasticsearch, review checkpoint compatibility and rehearse recovery before upgrading.

See the [component guide](README.md) for setup and configuration.
