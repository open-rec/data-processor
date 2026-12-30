# Build and run

[OpenRec Real-Time Data Processor](../README.md)

### Java formatting

All Java production and test sources use the vendored [Alibaba Eclipse profile](../config/README.md)
through Spotless. With JDK 21 and Maven on `PATH`, run once per clone:

```bash
bash scripts/install-git-hooks.sh
```

Format and validate all three modules from the repository root:

```bash
bash scripts/java-format.sh       # applies formatting (mvn spotless:apply)
bash scripts/java-format.sh check # checks formatting (mvn spotless:check)
```

`OPENREC_JAVA21_HOME` can select JDK 21; `MVN` can select a Maven executable.
Normal Maven builds also check formatting during `validate` and fail on differences.
The pre-commit hook checks an isolated copy of the staged tree, and pre-push checks
each outgoing tip. Hooks never stage files or overwrite partially staged changes.
If a check fails, run the formatter, review and stage the result, then retry.
New clones must install hooks; Git does not activate tracked hooks automatically.

CI runs **Java format** on pull requests and pushes to every branch, independently
of dependency builds and unit tests. Configure GitHub branch protection/rulesets to
require **Java format** and pull requests, with bypasses disabled, to prevent
unformatted changes from merging. Local hooks can be bypassed; CI runs after a
push and cannot by itself prevent objects from reaching the remote repository.

Use JDK 21:

```bash
mvn clean test
mvn -pl flink -am -DskipTests package
mvn -pl spark -am -DskipTests package
```

For the bundled cluster, the distribution supplies the Elasticsearch
password and base64 CA certificate on the driver. For manual submission
set `OPENREC_ES_PASSWORD` and, for a private CA, `OPENREC_ES_CA` in the
driver environment. The default endpoint is `https://elasticsearch:9200`.
Use `es.url`, `es.user` and `recall.elasticsearch.index-prefix` in an
external properties file for other installations. Provide a dedicated
writer with permission to check, create and write the live index.
Submit one engine. These examples assume both variables are exported.

```bash
docker cp flink/target/rec-flink-0.2.7.jar \
  flink-jobmanager:/opt/flink/jobs/openrec-features.jar
docker exec -e OPENREC_ES_PASSWORD -e OPENREC_ES_CA flink-jobmanager flink run -d -c com.openrec.dp.flink.DpJob \
  /opt/flink/jobs/openrec-features.jar
spark-submit --class com.openrec.dp.spark.SparkFeatureJob \
  --master spark://spark-master:7077 spark/target/rec-spark-0.2.7.jar
```

Configure Kafka, Elasticsearch, Redis, HBase, Hive/HDFS, checkpoint paths, parallelism, and event lateness in each module's `src/main/resources/dp.properties`, or pass an external properties file as the first application argument to override defaults. Set `hbase.enabled=false` or `hive.enabled=false` only when intentionally running without that cluster component. Use distinct Kafka consumer groups and checkpoint directories when comparing engines. Running both against the same topics duplicates persisted entities, although stable HBase row keys make user/item updates idempotent.
