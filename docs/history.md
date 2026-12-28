# Training and experiment history

[OpenRec Real-Time Data Processor](../README.md)

## Durable Training Data

Both jobs preserve the Kafka JSON byte-for-byte in HBase tables `openrec_user`, `openrec_item`, and `openrec_event`, under column `entity:json`. User and item ids are row keys; events use `eventId`, falling back to `time#userId#itemId#scene#type#traceId`. `traceId` is an attribution context and is not assumed to identify one action. Tables are created idempotently when a task starts.

The same payloads are appended under
`hdfs://namenode:8020/openrec/hive/{user,item,event}/dt=YYYY-MM-DD`. The UTC partition date comes
from event `time`, item `modifyTime`/`pubTime`, or user `loginTime`/`registerTime`; malformed or
missing timestamps fall back to the processing date. Install the partitioned external Hive tables
once after the cluster starts:

```bash
docker exec -i hiveserver2 /opt/hive/bin/beeline \
  -u jdbc:hive2://hiveserver2:10000 -n hive \
  -f /opt/workspace/data-processor/sql/openrec_entities.sql
```

If the source tree is not mounted at `/opt/workspace`, copy the SQL file into the container first. Offline embedding, i2i, and hot training jobs should read `openrec.user_entity`, `openrec.item_entity`, and `openrec.event_entity`, parse the JSON fields they require, and stage retrieval indexes in Elasticsearch for console activation. Feature snapshots remain under `/openrec/features`. Checkpoints are stored separately; never use checkpoint files as training input.

The DDL changed from an unpartitioned table to `PARTITIONED BY (dt STRING)`. Drop and recreate an
older development table before deploying this version (external data is not deleted). Scheduled
algorithm jobs register only their requested day with `ALTER TABLE ADD IF NOT EXISTS PARTITION`.

Kafka messages use the version 1 mutation envelope published by `rec-server`: entity type,
`INSERT`/`UPDATE`/`DELETE` operation, millisecond `occurredAt`, and the entity payload. Both processors also accept
legacy bare-entity JSON as `INSERT` during the compatibility window. `INSERT` and `UPDATE` are
upserts. User and item deletes remove Redis serving state and append tombstones to historical
storage so cumulative offline readers do not resurrect deleted entities. Event mutations use
`eventId` as their stable identity (with a deterministic field-based fallback), ignore older
out-of-order mutations, and let `DELETE` win an equal-`occurredAt` tie. Event tombstones retract the
event from Redis aggregates while remaining in append-only history for point-in-time offline
resolution. See
[`rec-proto`](https://github.com/open-rec/rec-server/tree/master/proto) for the shared mutation
contract.

## Experiment facts

The separate `kafka.experiment.topic` (default `experiment`) carries recommendation decisions
and outcomes. With Hive output enabled both engines append these facts to
`hdfs.output/hive/experiment/dt=YYYY-MM-DD` using UTC `loggedAt` milliseconds. This stream
bypasses feature aggregation and online entity stores.
