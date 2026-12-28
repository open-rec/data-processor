# Online features

[OpenRec Real-Time Data Processor](../README.md)

## Feature Contract

OpenRec maintains the canonical registry in `openrec/model/feature/catalog/feature.catalog.json`.
The packaged copy is `feature-core/src/main/resources/openrec-feature-catalog.json`.
From the workspace root, run `python3 openrec/model/feature/catalog/publish_catalog.py --check`
to detect drift. Omit `--check` to synchronize the copies after a catalog change. Model training selects subsets
of these global features; selecting a subset does not change the streaming producer configuration.
New features require matching implementations here and in rec-algorithm, plus any required
historical backfill, before rec-console can offer them for training and deployment.

For historical Flink replays set `replay.event-time-snapshots=true` in the job
properties to retain windows at the last event. Live jobs default to wall time.
An optional `checkpoint.directory` selects filesystem checkpoint storage for
large keyed histories. Use a shared URI on a distributed cluster. Local paths
are suitable only for a disposable single-host job.

Feature formulas live in `feature-core`; Flink and Spark only supply engine-specific state and sinks. Raw user fields (`id`, device/profile/location/tags and register/login time) and item fields (`id`, title/category/subcategory/tags/scene, lifecycle/status and weight) are retained unchanged. Title, subcategory, tags and publication time are the online source fields for the content encoders shared by rec-algorithm and rank-engine; the stream layer preserves them without lossy preprocessing. Event streams generate the same behavioral columns as `rec-algorithm/algorithm/feature/event_feature.py`:

- totals: `event_count`, value sum/mean, active days, unique scenes and counterpart count;
- time: first/last event, recency, and 1/7/30-day counts;
- actions: click, expose, buy, collect and stay counts, plus the legacy labelled-event click rate;
- conversion: standard CTR (`click / expose`), collect per click, buy per click and buy per collect,
  each over lifetime and inclusive 1/7/30-day event-time windows.
- commerce: weighted category/subcategory preferences and per-action, 1/7/30-day price statistics
  from the immutable `_openrecItemContext` attached to each event.

Each event updates `feature:user:{id}` and `feature:item:{id}` in Redis.
The raw keys are `user:{id}`, `item:{id}` and `event:{userId}:scene:type`.
Structured dislikes expand into `id:`, `category:` and `tag:` members.
Other event members remain item IDs.

The New board reads the offline alias and a separate Elasticsearch
`openrec-recall-new-live` index. Each item ID has one document. Its external
version is twice the mutation time in milliseconds plus one for an upsert
or two for a delete. A delete persists as a disabled document, so replay
of an earlier event, scene changes and alias rollback respect the latest
state. Identical versions can retry. Keep a single ordered writer per ID
and use distinct timestamps for different upserts. Retain tombstones until
all replay sources and retained generations have advanced. The streaming
job retries I/O errors, HTTP 429 and server failures twice before failing
the task. A stale ES version cannot restore an older entity in Redis.
The Redis entity update checks the mutation fence atomically.

### Optional feature change stream

Set `FEATURE_DELTA_SECONDS=1` on the Spark or Flink driver and on rank-engine
to enable incremental refresh. The default is zero. An explicit job property
`feature.changes.enabled=true` or `false` overrides the driver setting.
Each accepted user or item write, delete and feature snapshot write includes
a Redis Stream entry in the same Lua invocation. The field `key` names the
updated Redis key. An item rejected by its mutation fence emits no entry.

The stream `openrec:feature-changes` uses approximate trimming at 50,000
entries. Each rank process owns its cursor and can recover through a full
snapshot. This requires a single Redis deployment where the data key and
stream can be addressed by the same Lua script. Redis Cluster with separate
hash slots is unsupported. The stream contains entity identifiers. Apply the
same access controls as for the feature keys.

## Refreshable serving windows

Online snapshots use the serving clock as an inclusive cutoff. Future events stay in
state and become visible on the first materialization at or after their event time.
Malformed or non-finite event values contribute zero. The process-local
`FeatureUpdates.invalidValueCount()` counts conversions before entity fan-out.

Feature snapshots include `recentEventStats`, aggregated per event second for the
last 30 days. Each bucket contains `count`, `value_sum`, `count:<action>` and, for
priced events, `price_count:<action>` / `price_sum:<action>`. These are derived
from deduplicated, mutation-resolved state. Rank-engine uses them to refresh
short-window counts/sums, windowed conversion rates and commerce price means
without waiting for a new event. `recentEventTimeCounts` remains for old consumers.

This is an additive Redis snapshot contract; the Kafka mutation envelope and
logical feature catalog are unchanged. Rebuild the streaming jobs and rank image
together. Existing Redis snapshots lack the extra statistics until the producer
emits them again; replay/backfill is necessary for inactive entities too. A rank
restart alone does not reconstruct missing action or price history.
