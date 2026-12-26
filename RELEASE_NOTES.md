# data-processor v0.2.1

Source release candidate for OpenRec, prepared 2026-12-26.

- Exclude future events from all online aggregates until an eligible snapshot, including preferences, histograms and source watermarks.
- Count invalid event values and normalize them to zero. Verify recovery with Flink and Spark parity tests.

Use the matching commits in the OpenRec distribution manifest. For rollback restore the
compatible v0.2.0 component set and its saved state. See [earlier changes](CHANGELOG.md).
