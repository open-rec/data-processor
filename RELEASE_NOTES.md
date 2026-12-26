# data-processor v0.2.1

Released on 2026-12-26 as part of the OpenRec v0.2.1 source distribution.

- Exclude future events from all online aggregates until an eligible snapshot, including preferences, histograms and source watermarks.
- Count invalid event values and normalize them to zero. Verify recovery with Flink and Spark parity tests.

Use the commits in the [OpenRec v0.2.1 manifest](https://github.com/open-rec/openrec/blob/v0.2.1/release/openrec.json).
To roll back, restore the compatible v0.2.0 component set and its saved state.
See the [changelog](https://github.com/open-rec/data-processor/blob/v0.2.1/CHANGELOG.md).
