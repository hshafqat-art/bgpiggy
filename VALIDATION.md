# Validation status

The following checks were run on the standalone release folder on December 4,
2026.

## Passed

- `packaging/bgpronto/run.sh check`
- `cargo check --workspace`
- all 2 `bgp_enrichment` unit tests
- all 69 SQL planner tests selected by `cargo test -p asap_planner --lib sql::`
- YAML parsing and metadata checks for all five paper workloads
- exact regeneration of W1, W2, W3, and W5 from their checked-in source files
- expansion of every workload from 12 shapes to 48 concrete panels
- scans for large files, private keys, access tokens, and local absolute paths

`cargo check --workspace` emits one existing warning for an unreachable fallback
pattern in `accumulator_factory.rs`. It does not fail the build.

## Existing failing engine tests

A filtered precompute-engine sweep passed 149 tests and failed 2. Both failures
also reproduce when run alone:

- `precompute_engine::worker::tests::test_intra_worker_watermark_propagation`
  expects an idle group to close its windows after another group advances the
  watermark.
- `precompute_engine::worker::tests::test_arroyosketch_multiple_sum_empty_grouping_matches_handcrafted_precompute_output`
  fails while deserializing a handcrafted empty-grouping fixture.

These failures are present in the current BGPronto development snapshot. They
were not introduced while assembling the release folder. They should be fixed
or explicitly retired before a release claims that the complete engine test
suite passes.

The end-to-end example was not rerun during this packaging pass because it
downloads a public MRT fixture. Its pinned expected outputs and SHA-256 check
remain under `packaging/bgpronto/example/`.
