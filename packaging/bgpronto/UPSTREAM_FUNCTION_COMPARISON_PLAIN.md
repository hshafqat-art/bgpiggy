# BGPronto and current ASAPQuery: file and function comparison with plain-English reasons

This is the same comparison as
[`UPSTREAM_FUNCTION_COMPARISON.md`](UPSTREAM_FUNCTION_COMPARISON.md),
with one added column explaining why each change exists and whether it is
core behavior, supporting plumbing, or validation-only.

This document compares BGPronto with current ASAPQuery `main`. It answers two
questions:

1. Which files exist in both trees, and what did BGPronto change in them?
2. Which files exist only in BGPronto, and what do their main functions do?

The comparison is three-way. It uses the common ancestor to separate a
BGPronto change from a later upstream change.

## Revisions

| Tree | Revision |
|---|---|
| Common ancestor | `6b985fe1a01f15d13a176d40f4d885d77dcc11c9` |
| BGPronto branch | `1cd9a00ffaee1a3ca0ad7a751fd5c78181ec9895`, plus current working-tree source |
| Current upstream `main` | `42d4e1cfcb7d288ae5780a90deec9b0ee8364d1d` |

Generated output, caches, virtual environments, paper figures, and
machine-specific experiment results are outside this review. The complete
in-scope path list is in
[`UPSTREAM_FILE_STATUS.md`](UPSTREAM_FILE_STATUS.md).

## Status names

| Status | Meaning |
|---|---|
| **Identical** | The file has the same contents in both trees. BGPronto made no change. |
| **Upstream changed** | BGPronto kept the common-ancestor version; current upstream changed it. |
| **BGPronto changed** | BGPronto changed it; current upstream kept the common-ancestor version. |
| **Both changed** | BGPronto and current upstream changed it independently. It needs a semantic merge. |
| **Extra** | The file exists only in BGPronto. |
| **Legacy** | BGPronto still has the file, but current upstream removed it. |

## Summary

| Status | Files |
|---|---:|
| Identical | 116 |
| Upstream changed | 92 |
| BGPronto changed | 17 |
| Both changed | 67 |
| Extra | 49 |
| Legacy | 52 |
| Upstream-only | 91 |

The 116 identical files require no BGPronto port. The 92 upstream-changed
files also contain no BGPronto work; current upstream is authoritative for
them. Both sets are listed path by path in the file-status appendix.

### Workspace files

| File | Status | BGPronto changes | Why this was needed, in simple words |
|---|---|--- | --- |
| `Cargo.toml` | Both changed | Adds the `bgp-enrichment` workspace member and the dependencies needed by the BGP planner and runtime. Current upstream reorganized the workspace independently, so this manifest needs a manual merge rather than replacement. | Build wiring. The new code needs these dependencies, but this row does not change query answers by itself. |
| `Cargo.lock` | Both changed | Records the dependency graphs produced by the two independent workspace changes. It contains no handwritten behavior and should be regenerated after the real source manifests are ported. | Not a behavior change. This file is generated dependency bookkeeping and should simply be regenerated after merging. |

## Shared types

### `asap_types`

| File | Status | BGPronto changes | Why this was needed, in simple words |
|---|---|--- | --- |
| `aggregation_config.rs` | Both changed | `AggregationConfig` gains `offset_ms` for phase-shifted windows. `AggregationIdInfo` gains key and value temporal levels so one logical state can name several physical window sizes. Parsers and serialization preserve the new fields. | Core time metadata. The engine needs it to maintain the exact shifted or multi-resolution interval chosen by the planner. |
| `aggregation_reference.rs` | BGPronto changed | `AggregationReference` gains `temporal_group` and `temporal_level_ms`. `with_temporal_level` tags one reference as a level in a mergeable hierarchy. | Important for time sharing. It identifies several stored interval sizes as versions of the same logical summary. |
| `capability_matching.rs` | Both changed | `compatible_agg_types` admits CMS sums, exact grouped counts, ordered transitions, and argument extrema. `required_sub_type` separates count, sum, min, max, arg-min, and arg-max state. `labels_compatible` distinguishes output groups from set members and top-k keys. `spatial_filter_compatible` requires the same population unless residual filtering is explicit. `find_compatible_aggregation` chooses complete key/value pairs and temporal levels. | Core correctness rule. It stops the planner from choosing a summary that cannot produce the requested answer. |
| `inference_config.rs` | Both changed | Inference entries carry temporal hierarchy metadata. Validation rejects incomplete hierarchy descriptions. Tests cover YAML round trips. | Planner/runtime contract. The serving engine needs this information to locate the selected stored summary. |
| `lib.rs` | Both changed | Exports the new computed-label, derived-value, stateful-transition, and workload-plan modules. | Small wiring change. It exposes added modules; their real behavior is implemented elsewhere. |
| `query_requirements.rs` | Both changed | `QueryRequirements` records top-k key labels, whether an unfiltered summary may be refined at query time, and the stronger grouping/filter requirements used by SQL capability matching. | Core query description. It records what the query actually needs so similar-looking SQL is not confused. |
| `streaming_config.rs` | Both changed | `StreamingConfig` carries computed labels, derived values, stateful transitions, and workload-plan metadata. `with_stateful_transitions`, `with_extras`, and `with_all_extras` construct those forms. | Ingest contract. It tells the engine which BGP values and history-dependent events to compute as data arrives. |

### Query logic enums

| File | Status | BGPronto changes | Why this was needed, in simple words |
|---|---|--- | --- |
| `promql_utilities/src/query_logics/enums.rs` | Both changed | `Statistic` adds argument extrema. `AggregationType` adds `MultipleArg` and `OrderedTransition`, with parsing and display support. | Mostly type plumbing. ASAPQuery needed names and mappings for the new exact operators. |
| `promql_utilities/src/query_logics/logics.rs` | Both changed | `map_statistic_to_precompute_operator` maps exact cardinality to set state and argument extrema to `MultipleArg`. `does_precompute_operator_support_subpopulations` recognizes the new grouped operators. | Mostly type plumbing. ASAPQuery needed names and mappings for the new exact operators. |

## SQL parsing and matching

| File | Status | BGPronto changes | Why this was needed, in simple words |
|---|---|--- | --- |
| `sql_utilities/Cargo.toml` | BGPronto changed | Adds parser dependencies used by the extended ClickHouse SQL recognizers. | Build wiring. The new code needs these dependencies, but this row does not change query answers by itself. |
| `ast_matching/mod.rs` | BGPronto changed | Exports `pattern_rewrites` and `spatial_filter`. | Small wiring change. It exposes added modules; their real behavior is implemented elsewhere. |
| `ast_matching/sqlhelper.rs` | BGPronto changed | `SQLSchema::with_extra_metadata_column` builds a validation-only schema with one derived column. `SQLQueryData` gains spatial filter and `HAVING` metadata. `HavingOp::evaluate` applies a parsed threshold. `SQLBucketedCountIfQueryData::matches_bucketed_pattern` matches recurring bucketed queries independent of absolute timestamps. `SQLQueryData::matches_registered_query` distinguishes registrations that share an aggregate shape but differ in output behavior. | Important SQL metadata. It preserves filters, buckets, and output behavior during matching. |
| `ast_matching/sqlpattern_matcher.rs` | Both changed | Matching includes the new spatial, bucketed, top-k, and post-aggregation fields instead of treating every single aggregate as the same pattern. | Core query understanding. Without this, the added BGP SQL forms are rejected or matched incorrectly. |
| `ast_matching/sqlpattern_parser.rs` | Both changed | `get_time_info_from_expr` separates time predicates from other filters. `get_spatial_filter` retains the non-time population. `parse_bucketed_countif_query` parses time buckets with `count`, `countIf`, and distinct outputs. `parse_having_filter` captures simple aggregate thresholds. `get_groupbys` handles derived and bucketed grouping keys. | Core query understanding. Without this, the added BGP SQL forms are rejected or matched incorrectly. |

## Planner

### Entry points and configuration

| File | Status | BGPronto changes | Why this was needed, in simple words |
|---|---|--- | --- |
| `asap-planner-rs/Cargo.toml` | Both changed | Adds dependencies used by SQL workload selection and serialized logical plans. Current upstream also changed planner dependencies, so this file cannot be copied. | Build wiring. The new code needs these dependencies, but this row does not change query answers by itself. |
| `src/bin/optimizer_cli.rs` | Both changed | `Args` and `main` expose SQL workload cost, accuracy, serving-frequency, and selection options. | Command-line wiring. It exposes the new options but is not the algorithm itself. |
| `src/config/input.rs` | Both changed | `SQLQueryGroup` accepts execution policy. `SQLQueryExecution` distinguishes automatic, maintained, and exact-backend placement. | Important policy input. It lets a workload request maintained execution or exact-backend execution. |
| `src/generator.rs` | Both changed | `GeneratorOutput` carries punted queries and logical-plan data. `build_aggregation_entry` and `params_to_yaml` serialize BGPronto's additional state and temporal fields. | Planner-output wiring. It saves the chosen states and fallback decisions in files the runtime can load; it does not decide which plan is best. |
| `src/lib.rs` | Both changed | Re-exports the extended SQL controller and workload-planning types. | Small wiring change. It exposes added modules; their real behavior is implemented elsewhere. |
| `src/main.rs` | Both changed | CLI parsing passes the SQL workload, error bounds, cost weights, state-size limits, and output-directory options into the controller. | Command-line wiring. It exposes the new options but is not the algorithm itself. |
| `src/optimizer/mod.rs` | Both changed | Registers the prototype optimizer modules. Current upstream instead registers its newer optimizer implementation. | Small registration change. It exposes optimizer modules; the real selection logic is elsewhere. |

### Primitive planning

| File | Status | BGPronto changes | Why this was needed, in simple words |
|---|---|--- | --- |
| `planner/agg_config.rs` | Both changed | `IntermediateAggConfig` records semantic state identity, time offset, temporal group/level, derived dependencies, and retention. `build_agg_configs_for_statistics` creates exact and approximate forms for the expanded statistic set. | Core planning step. This converts a logical requirement into a concrete state with dependencies and time metadata. |
| `planner/elastic_dsl.rs` | Both changed | Keeps the generic planner API compatible with the expanded aggregation configuration. No BGP semantics are introduced. | Compatibility plumbing. It keeps the non-BGP planners working with the expanded output. |
| `planner/sketch.rs` | Both changed | `build_sketch_parameters` adds parameters for argument extrema, ordered transitions, exact sets, and count-versus-sum CMS behavior. | Required construction detail. Each exact or approximate state needs the correct physical parameters. |
| `planner/sql.rs` | Both changed | Adds recognizers that turn MOAS, distinct-member, transition, gap, computed-group, token expansion, edge expansion, bucketed, and multi-aggregate SQL into primitive streaming states. `combine_spatial_filters` preserves source-population predicates when a query is decomposed. | Core BGP planning logic. It converts recognized BGP SQL into reusable maintained computations. |
| `planner/window.rs` | Both changed | `IntermediateWindowConfig` carries a time offset so Sunday-aligned weeks and other shifted windows keep their SQL semantics. | Correctness for shifted time boundaries. Some weekly or offset queries are wrong with ordinary clock alignment. |
| `planner_output.rs` | Both changed | `PlannerOutput` includes the serialized logical plan. `logical_plan_json` exposes it to the package writer. | Planner/runtime handoff. It saves the logical plan, but it does not choose that plan. |
| `promql/generator.rs` | Both changed | Adapts the shared output structure; it does not add BGP query semantics. | Compatibility plumbing. It keeps the non-BGP planners working with the expanded output. |

### SQL workload planning

| File | Status | BGPronto changes | Why this was needed, in simple words |
|---|---|--- | --- |
| `sql/controller.rs` | Both changed | Generates four artifacts for one SQL workload: streaming state, inference bindings, logical plan, and backend routes. | Orchestration. It ensures all files describing one chosen plan are written together. |
| `sql/generator.rs` | Both changed | `generate_sql_plan` is the central BGPronto planner. It recognizes query families, builds surrogate atomic queries, materializes temporal levels, selects physical states, prunes unused registrations, builds YAML, validates bindings, and routes unsupported queries. `route_oversized_auto_exact_states` sends expensive exact states to the backend. `build_sql_streaming_yaml`, `build_sql_inference_yaml`, and `build_sql_queries_yaml` serialize the selected plan. | Core planner path. It recognizes queries, creates choices, selects state, and records fallbacks. |
| `sql/mod.rs` | BGPronto changed | Exports the added logical, temporal, predicate-sharing, and workload-optimizer modules. | Small wiring change. It exposes added modules; their real behavior is implemented elsewhere. |
| `elastic_dsl/generator.rs` | Both changed | Adapts construction of the expanded `GeneratorOutput`; no BGP-specific matching is added. | Compatibility plumbing. It keeps the non-BGP planners working with the expanded output. |

### Planner tests

| File | Status | BGPronto changes | Why this was needed, in simple words |
|---|---|--- | --- |
| `tests/sql_integration.rs` | Both changed | Adds end-to-end planner tests for transitions, temporal hierarchies, explicit backend routes, exact-state size routing, W5 top-k plans, greedy/optimal selection, and sharing one exact set between member and cardinality outputs. | Validation only. This is not a runtime feature; it checks that the related change still works. |

## Query engine: request and result path

| File | Status | BGPronto changes | Why this was needed, in simple words |
|---|---|--- | --- |
| `asap-query-engine/Cargo.toml` | Both changed | Adds MRT parsing, BGP enrichment, persistence, and benchmark dependencies. Current upstream changed the crate independently. | Build wiring. The new code needs these dependencies, but this row does not change query answers by itself. |
| `data_model/key_by_label_values.rs` | Both changed | Adds helpers needed to preserve grouped and fanout keys through SQL serving. | Correctness for fanout. It preserves grouping keys when one BGP update becomes several observations. |
| `data_model/precomputed_output.rs` | Both changed | `decode_group_key` reconstructs stored grouping keys. `create_precompute_from_bytes_with_sub_type` restores the new accumulator variants using their subtype. | Serving and recovery support. Stored bytes must decode into the correct new state type. |
| `data_model/traits.rs` | Both changed | `AggregateCore::estimated_memory_bytes` reports retained state size. `query_statistic_string` exposes the state statistic used for diagnostics and matching. | Shared interface change. It lets code ask what a state represents and how much memory it uses. |
| `engines/query_result.rs` | BGPronto changed | `vector_without_value` represents member-only rows. `matrix_with_date_buckets` preserves ClickHouse date buckets. `InstantVector` records whether a row has a numeric value. | Output compatibility. It makes member lists and date buckets look like ClickHouse output; not a planning change. |
| `drivers/query/adapters/clickhouse_http.rs` | BGPronto changed | `format_clickhouse_datetime` and `format_clickhouse_date` render temporal SQL outputs in ClickHouse-compatible text form. | Minor formatting fix. It keeps returned dates and timestamps compatible with ClickHouse. |
| `drivers/query/fallback/clickhouse.rs` | BGPronto changed | Retries transient connection-close failures and adds a regression test. | Small reliability fix. A temporary ClickHouse disconnect should not fail a valid query. |
| `drivers/query/servers/http.rs` | Both changed | `process_query_request` honors planner-forced backend routes. `execute_fallback_with_snapshot_reuse` coalesces equivalent fallback reads. `handle_store_diagnostics` exposes state diagnostics. Request handlers carry the same routing and fallback policy across GET and POST. | Important execution policy. This is where the planner's maintained-versus-backend route is enforced. |

## Query engine: execution

| File | Status | BGPronto changes | Why this was needed, in simple words |
|---|---|--- | --- |
| `engines/simple_engine/mod.rs` | Both changed | `SingleFlight::run` coalesces concurrent identical state reads. `SnapshotResultCache` reuses results only at the same store revision. `QueryExecutionLimiter::acquire` bounds concurrent leaders. Store-query helpers read temporal covers and filter lifted outer groups before materialization. | Performance support. It prevents duplicate work and bounds concurrency when queries arrive together. |
| `engines/simple_engine/promql.rs` | Both changed | Adapts PromQL execution to the expanded capability matching and borrowed store-read interfaces; it does not add BGP syntax. | Compatibility work for PromQL. It does not add BGP behavior. |
| `engines/simple_engine/sql.rs` | Both changed | `lower_sql_serving_plan` reparses submitted SQL into state inputs and a residual operation. `execute_sql_serving_plan` reads the selected states and applies that residual. `rewrite_recognized_pattern` normalizes specialized forms. Handlers reconstruct MOAS, distinct members, argument extrema, ratios, running totals, bucketed top-N, histograms, correlated subqueries, and multi-aggregate outputs. Borrowed-read functions avoid cloning full sets and maps. Bounded collectors apply `HAVING`, ordering, and limits without materializing every row. | Core serving path. It reads maintained state and performs the remaining SQL operations. |
| `lib.rs` | Both changed | Exports the expanded ingest, store, and serving interfaces. | Small wiring change. It exposes added modules; their real behavior is implemented elsewhere. |
| `main.rs` | Both changed | Builds MRT, MRT-directory, batch-directory, CSV, JSON, and network ingest sources; wires persistence, backend routing, and the HTTP server. | Runtime wiring. It starts the selected input, storage, and query services; the actual algorithms live in the modules it calls. |

## Query engine: ingestion and windows

| File | Status | BGPronto changes | Why this was needed, in simple words |
|---|---|--- | --- |
| `drivers/ingest/prometheus_remote_write.rs` | BGPronto changed | `DecodedSample` can carry string labels, an optional string argument payload, and derived-stream metadata. `decode_prometheus_remote_write` fills the expanded row. | Row-format compatibility. Network ingestion must produce the same richer row type as MRT and CSV ingestion. |
| `drivers/ingest/victoriametrics_remote_write.rs` | BGPronto changed | `decode_victoriametrics_remote_write` fills the same expanded `DecodedSample` contract. | Row-format compatibility. Network ingestion must produce the same richer row type as MRT and CSV ingestion. |
| `precompute_engine/csv_ingest.rs` | BGPronto changed | CSV configuration accepts the row-expansion pipeline. `parse_timestamp_ms` parses epoch and SQL-style timestamps; `days_from_civil` supports date conversion without a database. | Useful testing path. CSV can exercise BGP derivations without MRT data, but it is not the main production input. |
| `precompute_engine/engine.rs` | Both changed | `PrecomputeEngineHandle::backfill_from_derived_events` replays retained derivations into newly selected states. `PrecomputeEngine` carries the transition and durability services required by the added ingest paths. | Important for recovery and replanning. New state can be rebuilt without rereading every MRT file. |
| `precompute_engine/ingest_source.rs` | Both changed | Compiles spatial filters once, indexes states by metric, extracts group keys, enforces fanout identity, and routes samples only to matching aggregation IDs. `route_decoded_samples_to_aggregation_ids` supports targeted replay. Unsupported filters fail closed. | Core ingest routing. It ensures each row updates only summaries whose filters and keys match. |
| `precompute_engine/json_ingest.rs` | Both changed | Adapts JSON rows to the expanded sample and routing contracts. | Compatibility plumbing. JSON ingestion must follow the expanded row and routing interfaces. |
| `precompute_engine/mod.rs` | BGPronto changed | Exports MRT ingestion, computed labels, row expansion, stateful transitions, and replay. | Small wiring change. It exposes added modules; their real behavior is implemented elsewhere. |
| `precompute_engine/output_sink.rs` | BGPronto changed | `DurableStoreOutputSink::emit_batch` writes completed state to the store and append-only journal. | Recovery hook. Completed summaries must reach both memory and the durable journal. |
| `precompute_engine/series_router.rs` | BGPronto changed | `WorkerMessage` gains boundary-aware flush and acknowledgements. `broadcast_flush_through` publishes a source watermark and waits until workers make it visible. | Core event-time correctness. Queries must wait until every worker reaches the requested boundary. |
| `precompute_engine/window_manager.rs` | Both changed | `WindowManager::new` accepts an alignment offset. Window creation and closure preserve shifted time boundaries. | Core temporal correctness. Runtime intervals must use the same boundaries selected by the planner. |
| `precompute_engine/worker.rs` | Both changed | `process_prepared_group_samples` batches one routed group. `resolve_sample_value` chooses numeric values, exact unit weights, or stable hashes for string distincts. `apply_prepared_sample` updates the selected state. Watermark helpers close boundary-complete windows. | Core data-plane work. This is where routed observations update the chosen maintained state. |
| `engine_config.rs` | Both changed | `check_config` admits finite-file, watched-directory, batch-directory, and derived-replay ingestion. `IngestConfig` carries the BGP transformation pipeline and batch controls. `StoreSettings` adds the state-journal directory and derived-event retention switch. Default helpers define polling, concurrency, and query-ack timeouts. | Runtime configuration. It selects MRT ingestion, replay, persistence, and their safety limits. |

## Query engine: accumulators and stores

| File | Status | BGPronto changes | Why this was needed, in simple words |
|---|---|--- | --- |
| `precompute_engine/accumulator_factory.rs` | Both changed | Adds keyed batch updates and argument payload updates to `AccumulatorUpdater`. Factory logic constructs set, delta-set, multiple-argument, and ordered-transition updaters. `memory_usage_bytes` exposes estimated state size. | Operator wiring. The runtime must construct the exact state type selected by the planner. |
| `precompute_operators/count_min_sketch_with_heap_accumulator.rs` | Both changed | `merge_multiple` and `merge_multiple_refs` merge several panes in one pass while retaining heap candidates. | Serving optimization. Merging many intervals together makes long-window top-k queries cheaper. |
| `precompute_operators/delta_set_aggregator_accumulator.rs` | Both changed | `estimated_memory_bytes` and `set_bytes` report key-tracker footprint. | Cost accounting only. It measures set memory for planning and does not change results. |
| `precompute_operators/mod.rs` | Both changed | Registers the new accumulator modules. | Small wiring change. It exposes added modules; their real behavior is implemented elsewhere. |
| `precompute_operators/multiple_sum_accumulator.rs` | Both changed | Supports weighted keyed batches used by exact grouped sums and counts. | Needed for exact grouped counts and sums after derivation or fanout. |
| `precompute_operators/set_aggregator_accumulator.rs` | Both changed | Adds borrowed member iteration, compact one-column storage, size estimates, and clone diagnostics. | Important for large sets. Borrowed reads avoid copying every member for each query. |
| `stores/mod.rs` | BGPronto changed | Exports durability and derived-event storage modules. | State-store infrastructure. It supports retention, multi-interval reads, diagnostics, and concurrent serving. |
| `stores/simple_map_store/common.rs` | Both changed | Estimates key, metadata, and accumulator memory. `for_each_range_entry` visits matching panes without cloning them. `contains_window` checks exact coverage. | State-store infrastructure. It supports retention, multi-interval reads, diagnostics, and concurrent serving. |
| `stores/simple_map_store/global.rs` | Both changed | Adds bounded retention, revision tracking, borrowed multiple-sum visitors, single-pane visits, and outer-group filtering. | State-store infrastructure. It supports retention, multi-interval reads, diagnostics, and concurrent serving. |
| `stores/simple_map_store/mod.rs` | Both changed | Exposes borrowed visit APIs and diagnostics across store implementations. | State-store infrastructure. It supports retention, multi-interval reads, diagnostics, and concurrent serving. |
| `stores/simple_map_store/per_key.rs` | Both changed | Implements the same retention, revision, borrowed-read, and filtering behavior for the per-key lock strategy. | State-store infrastructure. It supports retention, multi-interval reads, diagnostics, and concurrent serving. |
| `stores/traits.rs` | Both changed | `Store` gains revision, borrowed pane, multiple-sum visit, filtered query, and diagnostic methods. Visit-stat structs report how much state was examined. | State-store infrastructure. It supports retention, multi-interval reads, diagnostics, and concurrent serving. |

## Shared test and benchmark files

| File | Status | BGPronto changes | Why this was needed, in simple words |
|---|---|--- | --- |
| `src/bin/bench_precompute_sketch.rs` | BGPronto changed | Updates KLL configuration construction for the expanded aggregation fields. | Validation only. This is not a runtime feature; it checks that the related change still works. |
| `src/bin/e2e_quickstart_resource_test.rs` | BGPronto changed | Updates the quickstart resource test for the same config contract. | Validation only. This is not a runtime feature; it checks that the related change still works. |
| `src/bin/precompute_engine.rs` | Both changed | Accepts the added config and ingest variants when launching the standalone engine. | Validation only. This is not a runtime feature; it checks that the related change still works. |
| `src/bin/test_e2e_precompute.rs` | Both changed | Updates test state construction for offsets and expanded metadata. | Validation only. This is not a runtime feature; it checks that the related change still works. |
| `tests/capability_matching_tests.rs` | Both changed | Covers subtype, labels, filters, key/value pairing, and top-k capability selection. | Validation only. This is not a runtime feature; it checks that the related change still works. |
| `tests/sql_pattern_matching_tests.rs` | Both changed | Covers the extended ClickHouse SQL forms and rejection rules. | Validation only. This is not a runtime feature; it checks that the related change still works. |
| `tests/store_correctness_tests.rs` | Both changed | Extends the shared store contract with retention, borrowed reads, and partial-window grouping. | Validation only. This is not a runtime feature; it checks that the related change still works. |
| `tests/test_utilities/comparison.rs` | Both changed | Compares member-only, date-bucket, and expanded SQL results. | Validation only. This is not a runtime feature; it checks that the related change still works. |
| `tests/test_utilities/config_builders.rs` | Both changed | Builds configs with offsets, subtypes, and temporal metadata. | Validation only. This is not a runtime feature; it checks that the related change still works. |
| `tests/test_utilities/engine_factories.rs` | Both changed | Creates test engines using the expanded config and store contracts. | Validation only. This is not a runtime feature; it checks that the related change still works. |
| `tests/e2e_netflow_single_second.rs` | Both changed | Updates the NetFlow fixture configuration; no BGP semantics are added. | Validation only. This is not a runtime feature; it checks that the related change still works. |
| `tests/e2e_precompute_equivalence.rs` | Both changed | Adds equivalence coverage for the expanded precompute engine and state variants. | Validation only. This is not a runtime feature; it checks that the related change still works. |

## BGPronto extras: shared types and SQL

These files do not exist in current upstream.

### `asap_types/src/computed_label.rs`

- `ComputedLabelConfig` describes one ingest-time label transformation. It
  records the source column, operator, tokenization, selection, filtering, and
  missing-value behavior.

### `asap_types/src/derived_value.rs`

- `DerivedValueKind` distinguishes numeric values, `argMin`, and `argMax`
  payloads.
- `DerivedValueConfig` names the output metric, source column, and derived
  value kind.

### `asap_types/src/stateful_transition.rs`

- `StatefulTransitionConfig` describes a predecessor-dependent operator: its
  source population, partition key, remembered column, predicate, output
  labels, gap units, and ordered-summary behavior.

### `asap_types/src/workload_plan.rs`

- `DerivedRepresentation` describes one reusable derivation and its consumers.
- `MaintainedRepresentation` describes one physical summary, its grouping,
  temporal organization, and consumers.
- `PersistencePolicy` records intended durability and recovery behavior.
- `WorkloadPlanMetadata::add_derived_representation` deduplicates equivalent
  derivations and merges their consumer lists.
- `WorkloadPlanMetadata::add_maintained_representation` does the same for
  maintained state.

### `asap_types/tests/sql_capability_regressions.rs`

This is an extra regression suite for SQL capability matching. It covers
grouping labels, distinct-member state, top-k keys, subtypes, and spatial
filters.

### `sql_utilities/.../pattern_rewrites.rs`

This file contains the prototype SQL decomposition library. Its main function
families are:

| Functions | Purpose | Why this exists, in simple words |
|---|--- | --- |
| `looks_like_*` | Cheaply decides whether a specialized parser should run. | Fast screening. It avoids running a full specialized parser for every query. |
| `parse_*` | Extracts the source, filters, grouping, aggregates, windows, ordering, and limits for one supported form. | Core query understanding. It extracts fields, filters, grouping, time range, and residual work. |
| `build_*_surrogate` | Builds one or more atomic aggregate queries for planning. | Planner bridge. It turns a complex query into simpler aggregates the planner can handle. |
| `rewrite_*` | Produces the normalized or residual form used during serving. | Serving bridge. It rebuilds the user's requested answer from maintained aggregates. |
| `parse_lag_transition_query`, `parse_lag_gap_query` | Recognizes predecessor-dependent path changes and inter-arrival gaps. | Core query understanding. It extracts fields, filters, grouping, time range, and residual work. |
| `parse_token_select_query`, `parse_token_explode_query`, `parse_arrayzip_edge_explode_query` | Recognizes origin extraction, AS membership, and AS-edge fanout. | Core query understanding. It extracts fields, filters, grouping, time range, and residual work. |
| `parse_moas_query` | Recognizes multi-origin prefix analysis. | Core query understanding. It extracts fields, filters, grouping, time range, and residual work. |
| `parse_select_distinct_query`, `parse_group_array_distinct_query` | Separates exact member output from distinct-cardinality state. | Core query understanding. It extracts fields, filters, grouping, time range, and residual work. |
| `parse_computed_group_by_query`, `parse_computed_value_agg_query`, `parse_arg_agg_query` | Recognizes derived group keys, values, and argument extrema. | Core query understanding. It extracts fields, filters, grouping, time range, and residual work. |
| `parse_multi_aggregate_query`, `parse_derived_ratio_query` | Splits composite outputs into atomic requirements and residual arithmetic. | Core query understanding. It extracts fields, filters, grouping, time range, and residual work. |
| Histogram, running-total, bucketed-top-N, and correlated-subquery parsers | Recognize the remaining composed workload families. | Coverage extension. It handles composed dashboard queries instead of falling back completely. |

The file is 7,818 lines. It mixes generic SQL decomposition with BGP
expressions and should not become one upstream module.

### `sql_utilities/.../spatial_filter.rs`

- `SpatialPredicate` is the runtime predicate representation.
- `parse_spatial_predicate` parses one supported SQL clause.
- `compile_filter` compiles a conjunction once for repeated ingest checks.
- `evaluate_predicate` evaluates one predicate against a decoded row.
- `evaluate_filter` applies the compiled conjunction.
- `literal_equality_lifts` finds literal predicates that may become a shared
  physical grouping dimension.
- `remove_matching_literal_domain_guard` removes a predicate after it has been
  represented physically.
- `is_filter_fully_enforceable` rejects filters the ingest runtime cannot
  reproduce exactly.

## BGPronto extras: planner

### Prototype optimizer modules

| File | Main functions and types | Why this exists, in simple words |
|---|--- | --- |
| `optimizer/accuracy_model.rs` | `estimate_accuracy` predicts candidate error; `meets_error_bound` and `meets_failure_bound` enforce the workload policy. | Approximation safety. It rejects sketches that cannot meet the requested error bound. |
| `optimizer/resource_model.rs` | `estimate_instance_bytes` estimates retained state; `estimate_update_operations` estimates ingest work. | Cost comparison. It estimates which valid state is likely to use fewer resources. |
| `optimizer/sharing_greedy.rs` | `sharing_greedy_assign` assigns requirements to shared facilities using marginal cost. `SharingGreedyOptions` controls the heuristic. | Prototype sharing heuristic. Useful as evidence, but current upstream now has a newer optimizer. |

Current upstream's `rqe-optimizer` now owns these responsibilities. These
files are extras, but they should not be moved to current upstream.

### SQL physical and logical planning

| File | Main functions and types | Why this exists, in simple words |
|---|--- | --- |
| `sql/greedy_physical.rs` | `optimize_sql_physical_plan` selects a feasible exact or approximate representation per state using configured error limits. | Prototype fast selector. Useful as a baseline, not the preferred final optimizer. |
| `sql/logical_plan.rs` | `SqlWorkloadLogicalPlan` is the serialized workload plan. `build_sql_workload_logical_plan` creates query bindings, derived observations, state requirements, and residuals. `validate_selected_workload_plan` checks that selected states satisfy those bindings. `TypedResidualPlan` describes joins, filters, arithmetic, sorting, limits, rebucketing, cumulative output, and stateful history. | Explainability and validation. It records exactly what is maintained and what remains for query time, then checks that the selected state can really answer the query. |
| `sql/predicate_sharing.rs` | `lift_shared_literal_predicates` replaces compatible literal-filtered states with one state grouped by the filtered column. | Sharing correctness. Two summaries cannot be shared if they represent different records. |
| `sql/temporal.rs` | `plan_hierarchical_windows` selects exact aligned levels for one query. `plan_workload_hierarchy` shares levels across the workload. `explicit_population_durations_ms` extracts window lengths. `select_effective_repetition` resolves query cadence. | Time-design logic. It compares fine and coarse stored intervals instead of forcing one size. |
| `sql/workload_optimizer.rs` | `optimize_sql_workload` generates candidates, enforces capability and accuracy, and selects shared derivations and states. `WorkloadPlannerOptions`, `WorkloadEstimates`, and `WorkloadCostWeights` define its model. | Core workload idea. It chooses shared resources across all queries rather than one query at a time. |

## BGPronto extras: ingestion and state

### MRT ingestion

#### `precompute_engine/mrt_ingest.rs`

- `MrtFileIngestConfig` contains the file, metric, collector, and batch
  settings.
- `MrtFileIngestSource::new` creates a finite-file ingest source.
- `build_row_expansion_config` compiles configured derivations for an MRT row.
- `build_projected_row_expansion_config` keeps only fields required by the
  selected plan.
- `required_mrt_row_columns` computes that projection.
- `ingest_one_mrt_file_blocking` decodes one MRT file and routes its rows.
- `ingest_one_mrt_file_blocking_with_ops` runs the same decode with derivation
  and transition operators.

#### `precompute_engine/mrt_directory_ingest.rs`

- `MrtDirectoryIngestSource` watches a directory and ingests newly discovered
  files in timestamp order.
- `MrtBatchDirectoryIngestSource` reads a finite directory with bounded
  concurrency and completes after the batch.
- The module derives source watermarks from standard MRT filenames so complete
  intervals can close.

### Row derivation

| File | Main functions and types | Why this exists, in simple words |
|---|--- | --- |
| `precompute_engine/computed_labels.rs` | `compute_label_values` executes one computed-label rule and returns zero, one, or several values. | Reusable derivation. It computes fields such as origin ASN once instead of reparsing every query. |
| `precompute_engine/derived_value.rs` | Re-exports the shared derived-value configuration for the runtime. | Supports aggregates whose input is computed rather than stored as a raw numeric field. |
| `precompute_engine/row_expansion.rs` | `materialize` computes and caches reusable derivations for one row. `persist_and_expand` records retained derivations and emits samples. `expand_row_to_samples` and `expand_cached` produce independent fanout variants without taking a Cartesian product of unrelated expansions. `RowExpansionConfig` binds physical columns and derived streams. | Core fanout support. One AS path can become several AS or AS-edge observations. |
| `precompute_engine/stateful_transition.rs` | `StatefulTransitionOperator::process_row` looks up the previous value for a partition, evaluates the transition or gap predicate, updates predecessor state, and emits an event when required. | Core history support. Path changes and gaps require the previous event. |
| `precompute_engine/derived_replay.rs` | `DerivedReplaySource` reads retained derived events. `replay_event_to_samples` reconstructs routed samples for newly installed state. | Replanning support. New summaries can be built from retained derived rows instead of raw MRT files. |

### New accumulators

| File | Main functions and types | Why this exists, in simple words |
|---|--- | --- |
| `precompute_operators/multiple_arg_accumulator.rs` | `MultipleArgAccumulator::new_argmax` and `new_argmin` create grouped extrema. `update` keeps the winning timestamp and string payload. Deserializers restore stored state. | Needed for arg-min and arg-max queries that also return the winning row's payload. |
| `precompute_operators/ordered_transition_accumulator.rs` | `OrderedTransitionAccumulator::from_events` summarizes ordered endpoints and internal changes. `total_transitions` returns the merge-correct transition count across adjacent panes. | Needed for correct change counts across stored interval boundaries. |

### Durability

| File | Main functions and types | Why this exists, in simple words |
|---|--- | --- |
| `stores/derived_event_journal.rs` | `DerivedEventJournal::append` records a derived event, `flush_sync` makes it durable, and `read_events` reads events for replay. | Incremental replanning support. It retains normalized observations for future summaries. |
| `stores/durable_journal.rs` | `DurableJournal::append` records completed state and `replay_into` restores it into a store after restart. | Resilience. It restores maintained state after restart instead of recomputing everything. |

### Temporal serving

#### `engines/simple_engine/temporal_cover.rs`

- `levels_for_group` reads the physical levels registered for one semantic
  state.
- `exact_temporal_cover` chooses adjacent states that cover the requested
  interval exactly, using fine levels at boundaries and coarser levels inside.

## BGPronto extras: experiment programs

These are executable research drivers, not production runtime modules.

### `src/bin/dashboard_eval.rs`

- `main` loads panel definitions, instantiates their query schedule, runs the
  dashboard workload, and records latency and process usage.
- `parse_range_ms` parses workload duration strings.
- `read_rusage` reads process CPU and memory counters.

### `src/bin/experiment1_eval.rs`

- `main` runs the first controlled evaluation workload and writes per-query
  and summary results.
- `override_sketch_parameters_in_streaming_config` applies experiment-specific
  sketch settings.
- `run_query_with_rss_sample` measures one query while sampling resident
  memory.
- `read_rusage` reads CPU and memory counters.

## BGPronto extra: BGP domain library

### `bgp-enrichment/src/lib.rs`

| Function or type | Purpose | Why this exists, in simple words |
|---|--- | --- |
| `origin_asn` | Returns the final normalized AS-path token. | Common BGP primitive. Many analyses group or filter by the origin AS. |
| `path_tokens` | Iterates through every AS in path order. | Enables queries about every AS appearing in a path. |
| `path_edges` | Returns consecutive AS pairs. | Enables adjacency, upstream, and route-leak-style analyses. |
| `path_length` | Counts AS-path tokens. | Enables path-length distributions and path-inflation analyses. |
| `time_bucket` | Aligns an event timestamp to a fixed-width bucket. | Keeps time-series summaries on the same boundaries used by SQL. |
| `RouteKey` | Identifies the route stream used by stateful operators. | Defines which events belong to one route history before comparing updates. |
| `PathChangeDetector::observe` | Remembers the previous path and reports whether it changed. | Enables path-change analysis that independent rows cannot answer. |
| `InterArrivalGap::observe` | Returns the elapsed time since the prior event for a key. | Enables update-gap, burstiness, and inactivity analysis. |
| `gap_seconds` | Parses SQL-style timestamps and returns their difference in seconds. | Enables update-gap, burstiness, and inactivity analysis. |

`bgp-enrichment/Cargo.toml` and `README.md` define and document this extra
crate.

## BGPronto extras: documentation

| File | Purpose | Why this exists, in simple words |
|---|--- | --- |
| `docs/02-components/bgpiggy-upstream-function-review.md` | Earlier function and ownership review against the fork ancestor. | Documentation only. It helps people understand or run the system and does not change execution. |
| `docs/02-components/planner-runtime-contract-review.md` | Traces planner artifacts to runtime use and identifies the duplicate planner/runtime SQL lowering path. | Documentation only. It helps people understand or run the system and does not change execution. |

## BGPronto extras: package

### `packaging/bgpronto/run.sh`

| Function | Purpose | Why this exists, in simple words |
|---|--- | --- |
| `plan_workload` | Runs the planner and verifies its four output artifacts. | User-facing packaging. It hides internal commands behind a small interface. |
| `write_engine_config` | Builds an engine configuration for directory or finite-file MRT ingestion. | User-facing packaging. It hides internal commands behind a small interface. |
| `start_engine` | Starts the query engine against a local MRT directory. | User-facing packaging. It hides internal commands behind a small interface. |
| `submit_query` | Sends one SQL file to the local ClickHouse-compatible endpoint. | User-facing packaging. It hides internal commands behind a small interface. |
| `run_example` | Downloads the fixture, plans the example, ingests it, runs three queries, and compares exact golden results. | User-facing packaging. It hides internal commands behind a small interface. |
| `check_local` | Checks that the planner, engine, and `curl` are available. | User-facing packaging. It hides internal commands behind a small interface. |

### Other package files

| File | Purpose | Why this exists, in simple words |
|---|--- | --- |
| `Dockerfile` | Builds the planner and query engine, then installs the BGPronto wrapper in a small runtime image. | Deployment convenience. External users get a repeatable environment without manual Rust setup. |
| `README.md` | Gives Docker and native workflows, input locations, output locations, and privacy behavior. | Documentation only. It helps people understand or run the system and does not change execution. |
| `UPSTREAMING.md` | Separates generic ASAPQuery, BGP-specific, and experiment-only ownership. | Migration documentation only. Useful to maintainers, not part of the running system. |
| `UPSTREAM_COMPARISON.md` | Gives the path-level migration decision against current `main`. | Migration documentation only. Useful to maintainers, not part of the running system. |
| `UPSTREAM_FILE_STATUS.md` | Lists every in-scope path and its three-way status. | Migration documentation only. Useful to maintainers, not part of the running system. |
| `example/fetch-example-data.sh` | Downloads one pinned BGPKIT fixture and verifies its SHA-256 digest. | Reproducibility. Everyone tests with the same verified MRT fixture. |
| `example/workload.yaml` | Defines the three-query smoke workload. | Smoke-test input. It proves planning, ingestion, and serving work together. |
| `example/queries/01_top_prefixes.sql` | Ranks prefixes by update count. | Example only. It provides a simple public query without private workload data. |
| `example/queries/02_top_peers.sql` | Ranks peer ASNs by update count. | Example only. It provides a simple public query without private workload data. |
| `example/queries/03_update_types.sql` | Counts announcements and withdrawals. | Example only. It provides a simple public query without private workload data. |
| `example/expected-output/01_top_prefixes.tsv` | Stores the exact result for the prefix query on the pinned fixture. | Validation only. It stores a known-correct answer for the example fixture. |
| `example/expected-output/02_top_peers.tsv` | Stores the exact result for the peer query on the pinned fixture. | Validation only. It stores a known-correct answer for the example fixture. |
| `example/expected-output/03_update_types.tsv` | Stores the exact result for the update-type query on the pinned fixture. | Validation only. It stores a known-correct answer for the example fixture. |
| `example/**/README.md` | Documents the fixture and expected run directory. | Documentation only. It helps people understand or run the system and does not change execution. |

## Legacy files

BGPronto retains 52 paths that current upstream removed. They include the old
Python PromQL utilities, DataFusion summary library, previous optimizer
pipeline, logical/physical DataFusion engine, Kafka ingest, legacy stores, and
their tests. BGPronto did not add most of these files; it continued from the
older tree. They are listed individually under **Legacy path retained by
BGPronto but removed upstream** in `UPSTREAM_FILE_STATUS.md`.

Do not treat a legacy file as a BGPronto addition. Its behavior must either be
mapped to the current upstream replacement or left behind.

## Reading the result

The comparison shows three distinct bodies of work:

1. **Small BGP domain code:** `bgp-enrichment` and the MRT decoder. This can be
   isolated and moved first.
2. **Generic additions:** row fanout, stateful transitions, argument extrema,
   exact temporal covers, and typed residuals. These need focused upstream
   changes against current interfaces.
3. **Prototype integration code:** the large SQL shape library, local workload
   optimizer, and whole-query serving handlers. These demonstrate behavior but
   overlap newer upstream design. They should guide tests and requirements,
   not be copied as files.

For exact path status, use `UPSTREAM_FILE_STATUS.md`. For the proposed
destination of each BGPronto component, use `UPSTREAM_COMPARISON.md`.


