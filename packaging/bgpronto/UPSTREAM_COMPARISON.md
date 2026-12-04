# BGPronto comparison with current ASAPQuery `main`

This document gives the migration decision for each BGPronto component. For
the source-level review, see
[`UPSTREAM_FUNCTION_COMPARISON.md`](UPSTREAM_FUNCTION_COMPARISON.md). For the
complete three-way path inventory, see
[`UPSTREAM_FILE_STATUS.md`](UPSTREAM_FILE_STATUS.md).

This review compares the working BGPronto checkout with a clean copy of the
current ASAPQuery default branch. It is a migration map, not a proposal to
merge the working branch wholesale.

## Compared revisions

- BGPronto checkout: branch `sql-normalizer-pattern-recognition`, commit
  `1cd9a00ffaee1a3ca0ad7a751fd5c78181ec9895`, plus its current modified and
  untracked files.
- Common ancestor with upstream: `6b985fe1a01f15d13a176d40f4d885d77dcc11c9`.
- Current upstream `main`: `42d4e1cfcb7d288ae5780a90deec9b0ee8364d1d`.
- At review time, upstream `main` was 230 commits ahead of the common ancestor,
  while the BGPronto branch contained 10 committed changes after it.

The clean upstream checkout used for the comparison is represented as:

```text
<local upstream ASAPQuery checkout>
```

The BGPronto development checkout used for the comparison is represented as:

```text
<local BGPronto development checkout>
```

## Main conclusion

Do not merge upstream `main` into the dirty BGPronto checkout and do not copy
the modified core files over the clean checkout. The two code lines have
diverged substantially:

- upstream now contains `rqe-optimizer`, with candidate generation, measured
  cost and accuracy models, temporal window choices, sharing, and MILP
  selection;
- BGPronto independently added its own workload optimizer, temporal planner,
  logical plan, and SQL serving handlers;
- upstream documents a future `InstallablePlan`, `IngestEngine`,
  `QueryEngine`, `QueryDispatcher`, and `asap-adapters` architecture, but that
  architecture is not implemented on `main` yet;
- current upstream `QueryResult` still contains only `Vector` and `Matrix`, and
  there is no `asap-adapters` crate;
- upstream has no MRT or BGP implementation.

The safe strategy is to keep BGPronto as a domain extension and port one
vertical slice at a time onto current `main`.

## Proposed destination layout

The latest repository organizes runnable products as top-level directories
such as `asap-quickstart` and `asap-dropin`. BGPronto should follow that
convention instead of remaining under a generic `packaging/` directory.

```text
ASAPQuery/
  bgpronto/
    README.md
    Dockerfile
    run.sh
    example/
    crates/
      bgp-enrichment/
      bgp-ingest/
      bgp-sql/
    tests/
  docs/
    02-components/bgpronto.md
    03-how-to-guides/operations/run-bgpronto.md
```

This is an immediate, conservative layout. If upstream implements the
documented `asap-adapters` crate, `bgp-ingest` can later become an adapter
within that crate without changing the operator-facing `bgpronto/` interface.

## Packaging files

These files can move together, after their build and command paths are updated
for current `main`.

| Current path | Destination | Decision |
|---|---|---|
| `packaging/bgpronto/README.md` | `bgpronto/README.md` | Keep; update planner/runtime limitations after the first ported vertical slice works. |
| `packaging/bgpronto/Dockerfile` | `bgpronto/Dockerfile` | Keep structure; rebuild against current workspace members. |
| `packaging/bgpronto/run.sh` | `bgpronto/run.sh` | Keep CLI contract; replace assumptions about four BGPronto planner artifacts as the upstream plan interface settles. |
| `packaging/bgpronto/UPSTREAMING.md` | `.design_docs/bgpronto-upstream-boundary.md` | Fold into this migration document; it is maintainer guidance, not user documentation. |
| `packaging/bgpronto/UPSTREAM_COMPARISON.md` | `.design_docs/bgpronto-upstream-comparison.md` | Keep during the port; remove revision-specific details after migration. |
| `packaging/bgpronto/example/workload.yaml` | `bgpronto/example/workload.yaml` | Keep as the smoke workload. |
| `packaging/bgpronto/example/fetch-example-data.sh` | `bgpronto/example/fetch-example-data.sh` | Keep with pinned URL and digest. |
| `packaging/bgpronto/example/data/README.md` | `bgpronto/example/data/README.md` | Keep. |
| `packaging/bgpronto/example/queries/01_top_prefixes.sql` | same under `bgpronto/example/` | Keep. |
| `packaging/bgpronto/example/queries/02_top_peers.sql` | same under `bgpronto/example/` | Keep. |
| `packaging/bgpronto/example/queries/03_update_types.sql` | same under `bgpronto/example/` | Keep. |
| `packaging/bgpronto/example/expected-output/*.tsv` | same under `bgpronto/example/` | Keep as end-to-end golden results. |
| `packaging/bgpronto/example/expected-output/README.md` | same under `bgpronto/example/` | Keep. |

The packaging directory cannot be copied to upstream and expected to work
immediately. Current upstream does not understand MRT input or BGPronto's BGP
query plan artifacts. The first milestone is to make these three example
queries pass on the clean checkout.

## BGP-specific code

These files encode BGP or MRT semantics. They should remain behind the
BGPronto boundary rather than being inserted directly into generic planner or
engine modules.

| Current path | Destination | Decision |
|---|---|---|
| `bgp-enrichment/Cargo.toml` | `bgpronto/crates/bgp-enrichment/Cargo.toml` | Move and add to the workspace only when its public API is stable. |
| `bgp-enrichment/README.md` | `bgpronto/crates/bgp-enrichment/README.md` | Keep and expand normalization semantics. |
| `bgp-enrichment/src/lib.rs` | `bgpronto/crates/bgp-enrichment/src/lib.rs` | Move largely intact; it is small, independent, and already unit-tested. |
| `asap-query-engine/src/precompute_engine/mrt_ingest.rs` | `bgpronto/crates/bgp-ingest/src/file.rs` | Extract MRT decoding and row construction; do not copy the engine coupling. |
| `asap-query-engine/src/precompute_engine/mrt_directory_ingest.rs` | `bgpronto/crates/bgp-ingest/src/directory.rs` | Extract file discovery and MRT boundary logic; implement the current ingest interface at the edge. |
| BGP expression rules inside `pattern_rewrites.rs` | `bgpronto/crates/bgp-sql/` | Extract origin, path-token, path-edge, prefix, MOAS, and transition expressions into a domain plugin. |

The current MRT files also contain experiment controls such as prefix sampling
and synthetic prefix expansion. Those controls belong under the evaluation
tree, not in the production ingest adapter.

## Generic code that may be upstreamed in small PRs

These ideas are useful beyond BGP, but their current files should not be
copied wholesale.

| Current path | Latest-upstream comparison | Porting decision |
|---|---|---|
| `asap_types/src/computed_label.rs` | No upstream equivalent. | Recast as a typed projection/fanout node in the chosen plan IR. Keep BGP operators outside the generic type. |
| `asap_types/src/derived_value.rs` | No upstream equivalent. | Recast as typed value projection and argument-extremum requirements. |
| `asap_types/src/stateful_transition.rs` | No upstream equivalent. | Add only after partition key, ordering, boundary, and recovery semantics are typed and tested. |
| `asap_types/src/workload_plan.rs` | Overlaps upstream `rqe-optimizer` and proposed `InstallablePlan`. | Do not port this file. Express BGPronto requirements using the upstream plan representation. |
| `sql_utilities/.../spatial_filter.rs` | No equivalent evaluator; upstream RAQEs carry `spatial_filter`, but current fact validation rejects nonempty filters. | Split into a typed predicate AST, schema-aware evaluator, and tests. Upstream those pieces independently. |
| `sql_utilities/.../pattern_rewrites.rs` | No equivalent; file is 7,818 lines and mixes generic SQL with BGP rules. | Do not port as one file. Split generic decomposition, generic residual operators, and `bgp-sql`. |
| `precompute_engine/row_expansion.rs` | No upstream equivalent. | Reimplement as execution of projection/fanout plan nodes; avoid a second config language. |
| `precompute_engine/computed_labels.rs` | No upstream equivalent. | Fold into the same typed projection/fanout execution layer. |
| `precompute_engine/stateful_transition.rs` | No upstream equivalent. | Implement as an ordered stateful operator after its contract is accepted. |
| `precompute_engine/derived_replay.rs` | No upstream equivalent. | Defer; it is recovery infrastructure, not needed for the first packaged vertical slice. |
| `precompute_operators/multiple_arg_accumulator.rs` | No upstream equivalent. | Candidate for a standalone generic accumulator PR with planner capability and query tests. |
| `precompute_operators/ordered_transition_accumulator.rs` | No upstream equivalent. | Candidate for a later standalone PR after transition semantics are fixed. |
| `engines/simple_engine/temporal_cover.rs` | Overlaps upstream `sliding_window_composition.rs` and `rqe-optimizer` window planning. | Port tests and missing behavior, not this file. |
| `stores/derived_event_journal.rs` | No upstream equivalent. | Defer to a separate durability/recovery design. |
| `stores/durable_journal.rs` | No upstream equivalent. | Defer to a separate durability/recovery design. |

## Planner files

Current upstream now owns workload-wide selection in `rqe-optimizer`. The
following BGPronto planner files must not be copied into the new checkout:

| Current file or group | Decision |
|---|---|
| `optimizer/accuracy_model.rs` | Map any BGP-specific accuracy requirements into `rqe-optimizer::Accuracy`; do not keep a second model. |
| `optimizer/candidate_gen.rs` | Use `rqe-optimizer` candidate generation and add only missing capabilities there. |
| `optimizer/cost_model.rs` | Use upstream measured atomic costs and usage model. |
| `optimizer/greedy.rs` | Do not port; upstream has enumeration/MILP and its own comparison baselines. |
| `optimizer/pipeline.rs` | Replace with a thin SQL-to-RAQE integration pipeline. |
| `optimizer/resource_model.rs` | Map derivation costs into upstream workload facts or a reviewed extension. |
| `optimizer/sharing_greedy.rs` | Do not port; sharing belongs in the upstream optimizer. |
| `optimizer/sketch_properties.rs` | Map only genuinely missing capability metadata into upstream family properties. |
| `sql/greedy_physical.rs` | Do not port. |
| `sql/workload_optimizer.rs` | Do not port; it is 2,372 lines overlapping `rqe-optimizer`. |
| `sql/temporal.rs` | Do not port wholesale; upstream already selects deployment windows and slides. |
| `sql/predicate_sharing.rs` | Keep as a later, separate predicate-sharing proposal after filter facts are supported. |
| `sql/logical_plan.rs` | Do not port the 2,269-line file. Produce RAQEs plus a small residual query plan using the accepted upstream plan interface. |

The modified existing planner files also diverge sharply from current
upstream. They must be edited against upstream APIs rather than overwritten:

```text
asap-planner-rs/Cargo.toml
asap-planner-rs/src/bin/optimizer_cli.rs
asap-planner-rs/src/config/input.rs
asap-planner-rs/src/elastic_dsl/generator.rs
asap-planner-rs/src/generator.rs
asap-planner-rs/src/lib.rs
asap-planner-rs/src/main.rs
asap-planner-rs/src/optimizer/mod.rs
asap-planner-rs/src/planner/agg_config.rs
asap-planner-rs/src/planner/elastic_dsl.rs
asap-planner-rs/src/planner/sketch.rs
asap-planner-rs/src/planner/sql.rs
asap-planner-rs/src/planner/window.rs
asap-planner-rs/src/planner_output.rs
asap-planner-rs/src/promql/generator.rs
asap-planner-rs/src/sql/controller.rs
asap-planner-rs/src/sql/generator.rs
asap-planner-rs/src/sql/mod.rs
asap-planner-rs/tests/sql_integration.rs
```

The main integration to preserve is semantic, not textual:

```text
BGP SQL -> atomic requirements/RAQEs + residual plan
        -> upstream candidates and workload optimizer
        -> executable bindings
```

Upstream's current RAQE conversion is still manual, and nonempty spatial
filters are rejected by workload-fact validation. SQL-to-RAQE decomposition
and filter-aware facts are therefore the first planner gaps BGPronto can fill.

## Query-engine files

The local query engine has accumulated whole-query handlers in
`simple_engine/sql.rs` (11,104 lines versus 1,876 lines upstream). Copying that
file would undo upstream work and preserve the shape-list architecture the
paper itself identifies as a limitation.

### Do not copy directly

```text
asap-query-engine/src/engines/logical/plan_builder.rs
asap-query-engine/src/engines/simple_engine/sql.rs
asap-query-engine/src/engines/simple_engine/mod.rs
asap-query-engine/src/main.rs
asap-query-engine/src/engine_config.rs
asap-query-engine/src/drivers/query/servers/http.rs
asap-query-engine/src/drivers/query/fallback/clickhouse.rs
asap-query-engine/src/data_model/precomputed_output.rs
```

Instead, the first upstream runtime slice should support only the packaged
example's three grouped-count queries. It should decode MRT rows, execute a
selected count plan, and return a SQL table response. More residual operators
can then be added compositionally.

### Existing engine files requiring manual behavioral ports

The following local modifications touch upstream files that have also changed.
Each needs a focused test and a small patch; none should be overwritten:

```text
asap-query-engine/src/data_model/key_by_label_values.rs
asap-query-engine/src/data_model/traits.rs
asap-query-engine/src/drivers/ingest/prometheus_remote_write.rs
asap-query-engine/src/drivers/ingest/victoriametrics_remote_write.rs
asap-query-engine/src/drivers/query/adapters/clickhouse_http.rs
asap-query-engine/src/engines/query_result.rs
asap-query-engine/src/engines/simple_engine/promql.rs
asap-query-engine/src/lib.rs
asap-query-engine/src/precompute_engine/accumulator_factory.rs
asap-query-engine/src/precompute_engine/csv_ingest.rs
asap-query-engine/src/precompute_engine/engine.rs
asap-query-engine/src/precompute_engine/ingest_source.rs
asap-query-engine/src/precompute_engine/json_ingest.rs
asap-query-engine/src/precompute_engine/mod.rs
asap-query-engine/src/precompute_engine/output_sink.rs
asap-query-engine/src/precompute_engine/series_router.rs
asap-query-engine/src/precompute_engine/window_manager.rs
asap-query-engine/src/precompute_engine/worker.rs
asap-query-engine/src/precompute_operators/count_min_sketch_with_heap_accumulator.rs
asap-query-engine/src/precompute_operators/delta_set_aggregator_accumulator.rs
asap-query-engine/src/precompute_operators/mod.rs
asap-query-engine/src/precompute_operators/multiple_sum_accumulator.rs
asap-query-engine/src/precompute_operators/set_aggregator_accumulator.rs
asap-query-engine/src/stores/mod.rs
asap-query-engine/src/stores/simple_map_store/common.rs
asap-query-engine/src/stores/simple_map_store/global.rs
asap-query-engine/src/stores/simple_map_store/mod.rs
asap-query-engine/src/stores/simple_map_store/per_key.rs
asap-query-engine/src/stores/traits.rs
```

The local `stores/simple_map_store/legacy/` copies should not be upstreamed.

### Experiment binaries and benches

These should not enter the production package or generic runtime:

```text
asap-query-engine/src/bin/dashboard_eval.rs
asap-query-engine/src/bin/experiment1_eval.rs
asap-query-engine/src/bin/show_logical_plans.rs
asap-query-engine/src/bin/test_offline_precomputes.rs
asap-query-engine/benches/simple_store_bench.rs
```

Retain useful scenarios as integration tests or move benchmark drivers to a
BGPronto evaluation repository.

## Shared type files

These existing files differ in both lines of development. Do not choose one
version. Reintroduce only fields required by an accepted vertical slice:

```text
asap-common/dependencies/rs/asap_types/src/aggregation_config.rs
asap-common/dependencies/rs/asap_types/src/aggregation_reference.rs
asap-common/dependencies/rs/asap_types/src/capability_matching.rs
asap-common/dependencies/rs/asap_types/src/inference_config.rs
asap-common/dependencies/rs/asap_types/src/lib.rs
asap-common/dependencies/rs/asap_types/src/query_requirements.rs
asap-common/dependencies/rs/asap_types/src/streaming_config.rs
asap-common/dependencies/rs/promql_utilities/src/query_logics/enums.rs
asap-common/dependencies/rs/promql_utilities/src/query_logics/logics.rs
```

`Cargo.toml` and `Cargo.lock` must be regenerated from the destination tree;
the local versions must never replace upstream's versions.

## Documentation

| Current documentation | Destination | Decision |
|---|---|---|
| `docs/02-components/bgpiggy-upstream-function-review.md` | `.design_docs/bgpronto-function-inventory.md` | Keep as internal migration evidence; update names and revision. |
| `docs/02-components/planner-runtime-contract-review.md` | `.design_docs/bgpronto-plan-contract-gap.md` | Keep the finding, but reconcile it with upstream's `asapplanner-engine-boundaries.md`. |
| BGPronto operator instructions | `bgpronto/README.md` and `docs/03-how-to-guides/operations/run-bgpronto.md` | Public user documentation. |
| BGPronto component overview | `docs/02-components/bgpronto.md` | Add only after the current-main vertical slice works. |
| Paper figures, meeting decks, audit snapshots, and generated builds | outside the upstream repository | Do not upstream. |

Do not replace upstream `docs/02-components/README.md`; add a single BGPronto
entry after the component exists.

## Evaluation code and workloads

The current `evaluation/` and `local_experiments/` trees contain paper runs,
machine-specific monitors, generated files, cached bytecode, plots, and
results. They should not be included in the first upstream change.

Potentially reusable pieces may later move as follows:

| Material | Possible destination | Gate |
|---|---|---|
| Minimal correctness workloads | `bgpronto/tests/fixtures/` | Small, licensed, deterministic, and used in CI. |
| BGP query corpus | Separate BGPBench artifact or `benchmarks/queries/bgp/` | Remove private queries/data and document provenance. |
| Reusable end-to-end runner | `asap-tools/experiments/bgpronto/` | Must use upstream experiment APIs and contain tests. |
| Motivation baselines, plotting scripts, monitor scripts, paper outputs | Separate research-artifact repository | Do not upstream. |
| `__pycache__`, generated results, machine paths, temporary logs | nowhere | Exclude. |

## Recommended port sequence

1. **Freeze the current prototype.** Commit or archive the intended BGPronto
   source separately from results and generated files.
2. **Add the small BGP enrichment crate.** No engine integration; unit tests
   only.
3. **Add a minimal MRT adapter.** Decode the pinned fixture into a documented
   table row type. Keep sampling and synthetic expansion out.
4. **Add grouped count as one vertical slice.** Make the three packaged
   example queries pass on current `main`.
5. **Add SQL-to-RAQE decomposition.** Emit upstream `Raqe` objects and a small
   residual plan instead of invoking the local workload optimizer.
6. **Add filter-aware workload facts.** Required before BGP collector and
   operation filters can safely share state.
7. **Port generic capabilities separately.** Distinct members/cardinality,
   top-k, argument extrema, fanout, and ordered transitions should each be a
   focused change with tests.
8. **Move the package wrapper.** Only after the clean-main example passes,
   move `packaging/bgpronto` to top-level `bgpronto` and build its image.
9. **Consider durability and recovery last.** Journals and derived replay are
   independent of the initial operator-facing package.

## Immediate next action

Do not start by moving files. Start with a clean branch from
`42d4e1cfcb7d288ae5780a90deec9b0ee8364d1d` and create the smallest PR:

```text
feat(bgp): add reusable BGP enrichment operators
```

That PR should contain only the small enrichment crate, its tests, workspace
wiring, and a short component README. It should not include MRT ingestion,
planner changes, query handlers, packaging, or paper evaluation code.
