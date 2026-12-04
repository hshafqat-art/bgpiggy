# BGPiggy upstream function and architecture review

This document is a manual review of the production code that turns ASAPQuery
into the current BGPiggy prototype. Its purpose is to support two next steps:

1. split the work into reviewable upstream changes; and
2. identify the smallest stable interface that can be packaged for BGP users.

The review describes each public or architecturally significant function in
terms of its input, output, side effects, and relationship to ASAPQuery. It does
not enumerate test helpers, plotting code, experiment drivers, or every private
SQL string-parsing helper. Those files matter for validation, but they are not
part of the production package boundary.

## 1. Review basis

- **ASAPQuery baseline:** merge-base commit
  `6b985fe1a01f15d13a176d40f4d885d77dcc11c9`.
- **Reviewed BGPiggy code:** branch `sql-normalizer-pattern-recognition`, commit
  `1cd9a00ffaee1a3ca0ad7a751fd5c78181ec9895`, plus the current modified and
  untracked source files.
- **Important consequence:** several production modules are not committed.
  Upstreaming must begin by making a clean inventory and committing the intended
  source independently of experiment outputs.

The comparison is against the fork ancestor, not the latest public `main`,
because public ASAPQuery and BGPiggy have both evolved since the fork.

## 2. The architectural boundary

### 2.1 What ASAPQuery already provides

The baseline system already has:

- recurring SQL and PromQL query configuration;
- a narrow SQL aggregate parser;
- per-query mapping from a recognized statistic to an accumulator;
- exact and approximate accumulators such as sums, minima/maxima, CMS,
  CMS-with-heap, HLL, KLL/HydraKLL, and set state;
- worker-local window maintenance;
- mergeable precomputed outputs and in-memory stores;
- simple query-to-state matching and state merging;
- HTTP query adapters and optional exact-backend forwarding; and
- identical-state deduplication based on physical configuration keys.

Therefore, maintaining sketches, merging windows, forwarding unsupported
queries, and sharing *identical* aggregation configurations are inherited
ASAPQuery capabilities. They should not be described as BGPiggy inventions.

### 2.2 What BGPiggy adds

BGPiggy adds four main capabilities:

1. **BGP-aware query decomposition.** It recognizes SQL expressions that derive
   origins, path members, path edges, prefix attributes, and changes between
   successive routes, then separates maintainable aggregates from residual SQL
   operations.
2. **A BGP ingestion data plane.** It decodes MRT records, materializes derived
   labels and values, handles fanout without multiplying unrelated expansions,
   and emits stateful change/gap observations.
3. **Workload-wide physical planning.** It constructs exact and approximate
   candidates, represents shared derivations and states explicitly, and selects
   resources for a query ensemble rather than mapping each query independently.
4. **Composed SQL serving.** It reads one or more maintained states and applies
   residual membership, arithmetic, grouping, filtering, ordering, and top-k
   logic to reconstruct the submitted query.

The intended flow is:

```text
SQL workload + cadence + accuracy policy
  -> query recognition and decomposition
  -> logical requirements and derived observations
  -> exact/approximate candidates and time organization
  -> shared workload plan
  -> streaming_config.yaml + inference_config.yaml
     + logical_plan.json + backend_routes.json

MRT records
  -> BGP row mapping
  -> computed labels / fanout / derived values / transitions
  -> ASAPQuery workers and windowed accumulators
  -> maintained-state store

Submitted SQL
  -> state registration lookup
  -> exact time cover and state reads
  -> residual operations
  -> result, or exact-backend fallback
```

## 3. Ownership categories used below

| Label | Meaning |
|---|---|
| **Inherited** | Functionality exists in the baseline and is substantially unchanged. |
| **Extended** | An inherited ASAPQuery module now handles BGP or composed-query requirements. |
| **New generic** | Added for BGPiggy, but reusable by non-BGP SQL workloads. |
| **BGP-specific** | Encodes MRT or BGP field/path semantics and belongs behind a domain adapter. |
| **Experimental** | Useful prototype code that should not define the first stable package API. |

## 4. Shared planning and runtime types

These types are the contract between the planner and the streaming runtime.
They should be upstreamed before higher-level planner or ingestion changes.

### 4.1 `ComputedLabelConfig`

**File:** `asap-common/dependencies/rs/asap_types/src/computed_label.rs`

| Item | Description |
|---|---|
| Input | A raw source column plus an operator name, tokenizer/delimiter rules, token selection, optional regex filtering, and missing-value policy. |
| Output | A serializable description of a one-to-one or one-to-many derived label. |
| Consumer | Planner emits it; CSV/MRT row expansion executes it. |
| Side effects | None; it is configuration data. |
| Difference from ASAPQuery | **New generic.** Baseline labels are physical metadata fields and do not describe ingest-time transformations or fanout. |

The full serialized configuration, rather than only the output label name, is
used as the operator identity during per-row caching. This is correct for
semantic deduplication, although a canonical typed operator ID would be less
fragile than JSON text as a long-term API.

### 4.2 `DerivedValueConfig` and `DerivedValueKind`

**File:** `asap-common/dependencies/rs/asap_types/src/derived_value.rs`

| Item | Description |
|---|---|
| Input | An output metric name, source column, and kind: numeric value, `argMax`, or `argMin`. |
| Output | A description of an independent derived-value stream. |
| Consumer | Planner emits it; row expansion turns it into `DecodedSample` values. |
| Side effects | None. |
| Difference from ASAPQuery | **New generic.** Baseline `DecodedSample` carries one numeric value; this type lets one source row feed several value-oriented aggregates and carry a string payload for argument extrema. |

### 4.3 `StatefulTransitionConfig`

**File:** `asap-common/dependencies/rs/asap_types/src/stateful_transition.rs`

| Item | Description |
|---|---|
| Input | Source filter, output metric, partition columns, remembered column, previous/current aliases, transition predicate, output labels, gap unit/minimum, and ordered-summary flag. |
| Output | A serializable predecessor-dependent operator definition. |
| Consumer | Planner emits it; `StatefulTransitionOperator` executes it. |
| Side effects | None as a type; its runtime consumer maintains per-partition state. |
| Difference from ASAPQuery | **New generic.** Baseline aggregate updates are independent of earlier source rows. |

The current config stores a predicate as text. Before upstreaming, it should
carry a validated typed predicate so the planner and runtime cannot interpret
keyword case, aliases, or missing columns differently.

### 4.4 `WorkloadPlanMetadata`

**File:** `asap-common/dependencies/rs/asap_types/src/workload_plan.rs`

Key functions:

| Function | Input | Output / side effect | Difference from ASAPQuery |
|---|---|---|---|
| `add_derived_representation` | A `DerivedRepresentation` containing its semantic identity, operator, consumers, and persistence policy. | Deduplicates by semantic identity and merges consumers into the stored plan metadata. | **New generic.** Makes shared derivations explicit rather than implicit in query configs. |
| `add_maintained_representation` | A `MaintainedRepresentation` describing state type, grouping, filters, time organization, and consumers. | Deduplicates equivalent physical states and records all consumers. | **New generic.** Baseline deduplicates final configs but does not preserve a workload-level resource graph. |

`RepresentationKind`, `DurabilityPolicy`, `RecoveryPolicy`, and
`PersistencePolicy` make intended state behavior inspectable. The runtime does
not yet enforce every policy recorded here, so these fields are partly a plan
description rather than a complete execution contract.

### 4.5 Extended `StreamingConfig`, `AggregationConfig`, and query requirements

**Files:**

- `asap-common/dependencies/rs/asap_types/src/streaming_config.rs`
- `asap-common/dependencies/rs/asap_types/src/aggregation_config.rs`
- `asap-common/dependencies/rs/asap_types/src/query_config.rs`
- `asap-common/dependencies/rs/asap_types/src/enums.rs`

Key changes:

| API | Input | Output / behavior | Classification |
|---|---|---|---|
| `StreamingConfig::with_stateful_transitions` | Existing aggregation config plus transition definitions. | Produces a runtime config containing predecessor-dependent operators. | **Extended** |
| `StreamingConfig::with_extras` | Aggregations, computed labels, and derived values. | Produces a config for row derivation without transitions. | **Extended** |
| `StreamingConfig::with_all_extras` | Aggregations, transitions, computed labels, derived values, and plan metadata. | Produces the complete BGPiggy runtime configuration. | **Extended** |
| `AggregationConfig.offset_ms` | Per-state time offset. | Lets physical windows represent offset-aligned intervals. | **Extended** |
| Temporal-level metadata | A logical temporal group and physical level IDs/windows. | Allows the server to choose an exact multi-resolution cover. | **New generic** |
| `QueryRequirements.topk_labels` | Labels needed to reconstruct candidate keys. | Prevents frequency state without key recovery from being treated as top-k capable. | **Extended** |
| `Statistic::ArgMax` / `ArgMin` | SQL argument-extremum statistic. | Selects `MultipleArg` state. | **New generic** |
| `AggregationType::OrderedTransition` | Ordered endpoints and internal transition count. | Supports exact merging across adjacent time intervals. | **New generic** |

When shared state has several consumers, retention is now the maximum required
retention and read thresholds are combined. Baseline configs were effectively
owned by one query or an identical duplicate.

## 5. SQL recognition and semantic decomposition

### 5.1 Pattern rewrite module

**File:**
`asap-common/dependencies/rs/sql_utilities/src/ast_matching/pattern_rewrites.rs`

This is the largest semantic addition. It combines SQL AST inspection with
specialized expression recognizers. Every supported shape generally follows
the same three-function contract:

| Function family | Input | Output | Purpose |
|---|---|---|---|
| `looks_like_*` | Original SQL string. | Boolean. | Cheaply decides whether a specialized parser should run. |
| `parse_*` | Original SQL string. | A typed match object or an error/`None`. | Extracts source relation, filters, group keys, aggregates, time semantics, aliases, order, and limits required by that shape. |
| `build_*_surrogate` | Typed match object. | Simpler SQL representing one maintainable aggregate. | Reuses `SQLSingleQueryProcessor` instead of duplicating primitive aggregate planning. |
| `rewrite_*` | Typed match object and selected state identifiers. | Residual/binding description used to reconstruct the original query. | Connects maintained inputs to the original output. |

Supported match objects include:

- `LagTransitionMatch` and `LagGapMatch`;
- `TokenSelectMatch` and `TokenExplodeMatch`;
- `MoasMatch`;
- `SelectDistinctMatch` and `GroupArrayDistinctMatch`;
- `ComputedGroupByMatch` and `ComputedValueAggMatch`;
- `ArgAggMatch`;
- `GroupByHavingCountMatch` and `HiddenCountifHavingMatch`;
- `TwoStageHistogramMatch`;
- `MultiAggregateMatch`;
- `DerivedRatioMatch` and its ratio component types;
- `GrandTotalPctMatch`;
- `RunningTotalMatch`;
- `BucketedTopNMatch`;
- `CorrelatedInSubqueryMatch`; and
- `WeeklyMoasHistogramMatch`.

Additional public helpers recognize token selection/explosion, adjacent path
edges, exact-only expressions, unsupported features, top-level ordering and
limits, and safe filter placement.

**Difference from ASAPQuery:** **New generic plus BGP-specific recognition.**
Baseline `SQLPatternParser` handles a narrow single aggregate and rejects
multi-layer forms. This module exposes individual aggregates and residual
operations inside composed SQL. Token/path matchers encode BGP workload forms,
while ratios, multiple aggregates, histograms, running totals, and argument
extrema are reusable SQL features.

**Upstream concern:** the file is roughly 7,800 lines and mixes generic SQL
decomposition, BGP expression knowledge, and textual parsing. It should be
split into:

1. generic AST utilities;
2. generic aggregate/residual rules;
3. a BGP expression plugin; and
4. shape-specific tests.

### 5.2 Spatial filter compiler

**File:**
`asap-common/dependencies/rs/sql_utilities/src/ast_matching/spatial_filter.rs`

| Function | Input | Output / side effect | Difference from ASAPQuery |
|---|---|---|---|
| `compile_filter` | A normalized SQL predicate string. | `Option<Vec<SpatialPredicate>>`; `None` means the filter cannot be enforced by the ingest runtime. | **New generic.** Establishes a shared filter contract rather than ad-hoc planner-only matching. |
| `evaluate_filter` | Compiled predicates, row labels, and timestamp. | Boolean indicating whether the row belongs to the aggregate population. | **New generic.** Used during routing to preserve source population. |
| `evaluate_predicate` | One typed predicate plus row values/time. | Boolean. | **New generic.** Primitive used by `evaluate_filter`. |
| `literal_equality_lifts` | Filter expression. | Literal equality clauses that may become an outer grouping dimension. | **New generic.** Enables predicate sharing across queries. |
| `remove_matching_literal_domain_guard` | Filter and a recognized domain guard. | Filter with the redundant guard removed. | **New generic.** Supports canonical shared populations. |
| `is_filter_fully_enforceable` | Filter text. | Boolean safety check. | **New generic.** Unsafe filters should remain on the exact backend. |

The compiler supports equality/inequality, `IN`, ranges, timestamps, selected
string functions, token membership, length, hour/day, and emptiness checks.
It is not a complete ClickHouse expression evaluator.

**Upstream blocker:** comparisons currently infer numeric versus string
semantics from values. SQL column type must instead come from the schema;
otherwise numeric-looking strings can compare incorrectly.

## 6. Workload planner

### 6.1 `SQLController`

**File:** `asap-planner-rs/src/sql/controller.rs`

| Function | Input | Output / side effect | Difference from ASAPQuery |
|---|---|---|---|
| `new` | Parsed `SQLControllerConfig` and `SQLRuntimeOptions`. | In-memory controller. | Inherited entry point, **extended** options/output. |
| `from_file` | YAML path and runtime options. | Parsed controller or validation error. | Inherited pattern, **extended** schema. |
| `from_file_with_discovery` | YAML path, ClickHouse URL/database, options. | Controller whose table metadata is completed through ClickHouse discovery. | **New generic.** Reduces manual schema duplication. |
| `from_yaml` | YAML text and options. | Parsed controller. | Inherited pattern. |
| `generate` | Controller workload. | `PlannerOutput`. | **Extended** to emit logical bindings and backend routes as well as state configs. |
| `generate_to_dir` | Output directory. | Same `PlannerOutput`; writes generated artifacts. | **Extended** package-facing entry point. |

`PlannerOutput` now contains streaming YAML, inference YAML, typed logical-plan
JSON, backend-route JSON, punted queries, and resource counts. Baseline SQL
planning primarily produces streaming and inference YAML.

### 6.2 `generate_sql_plan`

**File:** `asap-planner-rs/src/sql/generator.rs`

**Input:** `SQLControllerConfig` plus `SQLRuntimeOptions` containing physical
planning, accuracy, temporal, and backend-routing choices.

**Output:** a `PlannerOutput` containing every runtime artifact and diagnostics.

**Side effects:** none unless called through `generate_to_dir`; the generator
itself builds serialized artifacts in memory.

**Processing performed:**

1. validate query groups, schemas, cadences, and duplicate IDs;
2. run specialized recognizers in an ordered sequence;
3. decompose each original query into primitive surrogate queries;
4. call `SQLSingleQueryProcessor` for each primitive;
5. create computed labels, derived values, and transition operators;
6. deduplicate canonical primitive configurations;
7. record original-query roles and residual operations;
8. route unsupported or unsafe queries to the exact backend;
9. plan temporal levels;
10. optionally run physical parameter tuning and workload-wide selection;
11. assign aggregation IDs; and
12. serialize streaming, inference, logical, and backend-route artifacts.

**Difference from ASAPQuery:** **Major extension.** Baseline generation maps a
single recognized aggregate to one physical state, deduplicates identical
configs, and emits two YAML files. It has no BGP derivation graph, composed
residual, explicit original-query binding, temporal hierarchy, or SQL
workload-wide candidate selection.

Important supporting functions:

| Function | Input | Output / behavior |
|---|---|---|
| `recurring_composite_needs_exact_backend` | A cadence diagnostic. | Rejects composed forms whose requested boundaries cannot be represented safely. |
| `correlated_membership_needs_exact_backend` | Inner SQL. | Detects membership forms that the maintained path cannot reconstruct. |
| `materialize_temporal_hierarchy` | Selected aggregation configs and temporal plan. | Duplicates a logical state into physical time levels and records their relationships. |
| `prune_unowned_registrations` | Generated state registrations and query bindings. | Removes states that no final query consumes. |
| `remove_explicit_backend_queries` | Generated maintained registrations and backend routes. | Prevents an explicitly punted query from also appearing locally executable. |
| `route_oversized_auto_exact_states` | Candidate states, estimates, and policy. | Sends automatically chosen exact states beyond a configured size limit to the backend. |

### 6.3 `SQLSingleQueryProcessor`

**File:** `asap-planner-rs/src/planner/sql.rs`

| Function | Input | Output / side effect | Difference from ASAPQuery |
|---|---|---|---|
| `new` | One normalized SQL query, table schema, repetition/window context, and planner options. | Processor retaining parsed query semantics. | Inherited class, substantially **extended**. |
| `is_exact_only` | Parsed query. | Boolean indicating sketches are disallowed. | **Extended** for exact distinct/member and residual requirements. |
| `has_unevaluable_where_subquery` | Parsed query. | Boolean indicating the ingest filter cannot evaluate the population safely. | **New generic** fallback guard. |
| `get_streaming_aggregation_configs` | Parsed query and supported statistic mapping. | One or more `IntermediateAggConfig` objects or an error. | **Extended** for conditional counts, raw-value cardinality, derived group/value fields, exact member state, argument extrema, stateful metrics, and composed-query arms. |

Baseline ASAPQuery uses this processor for one aggregate layer. BGPiggy often
builds surrogate queries and calls it several times for one original query.

### 6.4 Logical plan and validation

**File:** `asap-planner-rs/src/sql/logical_plan.rs`

Principal types:

- `SqlWorkloadLogicalPlan` and `LogicalQueryPlan`;
- `OriginalSqlQuery` and `OriginalQueryBinding`;
- `QueryRequirementPlan` and `StateInputBinding`;
- `DerivedObservationPlan`;
- `TypedResidualPlan`, `TypedPredicate`, and `ArithmeticKind`;
- `WindowPlan`, `RoleWindow`, and `ResidualPlan`;
- maintained representation and retention-policy records; and
- `PlanValidationSummary` and `SharingSummary`.

Key functions:

| Function | Input | Output | Purpose |
|---|---|---|---|
| `build_sql_workload_logical_plan` | Original queries, selected physical configs, derived operators, and bindings. | Serializable typed workload plan. | Makes the planner's semantic decisions inspectable and testable. |
| `validate_selected_workload_plan` | Logical plan and selected state registrations. | Validation summary with missing roles/keys and executable flags. | Detects structurally incomplete selected plans. |
| Original-query registration builder | Primitive state registrations and role metadata. | Map from original query ID to its selected inputs. | Connects decomposed primitives back to composed SQL. |

**Difference from ASAPQuery:** **New generic.** Baseline lacks a typed artifact
for composed query reconstruction.

**Critical limitation:** the runtime does not execute this artifact directly.
It parses the SQL again and builds a separate `SqlServingPlan`. Thus the plan
is currently a validation/inspection artifact, not the single source of truth.
Unifying these paths is the most important design cleanup before upstreaming.

### 6.5 Temporal planning

**File:** `asap-planner-rs/src/sql/temporal.rs`

| Function | Input | Output | Difference from ASAPQuery |
|---|---|---|---|
| `plan_hierarchical_windows` | One query contract: observation window, cadence, alignment, and allowed levels. | `HierarchicalWindowPlan` with valid physical durations. | **New generic.** Baseline chooses a single window config. |
| `plan_workload_hierarchy` | All query contracts. | `WorkloadWindowPlan` sharing compatible levels across queries. | **New generic.** |
| `explicit_population_durations_ms` | SQL text. | Explicit timestamp-range durations found in the population. | **New generic**, currently text-sensitive. |
| `select_effective_repetition` | Configured repetition and observed SQL intervals. | Effective cadence used by planning. | **Extended** cadence handling. |

### 6.6 Predicate sharing

**File:** `asap-planner-rs/src/sql/predicate_sharing.rs`

`lift_shared_literal_predicates` takes several aggregation configurations that
differ only in selected literal equality filters, converts the differing
literal into an outer grouping dimension, and returns rewritten configurations
plus residual guards for each consumer. For example, several per-collector
counts may share one state grouped by collector.

**Difference from ASAPQuery:** **New generic.** Baseline only shares identical
filters/configurations; it does not synthesize a common superset population.

### 6.7 Physical and workload-wide selection

**Files:**

- `asap-planner-rs/src/sql/greedy_physical.rs`
- `asap-planner-rs/src/sql/workload_optimizer.rs`
- `asap-planner-rs/src/optimizer/accuracy_model.rs`
- `asap-planner-rs/src/optimizer/resource_model.rs`
- `asap-planner-rs/src/optimizer/sharing_greedy.rs`

`optimize_sql_physical_plan` tunes parameters for already chosen state
families. `optimize_sql_workload` is the higher-level selector.

| `optimize_sql_workload` contract | Description |
|---|---|
| Input | Logical requirements, candidate `IntermediateAggConfig` states, derived dependencies, workload estimates, accuracy limits, cost weights, query serving frequencies, and planner mode. |
| Output | Selected physical state configs, requirement-to-state assignments, activated derivations, and a `CostBreakdown`. |
| Side effects | None; it is an offline selection step. |
| Difference from ASAPQuery | **New generic.** Baseline's default SQL path maps statistics deterministically. Its separate AQE optimizer chooses independently per atomic expression and explicitly lacks cross-AQE sharing. |

Important internal function groups:

| Function group | Role |
|---|---|
| `recover_requirements` | Reconstructs output/capability requirements from logical/query configs. |
| `build_candidates` | Enumerates exact/sketch alternatives and attaches derivation/state dependencies. |
| `feasible` | Rejects candidates that violate configured accuracy constraints. |
| `raw_state_bytes`, exact-state byte estimators | Estimate retained state size. |
| `one_execution_serving_work`, serving-input helpers | Estimate state merging and result extraction per execution. |
| `candidate_cost`, `physical_state_scalar` | Combine state, maintenance, derivation, and serving estimates. |
| `select_greedy_with_assignments` | Greedy shared-resource activation. |
| `select_optimal_with_assignments` | Mixed-integer selection with shared state/derivation variables. |
| `validate_assignment` | Checks that every requirement has a selected feasible implementation. |

**Upstream blockers:** candidate capability requirements must be explicit. A
cardinality-only HLL cannot serve a member-producing residual, for example.
Also, parameter selection must fail or choose exact state when no enumerated
sketch meets the requested bound; silently choosing the largest sketch is not
an accuracy guarantee.

## 7. BGP domain library

**File:** `bgp-enrichment/src/lib.rs`

This crate is the clearest BGP-specific boundary and should remain a separate
domain package rather than being embedded in generic ASAPQuery code.

| Function/type | Input | Output / state change | Difference from ASAPQuery |
|---|---|---|---|
| `origin_asn` | Space-separated AS path. | Last token, or `None` for an empty path. | **BGP-specific.** |
| `path_tokens` | AS path string. | Iterator over whitespace-separated tokens, preserving repeated prepends. | **BGP-specific.** |
| `path_edges` | AS path string. | Consecutive token pairs. | **BGP-specific.** |
| `path_length` | AS path string. | Token count. | **BGP-specific.** |
| `time_bucket` | Millisecond timestamp and nonzero bucket width. | Aligned bucket start, or `None` for invalid input. | **New generic**, currently located in BGP crate. |
| `RouteKey` | Vector of partition values. | Hashable route identity. | **BGP-specific wrapper.** |
| `PathChangeDetector::observe` | Route key and current path. | `true` if a remembered path exists and differs; updates remembered path. | **BGP-specific stateful helper.** |
| `InterArrivalGap::observe` | Route key and current timestamp. | Optional millisecond gap; updates remembered time. | **Generic stateful pattern with BGP naming.** |
| `gap_seconds` | Previous and current timestamp strings. | Optional elapsed seconds. | **New generic**, currently located in BGP crate. |

The runtime does not consistently delegate every configured operation to this
crate; transition semantics also live in `stateful_transition.rs`. Upstreaming
should make the crate the sole owner of BGP path semantics while keeping
generic predecessor/window utilities elsewhere.

The current token model is intentionally simple. It does not fully normalize
AS sets, confederation segments, malformed tokens, or every MRT attribute
variant. The package API must state these semantics rather than calling the
output a universally normalized AS path.

## 8. Ingestion and derivation runtime

### 8.1 Computed labels

**File:** `asap-query-engine/src/precompute_engine/computed_labels.rs`

| Function | Input | Output | Difference from ASAPQuery |
|---|---|---|---|
| `should_skip_on_missing` | `ComputedLabelConfig`. | Boolean missing-value policy. | **New generic.** |
| `compute_label_values` | Rule and raw source value. Time-derived labels receive the raw timestamp column as that value. | `Vec<String>` containing zero, one, or many derived values. | **New generic plus BGP operators.** Enables token select/explode, path edges/length, prefix/time/string transforms. |

Private helpers tokenize the configured input and parse timestamps. One output
means a stateless derived label; several outputs cause fanout; an empty output
may drop the corresponding sample depending on policy.

### 8.2 Row expansion

**File:** `asap-query-engine/src/precompute_engine/row_expansion.rs`

| Function/type | Input | Output / side effect | Difference from ASAPQuery |
|---|---|---|---|
| `operator_key` | Computed-label rule. | Stable-within-format JSON key used for cache lookup. | **New generic.** |
| `materialize` | `RowExpansionConfig`, raw row map, timestamp, event value. | `MaterializedRow` containing source columns and cached derived arrays. | **New generic.** |
| `persist_and_expand` | Expansion config, row, time/value, optional derived-event journal. | Expanded `DecodedSample` values; optionally appends the materialized row first. | **New generic.** |
| `expand_row_to_samples` | Expansion config and one row. | Zero or more independent samples. | **New generic.** |
| `expand_cached` | Same plus precomputed operator cache. | Same samples without recomputing cached derivations. | **New generic.** |
| `LabelSource` | Physical column or computed rule. | Declares sample labels and fanout. | **New generic.** |
| `DerivedValueSource` | Timestamp, numeric/string column, computed label, or argument payload. | Declares the numeric value and optional string payload of derived metrics. | **New generic.** |
| `RowExpansionConfig` | Main metric, label sources, derived-value streams. | Complete per-row expansion recipe. | **New generic.** |

The important design choice is that unrelated fanouts remain independent.
Exploding path ASNs and path edges must not create a Cartesian product that
multiplies counts. Baseline ASAPQuery assumes one already-decoded sample and
has no row-to-many-observation stage.

### 8.3 MRT file ingestion

**File:** `asap-query-engine/src/precompute_engine/mrt_ingest.rs`

| Function/type | Input | Output / side effect | Difference from ASAPQuery |
|---|---|---|---|
| `MrtFileIngestSource::new` | `MrtFileIngestConfig`. | One-file ingest source. | **BGP-specific.** |
| `build_row_expansion_config` | Metric name, computed-label map, derived-value configs. | `RowExpansionConfig` over the fixed MRT schema. | **BGP-specific adapter to a generic expansion API.** |
| `build_projected_row_expansion_config` | Same plus selected aggregation configs. | Expansion config retaining only columns required by the physical plan. | **BGP-specific optimization.** |
| `required_mrt_row_columns` | Expansion config and transition configs. | Set of physical MRT columns that must be decoded into each row. | **BGP-specific optimization.** |
| `build_row_from_elem` | `bgpkit_parser::BgpElem`, collector, source filename, required column set. | String-valued row map with operation, prefix, peer, path, attributes, collector, and source file. | **BGP-specific schema boundary.** |
| `ingest_one_mrt_file_blocking` | File config, routing context, expansion config. | Decodes and routes one file; creates transition operators for that call. | **BGP-specific.** |
| `ingest_one_mrt_file_blocking_with_ops` | Same plus caller-owned transition operators. | Decodes/routes one file while preserving predecessor state across calls. | **BGP-specific; preferred lifecycle.** |
| `IngestSource::run` for `MrtFileIngestSource` | Engine `IngestContext`. | Routes all decoded samples, flushes, and shuts down the batch source. | **BGP-specific implementation of inherited interface.** |

Environment-controlled prefix sampling and synthetic prefix expansion are
evaluation controls, not part of a clean production API. They should move to
an explicitly named benchmark transform or be removed from the packaged
ingest adapter.

### 8.4 Directory and paced MRT ingestion

**File:** `asap-query-engine/src/precompute_engine/mrt_directory_ingest.rs`

| Function/type | Input | Output / side effect |
|---|---|---|
| `MrtDirectoryIngestSource::new` | Watch-directory config. | Long-running source. |
| `discover_new_files` | Directory and seen-file set. | Sorted list of not-yet-seen MRT files. |
| `run` for directory source | `IngestContext`. | Polls forever, ingests new files, and updates in-memory seen state. |
| `MrtBatchDirectoryIngestSource::new` | Batch directory, concurrency, pacing, flush, barrier, and max-file options. | Finite replay source. |
| `wait_for_query_ack` | Ack directory, file index, timeout. | Blocks evaluation replay until a corresponding ack appears. |
| `run` for batch source | `IngestContext`. | Executes concurrent or paced replay, flushes, then shuts workers down. |
| `flush_mrt_file_boundary` | Router and file-derived event-time boundary. | Makes completed state query-visible at a stable file boundary. |

**Difference from ASAPQuery:** **BGP-specific source implementations** over the
inherited `IngestSource` abstraction.

**Upstream blocker:** live and paced paths currently recreate transition
operators per file, while one non-paced path preserves them. Any stateful route
change at an MRT boundary can be lost. Every mode must own one operator set for
the complete source lifetime. The seen-file set also needs a durable source
checkpoint for crash-safe operation.

### 8.5 Stateful transitions

**File:** `asap-query-engine/src/precompute_engine/stateful_transition.rs`

| Function | Input | Output / side effect | Difference from ASAPQuery |
|---|---|---|---|
| `StatefulTransitionOperator::new` | `StatefulTransitionConfig`. | Operator with an empty predecessor map. | **New generic runtime primitive.** |
| `process_row` | Physical/derived row map. | Optional `(series_key, numeric_value)` event; always updates remembered state when applicable. | **New generic primitive used for BGP changes and gaps.** |
| `compute_date_diff` | Unit and previous/current timestamp strings. | Numeric gap. | **New generic helper**, but current semantics are elapsed fractional units rather than ClickHouse boundary-counting `dateDiff`. |
| Predicate helpers | Previous/current aliases and row fields. | Boolean transition match. | **Experimental textual evaluator.** |

The state map is keyed by the configured partition columns; there is no
universal route identity. If collector, peer, or prefix is omitted, streams may
be combined by design. The planner must therefore preserve the SQL partition
contract exactly.

Before upstreaming, this module needs typed predicates, explicit window-frame
semantics, zero-event group handling, checkpointing, and consistent computed
columns across CSV and MRT ingestion.

### 8.6 Replay of retained derivations

**File:** `asap-query-engine/src/precompute_engine/derived_replay.rs`

| Function | Input | Output / side effect | Difference from ASAPQuery |
|---|---|---|---|
| `DerivedReplaySource::run` | Derived journal path, requested derivations, optional target aggregation IDs, and shutdown policy. | Reconstructs samples, routes them into current states, flushes; optionally shuts workers down. | **Experimental new generic capability.** |
| `replay_event_to_samples` | One journal event plus current computed/derived configs. | `DecodedSample` list or an error when required materialized derivations are absent. | **Experimental.** |
| `route_replay_samples` | Engine context, sample batch, optional target IDs. | Routes into all states or only newly added states. | **Extended routing.** |

This is sequential replay, not an indexed derived-data store. It is useful for
replanning but does not yet provide atomic source/state recovery.

## 9. Precompute engine and maintained state

### 9.1 `PrecomputeEngine` and handle

**File:** `asap-query-engine/src/precompute_engine/engine.rs`

| Function | Input | Output / side effect | Difference from ASAPQuery |
|---|---|---|---|
| `PrecomputeEngine::new` | Runtime config, aggregation configs, ingest source, output sink/store, and diagnostics settings. | Engine with workers/router/source wired. | Inherited constructor, **extended** configs and sources. |
| `run` | Owned engine. | Starts workers and ingest source; waits for completion/shutdown. | Inherited lifecycle, **extended** for BGP sources and dynamic config. |
| `diagnostics` | Engine. | Shared worker diagnostic counters. | **Extended** observability. |
| `handle` | Engine. | `PrecomputeEngineHandle` for online updates/backfill. | **New generic** control plane. |
| `PrecomputeEngineHandle::update_streaming_config` | New streaming config. | Broadcasts aggregation changes and returns newly activated IDs. | **New generic**, currently not atomic with all serving artifacts. |
| `backfill_from_derived_events` | Journal path, new derivations/config, selected target IDs. | Replays retained rows into newly introduced summaries. | **Experimental new generic** replanning support. |

Baseline workers are constructed once from a fixed plan. BGPiggy begins to
support workload evolution, but plan update, state activation, backfill, and
query registration are not yet one transactional operation.

### 9.2 Routing

**Files:**

- `asap-query-engine/src/precompute_engine/ingest_source.rs`
- `asap-query-engine/src/precompute_engine/series_router.rs`

Architecturally significant functions:

| Function | Input | Output / side effect | Change |
|---|---|---|---|
| `route_decoded_samples` | `IngestContext`, samples, arrival time. | Applies per-aggregation routing/filtering and sends grouped batches to workers. | **Extended** from generic sample routing. |
| `route_decoded_samples_to_aggregation_ids` | Same plus selected IDs. | Routes replay only into newly activated states. | **New generic.** |
| Filtered routing helper | Same plus compiled filters/config subset. | Preserves each state's source population. | **Extended.** |
| `SeriesRouter::route_group_batch` | Worker partition/group and prepared sample batch. | Sends `WorkerMessage` to the selected worker. | Inherited path, **extended** batch shape. |
| `broadcast_flush` | No boundary. | Tells all workers to finalize eligible state. | Inherited/extended. |
| `broadcast_flush_through` | Event-time boundary and optional acknowledgement. | Flushes through a known file/query boundary and waits when requested. | **New generic.** |
| `broadcast_update_agg_configs` | New aggregation config set. | Reconfigures workers. | **New generic.** |
| `broadcast_shutdown` | None. | Stops workers after outstanding work. | Inherited. |

### 9.3 Worker

**File:** `asap-query-engine/src/precompute_engine/worker.rs`

| Function | Input | Output / side effect | Change |
|---|---|---|---|
| `Worker::new` | Worker ID, aggregation configs, output sink, buffering/window settings, diagnostics. | Worker with group/window state. | Inherited, heavily **extended**. |
| `run` | Worker message stream. | Processes batches, config changes, flushes, and shutdown. | Inherited lifecycle. |
| `process_group_samples` | Grouped samples and target aggregation config. | Updates one or more window states. | **Extended** for keyed batches, string values, offsets, and new state types. |
| `process_samples_raw` | Raw decoded samples. | Parses keys/values and updates matching state. | Inherited/extended. |
| `resolve_sample_value` | Sample and aggregation config. | Numeric value used by the accumulator, including a stable numeric surrogate for strings in distinctness paths. | **Extended.** Must not hash strings for arbitrary numeric sums/quantiles. |
| `stable_string_hash_as_exact_f64` | String. | Deterministic exactly representable numeric hash surrogate. | **New generic helper.** Exact representation does not mean collision-free. |
| `extract_aggregated_key_from_series` | Series label string and config. | `KeyByLabelValues` for keyed state. | Inherited/extended. |
| `merge_panes_for_window` | Compatible partial states. | Merged accumulator for a query-visible window. | Inherited, **extended** for new types/levels. |

The baseline worker and window manager remain the core execution machinery.
BGPiggy should upstream changes here only when they are independent of MRT/BGP
semantics.

### 9.4 Accumulator factory

**File:** `asap-query-engine/src/precompute_engine/accumulator_factory.rs`

`create_accumulator_updater` maps an `AggregationConfig` to an updater. It is
the central physical dispatch point.

**Input:** aggregation type/subtype, sketch parameters, keyed/unkeyed labels,
and value semantics.

**Output:** boxed `AccumulatorUpdater` implementing update, finalize, and
serialization behavior for the chosen state.

**Difference from ASAPQuery:** the factory and most updaters are inherited.
BGPiggy extends dispatch for exact sets in the local engine, argument extrema,
ordered transitions, derived string/value streams, and keyed batch updates.

New updaters:

| Updater | Input per event | Maintained output |
|---|---|---|
| `MultipleArgAccumulatorUpdater` | Group key, numeric comparison key, string argument. | Per-key minimum/maximum argument winner. |
| `OrderedTransitionAccumulatorUpdater` | Partition key, timestamp/order, current state. | First/last endpoints plus internal transition count for mergeable intervals. |

## 10. New accumulator implementations

### 10.1 `MultipleArgAccumulator`

**File:**
`asap-query-engine/src/precompute_operators/multiple_arg_accumulator.rs`

| Function | Input | Output / state change |
|---|---|---|
| `new` | Subtype string selecting `argmin` or `argmax`. | Empty accumulator or validation error. |
| `new_argmax` / `new_argmin` | None. | Typed empty accumulator. |
| `update` | Group key, numeric comparison key, string argument value. | Replaces the winner when the comparison is better. |
| `deserialize_from_json` / `deserialize_from_bytes` | Serialized payload. | Reconstructed accumulator. |
| Merge trait implementation | Compatible accumulator. | Per-key winning arguments across intervals/workers. |

**Difference from ASAPQuery:** **New generic.** Baseline min/max state does not
retain the payload associated with the winning timestamp/value.

### 10.2 `OrderedTransitionAccumulator`

**File:**
`asap-query-engine/src/precompute_operators/ordered_transition_accumulator.rs`

| Function | Input | Output / state change |
|---|---|---|
| `from_events` | Per-key ordered endpoint vectors. | Summary retaining first state, last state, and internal changes. |
| `total_transitions` | Current accumulator. | Total transition count. |
| `deserialize_from_bytes` | Serialized bytes. | Reconstructed summary. |
| Merge implementation | Adjacent compatible summaries. | Sums internal transitions and adds a boundary transition when left-last differs from right-first. |

**Difference from ASAPQuery:** **New generic.** It makes ordered history
mergeable across adjacent intervals, which ordinary commutative counts cannot
do without boundary state.

## 11. Store and persistence

### 11.1 Extended `Store` trait

**File:** `asap-query-engine/src/stores/traits.rs`

Inherited core methods insert outputs, query ranges/exact intervals, report
earliest timestamps, and close the store. BGPiggy adds performance and cache
coherence methods:

| Function | Input | Output | Difference |
|---|---|---|---|
| `data_revision` | None. | Monotonic query-visible state revision, or zero if unsupported. | **New generic.** Prevents completed-result reuse after state changes. |
| `visit_single_pane` | Metric, aggregation ID, exact range, callback. | Optional visit statistics; callback receives borrowed group/state references. | **New generic performance path.** |
| `visit_multiple_sum_groups` | MultipleSum range and callback. | Scalar group values without cloning boxed accumulators. | **New generic performance path.** |
| `visit_multiple_sum_groups_filtered` | Same plus outer-group predicate. | Only selected physical groups are visited. | **New generic predicate-pushdown path.** |
| `visit_multiple_sum_pane_entries` | Range and callback. | Borrowed per-pane keyed values for caller-owned reduction. | **New generic performance path.** |
| `query_precomputed_output_filtered` | Normal range plus group predicate. | Owned result containing selected groups. | **New generic** with correctness-preserving default implementation. |

The simple-map stores override these methods and maintain revisions. These are
valuable for BGP's high-cardinality states but are not domain-specific.

### 11.2 Durable state journal

**File:** `asap-query-engine/src/stores/durable_journal.rs`

| Function | Input | Output / side effect |
|---|---|---|
| `open` | Persistence directory. | Opens/creates `precomputed-state.jsonl`. |
| `path` | Journal. | Filesystem path. |
| `append` | `PrecomputedOutput` metadata and serialized accumulator. | Appends and flushes one JSON record. |
| `read_records` | Journal. | Loads all JSON records into memory. |
| `replay_into` | Store and current streaming config. | Restores records whose numeric aggregation ID exists; returns recovered count. |

**Difference from ASAPQuery:** **Experimental new generic durability.**

**Upstream blocker:** numeric aggregation IDs are plan-local and reusable.
Recovery must validate a canonical semantic state fingerprint, format version,
and compatible parameters. The journal also needs compaction, truncated-tail
handling, bounded replay memory, and an explicit fsync/checkpoint policy.

### 11.3 Derived-event journal

**File:** `asap-query-engine/src/stores/derived_event_journal.rs`

| Function | Input | Output / side effect |
|---|---|---|
| `open` | Directory. | Opens/creates `derived-events.jsonl`. |
| `append` | `DerivedEvent` with semantic key, timestamp, and JSON fields. | Appends and flushes one event. |
| `flush_sync` | Journal. | Flushes userspace buffer and calls `sync_data`. |
| `read_events` | Journal. | Loads all events. |

**Difference from ASAPQuery:** **Experimental new generic retained-derivation
layer.** It supports later state construction without repeating MRT decoding,
but it is not yet a crash-consistent source checkpoint.

## 12. Query serving

### 12.1 SQL plan lowering and execution

**File:** `asap-query-engine/src/engines/simple_engine/sql.rs`

Principal types:

- `SqlPlanInput`: one selected maintained input and its semantic role;
- `SqlResidualOp`: operation applied after state reads;
- `SqlServingPlan`: runtime executable plan; and
- `SqlPostProcessing`: output projection/order/formatting metadata.

Key function groups:

| Function | Input | Output / side effect | Difference from ASAPQuery |
|---|---|---|---|
| `find_query_config_sql` | Submitted SQL and inference registrations. | Best matching `QueryConfig`. | Inherited matching, heavily **extended**. |
| `find_query_config_for_requirements` | Explicit statistic/group/filter/time requirements. | Compatible registration. | **Extended capability matching.** |
| `handle_query_sql` | SQL and requested time. | Query result or unsupported/error. | Inherited entry point, **extended** to composed plans. |
| `lower_sql_serving_plan` | Original SQL and generated registrations. | `SqlServingPlan` with inputs and residual operator. | **New generic plus BGP-specific recognition.** |
| `sql_plan_inputs` | Serving plan. | Concrete state IDs/time windows to read. | **New generic.** |
| `execute_sql_serving_plan` | Serving plan and state/store context. | Final rows/columns. | **New generic composed execution.** |

Specialized residual handlers reconstruct:

- multiple-origin/member queries;
- `SELECT DISTINCT` and group-unique-array outputs;
- exact/approximate cardinality and top-k;
- `argMin`/`argMax` payloads;
- averages and ratios from several primitive inputs;
- multi-aggregate rows;
- grand-total percentages;
- `HAVING`, hidden `countIf`, and two-stage histograms;
- bucketed top-N and running totals;
- correlated membership/subquery forms;
- weekly MOAS histograms; and
- bucketed conditional counts.

**Difference from ASAPQuery:** baseline serving reads one compatible aggregate
and performs limited finalization. BGPiggy joins several maintained inputs and
executes a residual plan.

**Primary design issue:** `lower_sql_serving_plan` repeats semantic recognition
already performed by the planner instead of executing `TypedResidualPlan` from
`logical_plan.json`. This creates two sources of truth. The package should
compile once in the planner and send a versioned executable plan to serving.

### 12.2 Temporal cover

**File:**
`asap-query-engine/src/engines/simple_engine/temporal_cover.rs`

| Function | Input | Output | Difference from ASAPQuery |
|---|---|---|---|
| `levels_for_group` | Aggregation references and logical temporal group. | Available `(aggregation_id, window_ms)` levels. | **New generic.** |
| `exact_temporal_cover` | Requested half-open range, available levels, segment limit. | Largest-first, aligned, non-overlapping `TemporalCoverSegment` list covering exactly the range. | **New generic.** |

The function rejects unaligned requests instead of widening them. All SQL
serving paths should use this exact behavior. Older range planning in
`simple_engine/mod.rs` can floor/ceil to state boundaries and should fall back
rather than include records outside the requested interval.

### 12.3 Extended simple engine

**File:** `asap-query-engine/src/engines/simple_engine/mod.rs`

The inherited simple engine still owns store lookup, accumulator merging,
query caching, backend fallback, and response formatting. BGPiggy extends it
with:

- multi-level temporal registrations and exact covers;
- outer-group predicate pushdown;
- borrowed state traversal for large keyed maps;
- data-revision-aware completed-result caching;
- dynamic inference/streaming config replacement; and
- composed SQL dispatch.

These extensions are generic and can be upstreamed independently of the BGP
adapter, but range alignment and update atomicity need correction first.

## 13. Configuration, startup, and fallback

### 13.1 Engine configuration

**File:** `asap-query-engine/src/engine_config.rs`

`check_config` validates compatible ingest/streaming-engine combinations,
timestamp requirements, positive ingestion intervals, and query-tracker
constraints.

`BackendConfig` is inherited in concept and now includes a ClickHouse SQL
backend appropriate for BGPiggy. `query_language` and
`forward_unsupported_queries` expose the selected backend behavior.

`IngestConfig` adds:

- `DerivedReplay`;
- `Mrt`;
- `MrtDirectory`; and
- `MrtBatchDirectory`.

The MRT variants carry computed labels, stateful transitions, derived values,
batch/poll/pacing controls, and evaluation barriers. For packaging, planner
artifacts should supply derivation definitions automatically; users should not
have to copy them manually into the engine config.

`StoreSettings` adds persistence directory and derived-event retention.
`PrecomputeSettings` adds BGP-relevant worker/buffer/lateness/flush controls.

### 13.2 `main`

**File:** `asap-query-engine/src/main.rs`

`main` performs the complete deployment wiring:

1. parse and validate engine configuration;
2. load inference and streaming artifacts;
3. create the chosen store and optional journals;
4. restore durable precomputed outputs;
5. construct the configured ingest source;
6. start the precompute engine;
7. start the query server and exact-backend adapter;
8. optionally start query tracking/replanning; and
9. coordinate diagnostics and shutdown.

**Difference from ASAPQuery:** inherited application entry point, substantially
**extended** for MRT sources, ClickHouse, persistence, BGP plan extras, and
dynamic plan application.

The file is now too responsible for a package entry point. Extract a
`BGPiggyRuntimeBuilder` (or generic `RuntimeBuilder`) that accepts typed configs
and returns handles; keep CLI/file/environment handling in a thin binary.

## 14. What should and should not be packaged

### 14.1 Stable package surface

The first package should expose only:

1. **Planner command/library**
   - input: schema, recurring SQL, cadence, accuracy/exactness policy;
   - output: one versioned plan bundle.
2. **BGP ingestion command/library**
   - input: MRT file/directory/stream plus plan bundle;
   - output: maintained state and observable ingest progress.
3. **Query gateway**
   - input: original SQL and query parameters/time range;
   - output: result plus metadata stating maintained versus fallback execution
     and exact versus approximate representation.
4. **Validation command**
   - input: workload, sample MRT data, exact ClickHouse connection;
   - output: per-query equivalence/error/fallback report.

### 14.2 Keep out of the stable API initially

- benchmark-only prefix sampling and synthetic expansion;
- query-ack files used to coordinate experiments;
- plotting and paper-result scripts;
- raw JSONL journal formats;
- unversioned logical-plan structures;
- direct construction of internal aggregation IDs; and
- shape-specific serving handlers as public APIs.

### 14.3 Minimum plan bundle

Instead of distributing four unrelated files, package a directory or archive
with a manifest:

```text
bgpiggy-plan/
  manifest.json          # format version, code version, schema fingerprint
  workload.sql.yaml      # original query IDs, SQL, cadence, policies
  logical_plan.json      # derivations, requirements, residuals, capabilities
  streaming_config.yaml  # selected physical state
  inference_config.yaml  # state registrations
  backend_routes.json    # exact fallback decisions
```

The manifest must include stable semantic IDs for derivations and states.
Numeric aggregation IDs are runtime addresses, not durable identities.

## 15. Recommended upstream change sequence

### PR 1: Shared types and exact semantic identities

- computed labels, derived values, transitions, temporal metadata;
- typed capability requirements;
- canonical derivation/state fingerprints; and
- serialization/version tests.

No BGP ingestion or composed serving yet.

### PR 2: Generic row expansion and new accumulators

- row expansion/fanout without Cartesian multiplication;
- derived numeric/string value streams;
- `MultipleArg` and `OrderedTransition` state;
- accumulator factory and serialization tests.

### PR 3: SQL decomposition and executable residual plan

- split generic recognizers from the BGP expression plugin;
- produce one typed residual plan;
- execute that plan in the runtime instead of parsing SQL twice;
- explicit unsupported/fallback behavior.

### PR 4: Workload and temporal planning

- candidate capabilities and accuracy contracts;
- shared-resource selection;
- predicate sharing;
- exact temporal cover; and
- frequency-weighted serving cost with calibration hooks.

### PR 5: BGP domain adapter and MRT ingestion

- `bgp-enrichment` crate;
- MRT-to-row schema mapping;
- projected decode and row expansion;
- file, batch, and watched-directory sources;
- persistent state across file boundaries.

### PR 6: Packaging, fallback, and validation

- versioned plan bundle;
- thin planner/ingest/query CLIs or one subcommand-based binary;
- container image and example deployment;
- ClickHouse fallback;
- end-to-end exact/approximate validation report.

Persistence/replanning should be a later PR unless the checkpoint model is
completed first.

## 16. Correctness and design issues to resolve before upstreaming

These are not stylistic cleanup items; each can change results or recovery
behavior.

1. **One semantic plan:** remove independent planner/runtime SQL lowering.
2. **Capability-safe selection:** member-producing residuals require enumerable
   state; cardinality-only sketches are insufficient.
3. **Exact time ranges:** never floor/ceil a SQL range and silently include
   additional records.
4. **Typed predicates:** preserve SQL string/numeric types and use one predicate
   evaluator for filters and transitions.
5. **Transition contract:** validate ordering/frame/default semantics, preserve
   zero-event groups, and keep predecessor state across files.
6. **Consistent materialized rows:** CSV and MRT must pass the same computed
   fields to transition operators.
7. **Stable recovery identity:** journal records must bind to canonical state
   identity and compatible parameters, not sequential aggregation ID.
8. **Atomic recovery:** source progress, predecessor state, open windows, and
   emitted summaries require one checkpoint boundary.
9. **Accuracy feasibility:** return infeasible or choose exact state when a
   sketch cannot meet the policy.
10. **BGP path semantics:** state clearly how AS sets, confederations, prepends,
    empty paths, withdrawals, and malformed tokens are handled.
11. **Atomic plan changes:** update streaming state, backfill, inference
    registrations, residual plans, and backend routes as one version.
12. **Commit hygiene:** important optimizer, logical-plan, replay, persistence,
    and BGP files are currently untracked and cannot be reviewed upstream as a
    reproducible change.

## 17. Summary: the clean upstream story

The clean description is not “BGPiggy replaces ASAPQuery.” It is:

> ASAPQuery supplies the maintained-state runtime, sketch implementations,
> windows, stores, and backend gateway. BGPiggy adds a BGP-aware compiler and
> ingestion adapter, then extends planning and serving so several BGP queries
> can share derived observations and compatible maintained state across a
> workload.

That division suggests a sustainable code structure:

```text
generic ASAPQuery core
  - typed logical requirements and residual plan
  - candidate capabilities and workload optimizer
  - row expansion, temporal cover, accumulators, stores

BGPiggy domain plugin
  - BGP schema and expression recognition
  - AS-path/prefix/route-change derivations
  - MRT ingest sources
  - BGP-specific validation fixtures

packaged application
  - plan bundle
  - ingest/query commands
  - ClickHouse fallback
  - correctness and operational reporting
```

This is the boundary to preserve while upstreaming: generic mechanisms should
improve ASAPQuery, while BGP semantics should remain a separately testable
adapter that can evolve with new MRT formats and operator workloads.
