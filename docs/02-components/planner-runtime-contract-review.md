# Planner-to-runtime contract review

This review follows one SQL query from the BGPiggy planner to the query server.
It is intentionally narrower than the complete function inventory in
`bgpiggy-upstream-function-review.md`. The purpose is to determine whether the
planner output is an executable contract that can be upstreamed and packaged.

## 1. Finding in one sentence

The planner and query engine do not currently share one executable query plan.
The planner emits a typed `logical_plan.json`, but the runtime loads only the
streaming and inference YAML files, reparses the original SQL, and constructs a
second runtime-only serving plan. `backend_routes.json` is likewise produced by
the planner but is not automatically loaded by the static query server.

This is the main reason the implementation still behaves like a list of
supported SQL shapes even though the paper describes a compositional plan.

## 2. Current end-to-end call path

### 2.1 Offline planning

```text
SQLController::generate / generate_to_dir
  -> generate_sql_plan
       -> ordered query-shape recognition
       -> build primitive surrogate SQL
       -> SQLSingleQueryProcessor::get_streaming_aggregation_configs
       -> deduplicate physical states
       -> optional temporal/workload optimization
       -> build_sql_workload_logical_plan
       -> validate_selected_workload_plan
       -> build_sql_streaming_yaml
       -> build_sql_inference_yaml
  -> write:
       streaming_config.yaml
       inference_config.yaml
       logical_plan.json
       backend_routes.json
```

### 2.2 Runtime startup

```text
main
  -> read_streaming_config(streaming_config.yaml)
  -> read_inference_config(inference_config.yaml)
  -> create store, ingestion engine, and query engine
```

There is no runtime read of `logical_plan.json`. There is also no engine config
field for either `logical_plan.json` or `backend_routes.json`.

### 2.3 Query execution

```text
HTTP request
  -> process_query_request
       -> optional force_fallback request parameter
       -> rewrite_recognized_pattern
       -> handle_query_sql
            -> lower_sql_serving_plan(original SQL)
            -> classify_sql_residual_op
            -> sql_plan_inputs
            -> execute_sql_serving_plan
                 -> generic state read or shape-specific handler
       -> exact backend if local execution returns unsupported
```

The query is therefore decomposed once by the planner and again by the
runtime. The two decompositions share some parsing helpers but do not share the
same typed plan object.

## 3. Planner functions and contracts

### 3.1 `SQLController::generate`

**File:** `asap-planner-rs/src/sql/controller.rs`

| Property | Current behavior |
|---|---|
| Input | Parsed workload configuration and `SQLRuntimeOptions`. |
| Output | `PlannerOutput` containing streaming/inference configs, typed logical plan, punted queries, and counts. |
| Side effects | None. |
| Upstream readiness | Ready as a library boundary after the output becomes one versioned bundle. |

### 3.2 `SQLController::generate_to_dir`

| Property | Current behavior |
|---|---|
| Input | Output directory. |
| Output | Same `PlannerOutput` returned to the caller. |
| Side effects | Independently writes four artifacts to the directory. |
| Risk | Nothing binds the four files to the same schema, code version, plan version, or semantic state identities. A user can accidentally combine files from different planner runs. |

The packaged API should write a manifest and use an atomic directory/version
switch rather than treating the files as independent configuration inputs.

### 3.3 `generate_sql_plan`

**File:** `asap-planner-rs/src/sql/generator.rs`

| Property | Current behavior |
|---|---|
| Input | `SQLControllerConfig` and `SQLRuntimeOptions`. |
| Output | `GeneratorOutput` with `punted_queries`, `streaming_yaml`, `inference_yaml`, `logical_plan_json`, and resource counts. |
| Main responsibility | Recognizes original SQL, creates primitive state requirements, chooses physical states, assigns IDs, validates local bindings, and serializes output. |
| Side effects | None. |

The function performs too many phases in one ordered body. For upstreaming it
should be split into pure compiler phases:

1. parse and normalize the workload;
2. lower each original query into a logical plan;
3. derive physical candidates;
4. select shared resources;
5. bind logical state inputs to selected physical state IDs;
6. validate executable plans; and
7. serialize one versioned bundle.

### 3.4 `build_sql_workload_logical_plan`

**File:** `asap-planner-rs/src/sql/logical_plan.rs`

| Property | Current behavior |
|---|---|
| Input | Selected/deduplicated state configs, registered surrogate queries, ID map, computed labels, transitions, derived values, original SQL, and optimizer metadata. |
| Output | `SqlWorkloadLogicalPlan`. |
| Main responsibility | Describes original-query bindings, derived observations, maintained representations, sharing, temporal diagnostics, and typed residuals. |

This is the closest object to the intended compositional query plan. However,
it is built *after* physical state selection from maps accumulated by the
shape-specific generator. It is partly reconstructing semantics from surrogate
SQL rather than being the compiler IR that drives physical planning.

For a compositional architecture, the direction should be reversed:

```text
original SQL -> typed logical plan -> candidates -> selected physical bindings
```

not:

```text
shape handlers -> physical configs -> reconstruct typed logical description
```

### 3.5 `lower_handler_descriptor`

**File:** `asap-planner-rs/src/sql/logical_plan.rs`

**Input:** one `OriginalSqlQuery`.

**Output:** a private `HandlerLoweringDescriptor` containing:

- a named handler family;
- semantic state roles;
- surrogate queries;
- join keys;
- result schema; and
- a `TypedResidualPlan`.

This function already contains the desired decomposition for many queries, but
it remains an ordered chain of whole-query recognizers. A new combination of
two individually supported residual operations can still require a new branch.

The typed residual variants are more compositional than the runtime variants:

- `ReadStates`;
- `Join`;
- `FilterHaving`;
- `Project`;
- `Sort`;
- `Limit`;
- `Pipeline`;
- `SemiJoin`;
- `Arithmetic`;
- `GroupedHaving`;
- `Rebucket`;
- `Cumulative`;
- `PartitionedTopN`; and
- `StatefulHistory`.

The next implementation should make these nodes the primary output of query
decomposition rather than metadata attached after shape-specific planning.

### 3.6 `validate_selected_workload_plan`

**Input:** logical plan, selected state configs, query registrations, and
aggregation ID map.

**Output:** `PlanValidationSummary` or a string error.

**What it validates:**

- every original query has state inputs;
- required semantic roles exist;
- registered surrogate queries resolve;
- referenced aggregation IDs exist;
- physical grouping/value keys are compatible; and
- dependencies are present.

**What it does not validate:**

- that the runtime has a handler for the typed residual;
- that runtime lowering will choose the same family;
- that runtime filter/time parsing matches planner parsing;
- that the selected state exposes every capability the residual needs; or
- that a backend route will actually be enforced by the server.

The `executable` flag therefore means structurally bound in the planner, not
proven executable by the deployed runtime.

## 4. Runtime functions and contracts

### 4.1 `handle_query_sql`

**File:** `asap-query-engine/src/engines/simple_engine/sql.rs`

| Property | Current behavior |
|---|---|
| Input | Original SQL string and evaluation timestamp. |
| Output | Optional `(output labels, QueryResult)`. `None` allows the gateway to fall back. |
| Processing | Tries a special partition-reuse optimization, lowers SQL again, and executes the runtime plan. |

This function has no original query ID, selected plan version, or planner
binding. It attempts to rediscover the correct maintained states from SQL and
inference registrations.

### 4.2 `lower_sql_serving_plan`

**Input:** raw SQL and evaluation time.

**Output:** private `SqlServingPlan` containing:

- `Vec<SqlPlanInput>`;
- one `SqlResidualOp` enum value;
- rewritten SQL; and
- an optional computed-group alias.

**Important behavior:** recognition order is semantic. Percentage-of-total and
ratio queries must be detected before generic multi-aggregate queries, for
example. This ordering is evidence that the runtime plan is still a dispatcher
over named query shapes rather than a general residual tree.

### 4.3 `classify_sql_residual_op`

**Input:** rewritten SQL and query time.

**Output:** one of:

- `Identity`;
- `SortLimitFilter`;
- `DistinctProject`;
- `ArgExtremum`;
- `Divide`;
- `ProjectJoin`;
- `PredicateFilter`;
- `CountIfFilter`;
- `RebucketHistogram`;
- `SemiJoin`;
- `OriginSetCardinality`;
- `PercentOfTotal`;
- `CumulativeSum`;
- `TopNPerBucket`; or
- `BucketedCountIf`.

This enum is not equivalent to `TypedResidualPlan`:

- it collapses a pipeline into one family label;
- it does not retain join keys, role names, typed predicates, projections, or
  role-specific windows;
- `Divide` covers both averages and derived ratios and must be distinguished
  again during execution;
- `RebucketHistogram` covers two different recognized forms;
- `ProjectJoin` delegates the complete multi-aggregate reconstruction to a
  handler; and
- there is no direct `StatefulHistory` runtime node.

The lost information is recovered by reparsing `rewritten_query` inside the
handler. This is the core duplication.

### 4.4 `sql_plan_inputs`

**Input:** SQL and one runtime residual-family enum.

**Output:** a vector of `SqlPlanInput::Summary { query }` values.

The input identity is still surrogate SQL text. If a specialized parse fails,
several branches fall back to using the complete query as a single summary
input. This is convenient for backward compatibility but weak as a compiled
contract: failure to decompose can become a later match failure rather than a
planning error.

The runtime should instead receive already-bound aggregation IDs and semantic
roles from the planner.

### 4.5 `execute_sql_serving_plan`

**Input:** runtime `SqlServingPlan`, original SQL, and time.

**Output:** optional query result.

**Processing:** dispatches one residual-family enum to either the generic state
read path or a dedicated handler such as ratio, MOAS, semijoin, histogram,
multi-aggregate, or running total.

Although the function is named as a plan executor, it is currently a handler
dispatcher. A compositional executor would recursively or sequentially execute
typed residual nodes without asking which original query family produced them.

## 5. Artifact production versus consumption

| Planner artifact | Produced | Loaded by static engine | Actual role today |
|---|---:|---:|---|
| `streaming_config.yaml` | Yes | Yes | Drives derivations, aggregation updates, windows, and physical state. |
| `inference_config.yaml` | Yes | Yes | Registers surrogate queries and aggregation references used in local matching. |
| `logical_plan.json` | Yes | **No** | Inspection and planner-side validation only. |
| `backend_routes.json` | Yes | **No** | External orchestration/evaluation can inspect it, but the server does not load it. |

This table is the most important packaging result of this review. The planner
currently produces more semantic information than the deployed server accepts.

## 6. Backend routing review

### 6.1 Planner side

`generate_sql_plan` appends `PuntedQuery` records when a query is unsupported,
unsafe, or intentionally placed on the exact backend. `generate_to_dir` writes
those records to `backend_routes.json`.

### 6.2 Server side

`process_query_request` accepts a boolean `force_fallback`. The GET handler sets
it only from a client request parameter named `force_fallback` with values such
as `1`, `true`, or `yes`.

There is no startup load of `backend_routes.json`, and `EngineConfig` has no
backend-routes path. Consequently, a packaged static deployment must either:

- rely on local execution returning `None` naturally; or
- have an external client read the route file and add `force_fallback`.

That is not the planner-enforced routing described by the architecture.

### 6.3 Dynamic planner path

`PlannerResult` includes `punted_queries`, but the applier in `main.rs` updates
streaming and inference configs without installing the punted-query set in the
HTTP gateway. The comment in `main.rs` also acknowledges that config updates
are not atomic.

## 7. Review findings

### P0: The typed logical plan is not executable runtime input

The most semantically complete planner artifact is unused by serving. Any
correctness argument that cites `TypedResidualPlan` must separately prove that
runtime SQL lowering and its handler produce the same semantics.

**Required change:** move an executable, deserializable query-plan type into a
shared crate and make the query engine execute it directly.

### P0: Planner-forced backend routes are not automatically enforced

The route file is disconnected from static startup, and dynamic punted queries
are discarded by the plan applier.

**Required change:** include fallback policy in the versioned executable query
plan and install it atomically with state registrations.

### P1: The runtime plan loses information and reparses SQL

Roles, joins, predicates, projections, ordering, limits, and time windows are
collapsed into a handler-family enum. Each handler then rediscovers the details
from SQL.

**Required change:** execute residual nodes such as join, filter, project, sort,
limit, arithmetic, rebucket, cumulative, and top-N as composable operators.

### P1: Query identity is textual rather than versioned and semantic

Runtime inputs are located using surrogate SQL strings. Whitespace,
normalization, aliases, or a changed rewrite can prevent a planned state from
being found even when the intended semantics are unchanged.

**Required change:** assign stable query/requirement IDs in the logical plan and
bind them directly to canonical state IDs/fingerprints.

### P1: Plan application is non-atomic

Workers, the query engine, store metadata, inference config, and streaming
config are updated in sequence. A query can observe mixed plan versions.

**Required change:** construct a complete immutable plan snapshot, finish
required state/backfill, then atomically swap one shared plan-version handle.

### P2: `generate_sql_plan` is an ordered monolith

Recognition, logical lowering, physical planning, ID assignment, backend
routing, validation, and serialization are interleaved. This makes a query
shape difficult to add without changing several distant parts of the function.

**Required change:** introduce phase-specific inputs/outputs and unit-test the
boundaries independently.

## 8. Target shared contract

A minimal runtime-executable plan could be:

```text
ExecutableWorkloadPlan
  format_version
  plan_id
  schema_fingerprint
  physical_state_fingerprints
  queries: Map<QueryId, ExecutableQueryPlan>

ExecutableQueryPlan
  query_id
  canonical_sql_fingerprint
  inputs: Vec<BoundStateInput>
  residual: ResidualNode
  result_schema
  fallback_policy
  exactness_policy

BoundStateInput
  semantic_role
  state_fingerprint
  aggregation_ids_by_temporal_level
  grouping_schema
  value_capabilities
  requested_window

ResidualNode
  Read(role)
  Join(keys, children)
  Filter(predicate, child)
  Project(columns, child)
  Sort(order, child)
  Limit(count, child)
  Arithmetic(expression, children)
  SemiJoin(keys, outer, inner)
  Rebucket(specification, child)
  Cumulative(order, child)
  PartitionedTopN(specification, child)
```

`StatefulHistory` should primarily describe ingest/state requirements. The
query-time residual should read the already selected state and apply only the
remaining output operations.

## 9. Migration sequence

1. Move `TypedResidualPlan`, typed predicates, input roles, and result schema to
   `asap_types`; derive both `Serialize` and `Deserialize`.
2. Add stable semantic fingerprints for original queries, requirements,
   derivations, and physical states.
3. Add one plan-bundle/manifest input to `EngineConfig`.
4. Load and validate the bundle before opening the query endpoint.
5. Index executable plans by query ID and canonical SQL fingerprint.
6. Bind state inputs to aggregation IDs at load time, not per request.
7. Implement generic residual nodes beginning with read, project, sort, limit,
   arithmetic, and joins.
8. Convert one existing handler family at a time and compare its output with
   the old handler and ClickHouse.
9. Install fallback routes from the same query plan.
10. Remove runtime shape recognition only after all supported families use the
    shared executor.
11. Apply new versions by preparing/backfilling first and swapping one immutable
    plan snapshot atomically.

This sequence permits incremental migration. It does not require replacing all
specialized handlers in one change.

## 10. Required tests for the upstream contract

### Planner/runtime round-trip

- serialize and deserialize every residual-node variant;
- load the generated plan into the engine;
- verify that all state IDs/fingerprints resolve;
- execute without reparsing original SQL; and
- compare with ClickHouse.

### Route enforcement

- a planner-punted query must never execute locally even if a compatible state
  happens to exist;
- a locally planned query must not fall back when its bound state is present;
- a missing or incompatible plan bundle must fail closed at startup; and
- dynamic plan replacement must update local/fallback routing atomically.

### Composition

- combine supported read, join, filter, project, sort, limit, and arithmetic
  nodes without adding a new whole-query handler;
- test two different operator orderings because SQL order changes semantics;
- test distinct member output versus cardinality-only state capabilities; and
- test role-specific windows in semijoins and ratios.

### Versioning

- reject a bundle from an unsupported format version;
- reject mismatched schema and physical-state fingerprints;
- reject a journal created for a different semantic state even when the numeric
  aggregation ID is the same; and
- ensure in-flight queries use either the old or new complete snapshot.

## 11. Upstream recommendation

Do not upstream the current `logical_plan.json` merely as additional planner
metadata. First define it as a shared, versioned, executable contract. The
smallest meaningful upstream change is:

1. shared serializable plan types;
2. engine loading and validation;
3. direct execution for simple read/project/sort/limit queries; and
4. planner-enforced backend routing.

Once that boundary exists, BGP-specific recognizers can produce the same plan
as generic SQL recognizers, and individual query families can be migrated to
compositional nodes without destabilizing the maintained-state runtime.
