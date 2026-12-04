# What BGPronto adds to ASAPQuery

This document explains BGPronto as a set of functional changes to ASAPQuery.
It is organized by what the system can do, rather than by repository
directory. File and function names are included so that each capability can
be traced to its implementation.

## Starting point: what ASAPQuery already provided

ASAPQuery already had the main machinery for maintaining summaries while data
arrives and answering later queries from those summaries. It could parse
supported query aggregates, choose an exact structure or an approximate
sketch, update that state during ingestion, store completed time intervals,
and merge stored state when a query arrived. It also supported forwarding a
query to an existing backend when local maintained state could not answer it.

BGPronto does not replace that machinery. It extends it in four broad ways. It
adds BGP data as an input, teaches the system how to derive useful BGP values,
recognizes a wider range of SQL analyses, and plans reusable work across a
complete recurring workload. The remaining sections describe those changes in
the order that data passes through the system.

## 1. Reading BGP MRT data directly

The first functional addition is direct MRT ingestion. ASAPQuery's existing
inputs were oriented toward metrics, JSON, CSV, and remote-write protocols.
BGPronto adds an input path for BGP announcements and withdrawals stored in
MRT files.

The main implementation is
`asap-query-engine/src/precompute_engine/mrt_ingest.rs`.
`MrtFileIngestSource::new` opens one finite MRT input, while
`build_row_expansion_config` prepares the derivations that should be applied
to every decoded update. A decoded announcement is converted into the same
internal row format used by the rest of the precompute engine. The row carries
fields such as timestamp, collector, peer ASN, prefix, operation, and AS path.
Once that conversion has happened, the existing ASAPQuery state machinery can
process the record.

For example, an MRT announcement might contain prefix
`193.0.14.0/24`, peer ASN `34549`, and AS path
`34549 25152 3356`. The MRT input code turns that binary record into a row that
later operators can filter, group, expand, and aggregate.

`asap-query-engine/src/precompute_engine/mrt_directory_ingest.rs` extends this
from one file to a directory. Its directory source can process an existing
batch of historical files or watch for periodically arriving files. The batch
mode supports bounded concurrency, controlled replay speed, per-file flushes,
and an acknowledgement barrier used by the experiments. The important
functional change is simple: BGPronto can continuously feed real BGP update
archives into ASAPQuery instead of requiring the data to be converted by an
external system first.

The corresponding configuration lives in
`asap-query-engine/src/engine_config.rs`. `IngestConfig` adds `Mrt`,
`MrtDirectory`, and `MrtBatchDirectory` variants, and `check_config` verifies
that these sources are paired with the precompute engine.

## 2. Deriving reusable BGP values once during ingestion

Raw MRT records do not directly contain every value used in BGP analysis. For
example, the origin ASN is normally the final ASN in the AS path. A query that
groups by origin would otherwise parse that path every time it runs. BGPronto
adds reusable ingest-time derivations so the work is performed once as the
record arrives.

The BGP-specific operations are collected in
`bgp-enrichment/src/lib.rs`. `origin_asn` returns the final normalized AS-path
token, `path_length` counts the path tokens, `path_tokens` returns every ASN
in the path, and `path_edges` returns consecutive ASN pairs. `time_bucket`
aligns an event to a requested time boundary. These functions are deliberately
small. They describe BGP semantics, while the generic runtime controls when
and how often they are executed.

For the path `34549 25152 3356`, these functions produce:

```text
origin_asn  = 3356
path_length = 3
path_tokens = [34549, 25152, 3356]
path_edges  = [(34549, 25152), (25152, 3356)]
```

The generic description of an ingest-time field is in
`asap_types/src/computed_label.rs`. `ComputedLabelConfig` says which source
field to read and which tokenization, selection, filtering, or conversion to
apply. The runtime implementation is
`asap-query-engine/src/precompute_engine/computed_labels.rs`. This separation
matters for upstreaming: extracting an origin ASN is BGP-specific, but the
ability to compute and attach a new field during ingestion is useful outside
BGP.

`asap_types/src/derived_value.rs` and
`asap-query-engine/src/precompute_engine/derived_value.rs` provide the same
idea for values consumed by an aggregate. They are used when a query
aggregates a computed number or needs the payload associated with an
`argMin` or `argMax`, rather than simply aggregating a raw numeric column.

## 3. Expanding one BGP update into several observations

Some BGP queries cannot be represented by adding one field to one input row.
A query about every ASN in an AS path needs one observation per path token. A
query about AS adjacencies needs one observation per consecutive pair. This is
a one-to-many transformation, commonly called fanout.

The main runtime file is
`asap-query-engine/src/precompute_engine/row_expansion.rs`. Its expansion
logic takes one decoded row and emits the derived rows needed by the selected
plan while retaining fields required for filtering and grouping. For example,
the path `34549 25152 3356` becomes three rows for an AS-occurrence query or
two rows for an AS-edge query. Those rows can then update ordinary grouped
counts.

This is a substantial addition to ASAPQuery's data model. Without row
expansion, supporting a new path query would require a custom end-to-end
handler. With row expansion, the BGP-specific part stops after producing the
AS or edge; existing count, distinct, and top-k state can process the result.

## 4. Supporting computations that depend on the previous BGP update

Other BGP questions depend on history. Determining whether a path changed
requires comparing the current path with the previous path for the same
collector, peer, and prefix. Computing an inter-arrival gap requires the
previous timestamp. Independent row processing cannot answer either question.

`asap_types/src/stateful_transition.rs` describes these operations, and
`asap-query-engine/src/precompute_engine/stateful_transition.rs` executes
them. The BGP helper `RouteKey` identifies one route stream.
`PathChangeDetector::observe` remembers the previous AS path for that key and
reports a change when the next path differs. `InterArrivalGap::observe`
remembers the previous timestamp and returns the elapsed time when the next
update arrives.

For example, suppose the same collector-peer-prefix stream contains:

```text
12:00  path 64500 64501 64502
12:03  path 64500 64501 64502
12:07  path 64500 64503 64502
```

The first event establishes state. The second is not a path change and has a
three-minute gap. The third is a path change and has a four-minute gap.
BGPronto emits those derived facts, after which ordinary aggregates can count
changes or summarize gaps.

`asap-query-engine/src/precompute_operators/ordered_transition_accumulator.rs`
preserves enough boundary information to combine transition summaries across
stored time intervals. This is necessary because a change may occur between
the final path in one interval and the first path in the next interval.

## 5. Describing what an SQL query actually needs

ASAPQuery originally handled a narrower set of aggregate patterns. BGPronto
adds descriptions for queries that need derived fields, member output,
top-k candidates, multiple aggregates, residual arithmetic, and stateful
history.

The shared description is extended in
`asap_types/src/query_requirements.rs`. `QueryRequirements` records the
source population, filters, grouping keys, requested statistic, output form,
and accuracy requirement. It distinguishes queries that merely need a
distinct count from queries that need the actual distinct members. It also
records which label supplies the candidates for a top-k result.

Consider these two queries:

```sql
SELECT prefix, uniqExact(origin_asn)
FROM announcements GROUP BY prefix;

SELECT prefix, groupUniqArray(origin_asn)
FROM announcements GROUP BY prefix;
```

The first needs a cardinality. The second needs the origin ASNs themselves.
They can share one exact set, but the second cannot use HyperLogLog because
HyperLogLog forgets the members. `QueryRequirements` preserves this
difference before the planner chooses a representation.

`asap_types/src/capability_matching.rs` implements the corresponding safety
checks. `compatible_agg_types` checks whether a state type supports the
requested statistic. `required_sub_type` distinguishes count, sum, minimum,
maximum, `argMin`, and `argMax`. `labels_compatible` verifies that grouping
and output labels agree. `spatial_filter_compatible` verifies that the stored
summary and query describe the same selected records. Finally,
`find_compatible_aggregation` searches the registered state for a complete
compatible answer. These checks prevent the planner from selecting a compact
but insufficient summary.

## 6. Decomposing composed SQL instead of treating the whole query as one unit

The largest query-recognition addition is
`asap-common/dependencies/rs/sql_utilities/src/ast_matching/pattern_rewrites.rs`.
This file recognizes the composed SQL forms used in the evaluated BGP
workloads. Its `parse_*` functions extract a query's source, filters,
grouping, aggregates, time range, ordering, and limits. Its
`build_*_surrogate` functions create simpler aggregate queries that the
existing planner can handle. Its `rewrite_*` functions describe how to
reconstruct the final answer from those aggregate results.

For example, the expression
`count() / uniqExact(prefix)` contains two independently maintainable
aggregates followed by division. BGPronto creates one count requirement and
one distinct-prefix requirement. Division remains a query-time operation.
Similarly, a nested query can materialize its inner aggregate and keep an
outer average, filter, ordering, or limit as residual work.

The same file contains specialized recognition for origin extraction, path
token and edge expansion, multi-origin analysis, path transitions,
inter-arrival gaps, member-producing distinct queries, computed group keys,
argument extrema, multiple aggregates, histograms, running totals, bucketed
top-N results, and selected correlated subqueries.

This file proves that the workload can be decomposed, but its size is also a
design limitation. It is a large library of named SQL shapes rather than a
general compositional SQL planner. It should supply tests and requirements for
an upstream design, not be copied into current ASAPQuery as one 7,818-line
module.

Non-time filters are parsed in
`asap-common/dependencies/rs/sql_utilities/src/ast_matching/spatial_filter.rs`.
`parse_spatial_predicate` creates a predicate, `compile_filter` prepares it
for repeated ingest checks, and `evaluate_filter` tests a decoded row. Despite
the name, a spatial filter here is simply a data-population filter such as
`operation = 'A'`, `collector = 'rrc00'`, or `peer_asn = 64500`.

## 7. Building a logical workload plan

The central planning entry point is
`asap-planner-rs/src/sql/generator.rs`. `generate_sql_plan` processes the
configured SQL workload. It recognizes supported query families, builds their
atomic requirements, creates possible physical states, records temporal
levels, selects resources, removes unused registrations, validates the
result, and routes unsupported queries to the exact backend.

The explicit logical representation is in
`asap-planner-rs/src/sql/logical_plan.rs`.
`build_sql_workload_logical_plan` records, for every query, the required BGP
derivations, maintained statistics, and residual operations.
`TypedResidualPlan` represents remaining work such as joins, filters,
division, sorting, limits, rebucketing, cumulative output, and stateful
history. `validate_selected_workload_plan` checks that the physical states
selected later are sufficient to execute those bindings.

For a query that ranks origins by announcements per distinct prefix, the
logical plan can be read as:

```text
Derive: origin ASN
Maintain: announcement count grouped by origin
Maintain: exact or approximate distinct-prefix count grouped by origin
At query time: divide the two values, sort, and take the requested limit
```

The logical-plan file is therefore more important than a list of supported
SQL shapes. It provides the representation needed for a future compositional
planner, even though the current runtime still reparses some SQL and uses
specialized handlers.

## 8. Selecting and sharing work across the complete workload

BGPronto's planner does not choose one independent state for each query. It
tries to share compatible derivations and summaries across the recurring
workload.

The main implementation is
`asap-planner-rs/src/sql/workload_optimizer.rs`.
`optimize_sql_workload` receives logical requirements and candidate
implementations, rejects candidates that violate capability or accuracy
constraints, and selects shared derivations and maintained states. A resource
is charged once even when several queries use it.

For example, one query may request the number of origins per prefix while a
second requests the origin members. Maintaining two independent summaries
would duplicate work. One exact origin set grouped by prefix can serve both:
the first query reads its size, and the second reads its members. Both also
reuse the same origin-AS extraction.

`asap-planner-rs/src/sql/predicate_sharing.rs` adds another sharing rule.
`lift_shared_literal_predicates` can replace several compatible states such as
`peer_asn = 64500` and `peer_asn = 64501` with one state grouped by
`peer_asn`, when doing so preserves semantics and is cheaper. This is useful
when dashboard panels repeat the same aggregate for several peers or
collectors.

The prototype cost and feasibility models are in
`asap-planner-rs/src/optimizer/accuracy_model.rs` and
`resource_model.rs`. `estimate_accuracy` checks approximate error,
`estimate_instance_bytes` estimates retained state, and
`estimate_update_operations` estimates ingest work. The prototype
`sharing_greedy_assign` provides a greedy sharing heuristic. Current upstream
ASAPQuery now has a newer `rqe-optimizer` that overlaps these responsibilities,
so these files should inform an upstream port rather than be copied directly.

## 9. Maintaining several time resolutions for the same statistic

ASAPQuery already stored mergeable state over time. BGPronto extends the plan
so the same logical statistic can have several stored interval sizes. This is
called a temporal hierarchy.

The planner code is in `asap-planner-rs/src/sql/temporal.rs`.
`plan_hierarchical_windows` chooses aligned interval sizes for one query, while
`plan_workload_hierarchy` looks for interval sizes that can be shared across
the workload. `explicit_population_durations_ms` reads requested window
lengths, and `select_effective_repetition` accounts for how frequently a query
runs.

Suppose a six-hour query advances every five minutes. If only five-minute
state exists, each execution must merge 72 summaries. A hierarchy can store
coarser summaries for the interior of the range and use fine summaries at the
moving boundaries. The query still covers the exact requested interval but
merges fewer objects.

The common metadata is stored in
`asap_types/src/aggregation_config.rs` and
`aggregation_reference.rs`. `temporal_group` says that several physical
states represent the same logical statistic, `temporal_level_ms` records an
interval size, and `offset_ms` preserves shifted alignment.

At query time,
`asap-query-engine/src/engines/simple_engine/temporal_cover.rs` performs the
inverse operation. `levels_for_group` finds the stored levels and
`exact_temporal_cover` selects adjacent states whose intervals exactly cover
the requested range. It can use fine state near the edges and coarse state in
the middle, but it never silently includes data outside the query window.

## 10. Adding the exact state needed by more BGP queries

BGPronto adds exact accumulator types that were missing from the original
runtime.

`asap-query-engine/src/precompute_operators/multiple_arg_accumulator.rs`
supports grouped `argMin` and `argMax`. These queries do not merely ask for a
minimum timestamp; they ask for the value associated with that timestamp. For
example, a query may request the first observed AS path and the time at which
it appeared. The accumulator must retain both the comparison value and its
payload.

`ordered_transition_accumulator.rs` supports transition histories and retains
the first and last values of each stored interval. This allows the engine to
recover a transition that crosses an interval boundary.

Existing exact and approximate accumulators are also extended.
`set_aggregator_accumulator.rs` gains borrowed member iteration so a query can
read a large exact set without cloning it. `multiple_sum_accumulator.rs`
supports weighted grouped batches. The CMS-with-heap accumulator gains
multi-interval merge functions for top-k queries. The delta-set and common
state traits report estimated memory so the planner and diagnostics can reason
about state size.

`asap-query-engine/src/precompute_engine/accumulator_factory.rs` connects
these types to configuration. It constructs the selected accumulator and
routes numeric, keyed, string-distinct, and argument-payload updates to the
correct interface.

## 11. Routing derived observations into the selected state

The main ingest routing logic is
`asap-query-engine/src/precompute_engine/ingest_source.rs`.
It compiles filters, indexes state by input stream, extracts grouping keys,
and sends each decoded or derived observation only to matching aggregation
IDs. `route_decoded_samples_to_aggregation_ids` also supports targeted replay
when a newly added state is being backfilled.

This is where the planner's decisions become real ingest work. If the selected
plan contains an origin set grouped by prefix and an AS-edge count grouped by
edge, one announcement first produces the origin and edge observations. The
router sends the origin row to the set and the edge rows to the grouped count.
It does not update unrelated summaries.

`precompute_engine/worker.rs` performs the final updates.
`resolve_sample_value` decides whether an observation contributes a numeric
value, an exact unit count, or a stable hash for string distinctness.
`apply_prepared_sample` updates the selected accumulator. Watermark and flush
logic ensures a time interval is not exposed as complete until every worker
has processed input through its boundary.

## 12. Reconstructing complete SQL answers from maintained state

Maintaining an atomic aggregate is only useful if the system can reconstruct
the result shape expected by the original SQL query. BGPronto substantially
extends this serving path in
`asap-query-engine/src/engines/simple_engine/sql.rs`.

`lower_sql_serving_plan` maps submitted SQL to its registered state inputs and
residual work. `execute_sql_serving_plan` reads and combines those states, then
applies the residual. `rewrite_recognized_pattern` normalizes specialized SQL
forms. The handlers cover distinct member output, multi-origin analysis,
top-k, argument extrema, ratios, multiple aggregates, histograms, cumulative
series, correlated subqueries, and stateful-history results.

For the earlier `count() / uniqExact(prefix)` example, the serving engine
reads the maintained count and distinct-prefix state for the same origin and
time range, joins the grouped results, performs the division, sorts the
scores, and applies the SQL limit. The expensive scans and group construction
were already performed incrementally; the final arithmetic remains at query
time.

The file also adds borrowed store reads and bounded collection. Borrowed reads
avoid copying large sets and maps. Bounded collectors apply `HAVING`, ordering,
and limits without materializing every possible row when only a small top-k
result is needed.

The HTTP entry point in
`asap-query-engine/src/drivers/query/servers/http.rs` enforces planner-selected
backend routes. A query explicitly routed to ClickHouse does not accidentally
use partial local state. `SingleFlight::run` in
`engines/simple_engine/mod.rs` coalesces concurrent identical state reads,
`SnapshotResultCache` reuses a result only while the store revision is
unchanged, and `QueryExecutionLimiter` bounds concurrent leader work.

## 13. Preserving state and supporting replay

The original paper evaluation primarily treated maintained state as
in-memory state. BGPronto's branch also contains an initial durability and
replay design.

`asap-query-engine/src/stores/durable_journal.rs` records completed maintained
state. `DurableJournal::append` writes a state update and `replay_into`
restores it into a store after restart.

`stores/derived_event_journal.rs` records normalized derived observations.
`DerivedEventJournal::append` writes an event and `read_events` reads it for
later replay. These derived events are larger than only storing final
summaries, but they permit a newly planned summary to be backfilled without
decoding all original MRT files again.

`PrecomputeEngineHandle::backfill_from_derived_events` in
`precompute_engine/engine.rs` performs that backfill. The separate
`DerivedReplay` ingest mode in `engine_config.rs` rebuilds state from a saved
derived stream.

This is meaningful groundwork, but it should not yet be described as a
complete production recovery system. The current package still documents its
normal maintained state as memory-only, and a robust design would additionally
need checkpoint versioning, corruption handling, exactly-once recovery rules,
and tests for partial failures.

## 14. Packaging the system for someone who does not know the repository

The code under `packaging/bgpronto` does not change query semantics. It makes
the existing system runnable by an external BGP user.

`run.sh` provides a small command interface. `plan_workload` invokes the
planner and checks its four output artifacts. `write_engine_config` creates
the runtime configuration. `start_engine` starts MRT ingestion and the query
server. `submit_query` sends one SQL file. `run_example` downloads a pinned
fixture, plans three example queries, ingests the file, executes the queries,
and compares the answers with known-correct output. The `Dockerfile` packages
the planner, engine, and wrapper into a repeatable environment.

This packaging is operationally useful, but it is not part of the BGPronto
research contribution. Its role is to hide repository complexity and keep an
operator's private queries and MRT files local.

## 15. Code that supports experiments rather than the product

`asap-query-engine/src/bin/dashboard_eval.rs` and
`experiment1_eval.rs` are experiment drivers. They instantiate paper
workloads, schedule queries, and record latency, CPU, and memory. They are
useful for reproducing results but should not become public ASAPQuery APIs.

The large set of experiment launchers, ClickHouse baseline schemas, plotting
scripts, and machine-specific configurations should remain outside both the
generic ASAPQuery library and the BGP extension. They measure the system; they
do not implement its reusable functionality.

## 16. The functional changes in one list

In functional terms, BGPronto adds the following capabilities to the older
ASAPQuery codebase:

1. It reads BGP MRT update files directly.
2. It derives origin ASNs, path lengths, AS members, AS edges, and time buckets
   during ingestion.
3. It expands one route update into several derived observations.
4. It computes path changes and inter-arrival gaps using previous-event state.
5. It describes BGP query requirements precisely enough to distinguish
   cardinality, members, frequency, top-k, argument extrema, and transitions.
6. It checks whether an exact state or approximate sketch can actually answer
   each requested output.
7. It decomposes several composed SQL forms into maintainable aggregates and
   query-time residual operations.
8. It builds a workload-level logical plan with explicit derivations, state,
   residuals, and backend routes.
9. It selects compatible derivations and summaries once for the complete
   workload so several queries can share them.
10. It can represent the same statistic at several time resolutions and find
    an exact cover for a requested interval.
11. It adds exact argument-extrema and ordered-transition state and improves
    the efficiency of sets, grouped sums, and top-k merges.
12. It reconstructs more complete SQL results from maintained state, including
    ratios, member lists, MOAS results, multi-aggregate outputs, and selected
    nested forms.
13. It includes early support for journaling, recovery, derived-event replay,
    and backfilling newly planned state.
14. It packages the planner and engine behind a small local command-line and
    Docker interface.

The most important architectural additions are the reusable derivation
pipeline, row expansion and stateful transitions, the explicit logical plan,
workload-wide sharing, exact temporal covers, and residual SQL execution. The
dependency changes, module exports, configuration serialization, benchmark
updates, and experiment drivers are necessary support code, but they are not
separate research contributions.

## 17. Important limits of the current implementation

The implementation still recognizes many named SQL shapes rather than
providing a general compositional SQL planner. Some planned residuals are
serialized for validation while the runtime reparses SQL and dispatches to
specialized handlers. Unsupported operations generally route the complete
query to ClickHouse rather than combining a maintained subplan with a backend
subplan. RIB snapshots, ROA data, distributed state, late-data correction, and
complete production recovery are not implemented as general capabilities.

These limits matter when deciding what to upstream. The reusable interfaces
and operators should be moved as small tested additions. The shape-specific
recognizers and whole-query handlers should be treated as working prototypes
and test cases for a cleaner compositional design.
