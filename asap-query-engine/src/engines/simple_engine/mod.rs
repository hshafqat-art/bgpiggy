mod elastic;
mod promql;
mod sql;
mod temporal_cover;
use temporal_cover::{exact_temporal_cover, TemporalCoverSegment, TemporalLevel};

use crate::data_model::{
    AggregationIdInfo, InferenceConfig, KeyByLabelValues, QueryConfig, QueryLanguage,
    StreamingConfig,
};
use crate::engines::query_result::{InstantVectorElement, QueryResult};
// use crate::stores::promsketch_store::{
//     self, is_usampling_function, metrics as ps_metrics, PromSketchStore,
// };
use crate::stores::{Store, TimestampedBucketsMap};
use std::collections::HashMap;
use std::hash::Hash;
use std::panic::{catch_unwind, resume_unwind, AssertUnwindSafe};
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Condvar, Mutex, OnceLock, RwLock};
use std::time::Instant;
use tracing::{debug, info, warn};

use crate::precompute_operators::AccumulatorError;
use crate::AggregateCore;

use asap_types::enums::WindowType;
use promql_utilities::ast_matching::{PromQLPattern, PromQLPatternBuilder};
use promql_utilities::data_model::KeyByLabelNames;
use promql_utilities::get_is_collapsable;
use promql_utilities::query_logics::enums::{
    AggregationOperator, AggregationType, PromQLFunction, Statistic,
};
use serde_json::Value;
use sql_utilities::ast_matching::spatial_filter::literal_equality_lifts;

// Type alias for merged outputs (single aggregate per key after merging)
type MergedOutputsMap = HashMap<Option<KeyByLabelValues>, Box<dyn AggregateCore>>;

/// Coordinates identical computations that overlap in time. The completed
/// value only lives for the duration of the in-flight operation: once the
/// leader publishes it and wakes the waiters, the entry is removed. Completed
/// reuse is handled separately by `SnapshotResultCache`, whose key includes
/// the store's monotonic data revision.
struct SingleFlight<K, V> {
    flights: Mutex<HashMap<K, Arc<Flight<V>>>>,
    leader_executions: AtomicU64,
    joined_requests: AtomicU64,
}

struct Flight<V> {
    state: Mutex<FlightState<V>>,
    ready: Condvar,
    waiters: AtomicU64,
}

enum FlightState<V> {
    Running,
    Complete(V),
    Aborted,
}

impl<K, V> SingleFlight<K, V>
where
    K: Eq + Hash + Clone,
    V: Clone,
{
    fn new() -> Self {
        Self {
            flights: Mutex::new(HashMap::new()),
            leader_executions: AtomicU64::new(0),
            joined_requests: AtomicU64::new(0),
        }
    }

    /// Returns `(value, joined_existing_flight)`.
    fn run<F>(&self, key: K, operation: F) -> (V, bool)
    where
        F: FnOnce() -> V,
    {
        let mut operation = Some(operation);
        loop {
            let (flight, is_leader) = {
                let mut flights = self.flights.lock().unwrap();
                if let Some(flight) = flights.get(&key) {
                    // Register under the map lock. The leader also takes this
                    // lock before detaching the flight, so it cannot observe
                    // zero waiters while a follower already holds the entry.
                    flight.waiters.fetch_add(1, Ordering::Relaxed);
                    (Arc::clone(flight), false)
                } else {
                    let flight = Arc::new(Flight {
                        state: Mutex::new(FlightState::Running),
                        ready: Condvar::new(),
                        waiters: AtomicU64::new(0),
                    });
                    flights.insert(key.clone(), Arc::clone(&flight));
                    (flight, true)
                }
            };

            if is_leader {
                self.leader_executions.fetch_add(1, Ordering::Relaxed);
                let attempt = catch_unwind(AssertUnwindSafe(operation.take().unwrap()));
                match attempt {
                    Ok(value) => {
                        let waiters = self.detach_flight(&key, &flight);
                        if waiters > 0 {
                            let mut state = flight.state.lock().unwrap();
                            *state = FlightState::Complete(value.clone());
                            flight.ready.notify_all();
                        }
                        return (value, false);
                    }
                    Err(payload) => {
                        let waiters = self.detach_flight(&key, &flight);
                        if waiters > 0 {
                            let mut state = flight.state.lock().unwrap();
                            *state = FlightState::Aborted;
                            flight.ready.notify_all();
                        }
                        resume_unwind(payload);
                    }
                }
            } else {
                self.joined_requests.fetch_add(1, Ordering::Relaxed);
                let mut state = flight.state.lock().unwrap();
                loop {
                    match &*state {
                        FlightState::Running => {
                            state = flight.ready.wait(state).unwrap();
                        }
                        FlightState::Complete(value) => return (value.clone(), true),
                        // The leader panicked. Retry as a potential leader
                        // rather than leaving this request blocked forever.
                        FlightState::Aborted => break,
                    }
                }
            }
        }
    }

    /// Remove this flight while excluding new followers, then report the
    /// exact number of followers that registered before completion.
    fn detach_flight(&self, key: &K, flight: &Arc<Flight<V>>) -> u64 {
        let mut flights = self.flights.lock().unwrap();
        if flights
            .get(key)
            .is_some_and(|registered| Arc::ptr_eq(registered, flight))
        {
            flights.remove(key);
        }
        flight.waiters.load(Ordering::Relaxed)
    }

    fn stats(&self) -> (u64, u64) {
        (
            self.leader_executions.load(Ordering::Relaxed),
            self.joined_requests.load(Ordering::Relaxed),
        )
    }
}

#[derive(Clone, Debug, Eq, Hash, PartialEq)]
struct InstantQueryFlightKey {
    query: String,
    time_bits: u64,
    data_revision: u64,
}

struct SnapshotResultCache {
    state: Mutex<SnapshotResultCacheState>,
    hits: AtomicU64,
    inserts: AtomicU64,
}

struct SnapshotResultCacheState {
    data_revision: u64,
    values: HashMap<InstantQueryFlightKey, (KeyByLabelNames, QueryResult)>,
}

/// Bounds distinct query computations without consuming permits for cache hits
/// or followers of an identical in-flight query. Query serving is CPU-bound;
/// allowing more leaders than available CPUs only increases contention and
/// tail latency. Followers continue to wait on `SingleFlight` and therefore do
/// not reduce the number of leaders that can make progress.
struct QueryExecutionLimiter {
    available: Mutex<usize>,
    ready: Condvar,
}

struct QueryExecutionPermit<'a> {
    limiter: &'a QueryExecutionLimiter,
}

impl QueryExecutionLimiter {
    fn new(limit: usize) -> Self {
        Self {
            available: Mutex::new(limit.max(1)),
            ready: Condvar::new(),
        }
    }

    fn acquire(&self) -> QueryExecutionPermit<'_> {
        let mut available = self.available.lock().unwrap();
        while *available == 0 {
            available = self.ready.wait(available).unwrap();
        }
        *available -= 1;
        QueryExecutionPermit { limiter: self }
    }
}

impl Drop for QueryExecutionPermit<'_> {
    fn drop(&mut self) {
        let mut available = self.limiter.available.lock().unwrap();
        *available += 1;
        self.limiter.ready.notify_one();
    }
}

impl SnapshotResultCache {
    fn new() -> Self {
        Self {
            state: Mutex::new(SnapshotResultCacheState {
                data_revision: 0,
                values: HashMap::new(),
            }),
            hits: AtomicU64::new(0),
            inserts: AtomicU64::new(0),
        }
    }

    fn get(&self, key: &InstantQueryFlightKey) -> Option<(KeyByLabelNames, QueryResult)> {
        let mut state = self.state.lock().unwrap();
        if key.data_revision < state.data_revision {
            return None;
        }
        if state.data_revision < key.data_revision {
            state.data_revision = key.data_revision;
            state.values.clear();
        }
        let value = state.values.get(key).cloned();
        if value.is_some() {
            self.hits.fetch_add(1, Ordering::Relaxed);
        }
        value
    }

    fn insert(&self, key: InstantQueryFlightKey, value: (KeyByLabelNames, QueryResult)) {
        let mut state = self.state.lock().unwrap();
        if key.data_revision < state.data_revision {
            return;
        }
        if state.data_revision < key.data_revision {
            state.data_revision = key.data_revision;
            state.values.clear();
        }
        state.values.insert(key, value);
        self.inserts.fetch_add(1, Ordering::Relaxed);
    }

    fn stats(&self) -> (u64, u64) {
        (
            self.hits.load(Ordering::Relaxed),
            self.inserts.load(Ordering::Relaxed),
        )
    }
}

/// Materialized keyed-accumulator rows carry both the store's physical group
/// key and the accumulator's internal key.  Keeping them in that order makes
/// the value vector parallel to `grouping_labels + aggregated_labels`.
fn combine_outer_and_inner_key(
    outer: &Option<KeyByLabelValues>,
    inner: &KeyByLabelValues,
) -> KeyByLabelValues {
    let mut labels = outer
        .as_ref()
        .map(|key| key.labels.clone())
        .unwrap_or_default();
    labels.extend(inner.labels.iter().cloned());
    KeyByLabelValues::new_with_labels(labels)
}

/// Literal predicates that target physical store-group columns. These can be
/// selected before accumulator merging because every pane under an outer key
/// has the same values for those columns.
fn physical_literal_equalities(spatial_filter: &str) -> Vec<(String, String)> {
    let mut predicates = literal_equality_lifts(spatial_filter)
        .into_iter()
        .map(|(column, expected, _)| (column, expected))
        .collect::<Vec<_>>();

    // A terminal AS-path regex is the SQL spelling of an origin-AS equality.
    // The planner materializes it as the computed `origin_as` dimension, so
    // recover that equality when serving a predicate-shared state.
    static TERMINAL_ORIGIN: OnceLock<regex::Regex> = OnceLock::new();
    let terminal_origin = TERMINAL_ORIGIN.get_or_init(|| {
        regex::Regex::new(r"(?i)match\s*\(\s*as_path\s*,\s*'\(\^\|\s\)([0-9]+)\$'\s*\)")
            .expect("terminal AS-path regex must compile")
    });
    if let Some(value) = terminal_origin
        .captures(spatial_filter)
        .and_then(|captures| captures.get(1))
    {
        if !predicates.iter().any(|(column, _)| column == "origin_as") {
            predicates.push(("origin_as".to_string(), value.as_str().to_string()));
        }
    }
    predicates
}

fn lifted_outer_group_constraints(
    spatial_filter: &str,
    physical_grouping: &KeyByLabelNames,
) -> Vec<(usize, String)> {
    physical_literal_equalities(spatial_filter)
        .into_iter()
        .filter_map(|(column, expected)| {
            physical_grouping
                .labels
                .iter()
                .position(|label| label == &column)
                .map(|index| (index, expected))
        })
        .collect()
}

fn outer_group_matches_constraints(
    key: &Option<KeyByLabelValues>,
    constraints: &[(usize, String)],
) -> bool {
    constraints.is_empty()
        || key.as_ref().is_some_and(|key| {
            constraints.iter().all(|(index, expected)| {
                key.labels
                    .get(*index)
                    .is_some_and(|actual| actual == expected)
            })
        })
}

/// Push a planner-lifted resource predicate below pane merging. The final
/// residual pass still projects the internal resource dimension away; this
/// only avoids cloning and merging unrelated resources' accumulators.
fn retain_matching_outer_groups(
    buckets: &mut TimestampedBucketsMap,
    spatial_filter: &str,
    physical_grouping: &KeyByLabelNames,
) {
    let constraints = lifted_outer_group_constraints(spatial_filter, physical_grouping);
    if constraints.is_empty() {
        return;
    }
    buckets.retain(|key, _| outer_group_matches_constraints(key, &constraints));
}

/// Applies literal predicates that the planner lifted into physical grouping
/// dimensions, then removes internal-only dimensions from the returned key.
///
/// This is deliberately limited to equality predicates parsed by the same
/// spatial-filter implementation used at ingest.  Other predicate shapes
/// continue to require an exactly filtered maintained state.
fn apply_lifted_literal_residual(
    results: HashMap<Option<KeyByLabelValues>, f64>,
    spatial_filter: &str,
    physical_grouping: &KeyByLabelNames,
    physical_aggregated: &KeyByLabelNames,
    query_output: &KeyByLabelNames,
) -> Result<HashMap<Option<KeyByLabelValues>, f64>, String> {
    let predicates = physical_literal_equalities(spatial_filter)
        .into_iter()
        .filter_map(|(column, expected)| {
            let grouping_position = physical_grouping
                .labels
                .iter()
                .position(|label| label == &column);
            let aggregated_position = physical_aggregated
                .labels
                .iter()
                .position(|label| label == &column)
                .map(|index| physical_grouping.labels.len() + index);
            let index = grouping_position.or(aggregated_position)?;
            // A lifted dimension that the logical query does not return is
            // internal and must be projected away after filtering.  If the
            // same label exists in both outer and inner keys, the outer copy
            // is internal while the aggregated copy remains semantic.
            let duplicate = grouping_position.is_some() && aggregated_position.is_some();
            let project = !query_output.labels.contains(&column) || duplicate;
            Some((index, column, expected, project))
        })
        .collect::<Vec<_>>();
    if predicates.is_empty() {
        return Ok(results);
    }

    let mut projected = HashMap::with_capacity(results.len());
    for (key, value) in results {
        let Some(mut key) = key else {
            return Err(
                "lifted resource predicate resolved to an unkeyed physical result".to_string(),
            );
        };
        let mut matches = true;
        for (index, column, expected, _) in &predicates {
            let actual = key.labels.get(*index).ok_or_else(|| {
                format!(
                    "lifted resource column {column} expected at physical key index {index}, but key had {} labels",
                    key.labels.len()
                )
            })?;
            if actual != expected {
                matches = false;
                break;
            }
        }
        if !matches {
            continue;
        }

        let mut remove = predicates
            .iter()
            .filter_map(|(index, _, _, should_project)| should_project.then_some(*index))
            .collect::<Vec<_>>();
        remove.sort_unstable();
        remove.dedup();
        for index in remove.into_iter().rev() {
            key.labels.remove(index);
        }
        if projected.insert(Some(key), value).is_some() {
            return Err(
                "lifted resource projection produced duplicate semantic result keys".to_string(),
            );
        }
    }
    Ok(projected)
}

/// Metadata extracted from a query, independent of query language
#[derive(Debug, Clone)]
pub struct QueryMetadata {
    /// Labels that will appear in the query output
    pub query_output_labels: KeyByLabelNames,
    /// The primary statistic to compute (sum, max, quantile, etc.)
    pub statistic_to_compute: Statistic,
    /// Additional parameters (e.g., "quantile" -> "0.95", "k" -> "10")
    pub query_kwargs: HashMap<String, String>,
}

/// Parameters for a single store query
#[derive(Debug, Clone)]
pub struct StoreQueryParams {
    pub metric: String,
    pub aggregation_id: u64,
    /// Milliseconds since epoch.
    pub start_timestamp: u64,
    /// Milliseconds since epoch.
    pub end_timestamp: u64,
    /// true for sliding windows (exact match), false for tumbling (range)
    pub is_exact_query: bool,
}

/// Complete plan for querying store (values + optional separate keys)
#[derive(Debug, Clone)]
pub struct StoreQueryPlan {
    pub values_query: StoreQueryParams,
    /// Some when key and value use different aggregations (DeltaSet/SetAggregator)
    pub keys_query: Option<StoreQueryParams>,
    pub values_temporal_cover: Option<Vec<TemporalCoverSegment>>,
    pub keys_temporal_cover: Option<Vec<TemporalCoverSegment>>,
}

/// Timestamps for query execution
#[derive(Debug, Clone)]
pub struct QueryTimestamps {
    /// Milliseconds since epoch.
    pub start_timestamp: u64,
    /// Milliseconds since epoch.
    pub end_timestamp: u64,
}

/// Complete execution context for a query
#[derive(Debug, Clone)]
pub struct QueryExecutionContext {
    pub metric: String,
    pub metadata: QueryMetadata,
    pub store_plan: StoreQueryPlan,
    pub agg_info: AggregationIdInfo,
    /// Whether to merge multiple precomputes (true for temporal queries)
    pub do_merge: bool,
    #[allow(dead_code)]
    pub spatial_filter: String,
    pub query_time: u64,
    /// Spatial grouping labels from the value aggregation config.
    /// These are the store GROUP BY columns.
    pub grouping_labels: KeyByLabelNames,
    /// Aggregated labels from the value aggregation config.
    /// These are labels that "key" an accumulator/sketch internally
    /// (e.g. endpoint within a MultipleIncrease accumulator).
    pub aggregated_labels: KeyByLabelNames,
}

/// Parameters for a range query
#[derive(Debug, Clone)]
pub struct RangeQueryParams {
    pub start: u64, // start timestamp in ms
    pub end: u64,   // end timestamp in ms
    pub step: u64,  // step in ms
}

/// Extended execution context for range queries
#[derive(Debug, Clone)]
pub struct RangeQueryExecutionContext {
    /// Base context (metric, metadata, store_plan, etc.)
    pub base: QueryExecutionContext,
    /// Range-specific parameters
    pub range_params: RangeQueryParams,
    /// Number of buckets per step (step / tumbling_window)
    pub buckets_per_step: usize,
    /// Number of buckets in lookback window
    pub lookback_bucket_count: usize,
    /// Tumbling window size in ms
    pub tumbling_window_ms: u64,
}

// /// Parsed components of a sketch query, extracted either via the PromQL AST
// /// parser (for standard functions) or via regex (for custom functions like
// /// `entropy_over_time` that the promql-parser crate doesn't recognize).
// struct SketchQueryComponents {
//     func_name: String,
//     metric: String,
//     range_seconds: u64,
//     /// Extra numeric argument (e.g. quantile value). 0.0 when unused.
//     args: f64,
// }

/// Simple query engine for processing PromQL-like queries against precomputed data
pub struct SimpleEngine {
    store: Arc<dyn Store>,
    // promsketch_store: Option<Arc<PromSketchStore>>,
    /// Updated at runtime via update_inference_config(). RwLock provides interior
    /// mutability since SimpleEngine is shared behind Arc<SimpleEngine>.
    inference_config: RwLock<InferenceConfig>,
    /// Updated at runtime via update_streaming_config(). Readers briefly lock to
    /// clone the Arc pointer, then use without holding the lock.
    streaming_config: RwLock<Arc<StreamingConfig>>,
    data_ingestion_interval_ms: u64,
    controller_patterns: Vec<PromQLPattern>,
    query_language: QueryLanguage,
    /// Deduplicates identical requests only while their computation is in
    /// progress. It never retains a result after the concurrent waiters have
    /// been released.
    instant_query_singleflight:
        SingleFlight<InstantQueryFlightKey, Option<(KeyByLabelNames, QueryResult)>>,
    /// Reuses completed identical requests only within one immutable store
    /// revision. Every successful ingest batch advances the revision and
    /// invalidates all prior results before they can be observed again.
    instant_query_snapshot_cache: SnapshotResultCache,
    /// Limits only unique, cache-miss computations. The process affinity is
    /// reflected by `available_parallelism`, so evaluation runs pinned to
    /// eight cores admit at most eight distinct query leaders at once.
    query_execution_limiter: QueryExecutionLimiter,
}

impl SimpleEngine {
    /// Read every physical pane selected by an exact temporal cover without
    /// merging it yet. Specialized SQL handlers can then apply their own
    /// bounded/key-aware reduction while preserving the logical time range.
    fn query_temporal_cover_buckets(
        &self,
        metric: &str,
        cover: &[TemporalCoverSegment],
        spatial_filter: &str,
        physical_grouping: &KeyByLabelNames,
    ) -> Result<TimestampedBucketsMap, String> {
        let constraints = lifted_outer_group_constraints(spatial_filter, physical_grouping);
        let mut combined = TimestampedBucketsMap::new();
        for segment in cover {
            let buckets = if constraints.is_empty() {
                self.store.query_precomputed_output(
                    metric,
                    segment.aggregation_id,
                    segment.start_ms,
                    segment.end_ms,
                )
            } else {
                let mut matches = |key: &Option<KeyByLabelValues>| {
                    key.as_ref().is_some_and(|key| {
                        constraints.iter().all(|(index, expected)| {
                            key.labels
                                .get(*index)
                                .is_some_and(|actual| actual == expected)
                        })
                    })
                };
                self.store.query_precomputed_output_filtered(
                    metric,
                    segment.aggregation_id,
                    segment.start_ms,
                    segment.end_ms,
                    &mut matches,
                )
            }
            .map_err(|error| error.to_string())?;
            for (key, mut timestamped) in buckets {
                combined.entry(key).or_default().append(&mut timestamped);
            }
        }
        Ok(combined)
    }

    pub fn new(
        store: Arc<dyn Store>,
        // promsketch_store: Option<Arc<PromSketchStore>>,
        inference_config: InferenceConfig,
        streaming_config: Arc<StreamingConfig>,
        data_ingestion_interval_ms: u64,
        query_language: QueryLanguage,
    ) -> Self {
        // Create temporal pattern blocks
        let mut temporal_pattern_blocks = HashMap::new();
        temporal_pattern_blocks.insert(
            "quantile".to_string(),
            PromQLPatternBuilder::function(
                vec![PromQLFunction::QuantileOverTime.as_str()],
                vec![
                    PromQLPatternBuilder::number(None, Some("quantile_param")),
                    PromQLPatternBuilder::matrix_selector(
                        PromQLPatternBuilder::metric(None, None, None, Some("metric")),
                        None,
                        Some("range_vector"),
                    ),
                ],
                Some("function"),
                Some("function_args"),
            ),
        );

        temporal_pattern_blocks.insert(
            "generic".to_string(),
            PromQLPatternBuilder::function(
                vec![
                    "sum_over_time",
                    "count_over_time",
                    "avg_over_time",
                    "min_over_time",
                    "max_over_time",
                    "increase",
                    "rate",
                    "entropy_over_time",
                    "distinct_over_time",
                    "l1_over_time",
                    "l2_over_time",
                    "stddev_over_time",
                    "stdvar_over_time",
                    "sum2_over_time",
                ],
                vec![PromQLPatternBuilder::matrix_selector(
                    PromQLPatternBuilder::metric(None, None, None, Some("metric")),
                    None,
                    Some("range_vector"),
                )],
                Some("function"),
                Some("function_args"),
            ),
        );

        // Create spatial pattern blocks
        let mut spatial_pattern_blocks = HashMap::new();
        let spatial_ops_all: Vec<&str> = [
            AggregationOperator::Sum,
            AggregationOperator::Count,
            AggregationOperator::Avg,
            AggregationOperator::Quantile,
            AggregationOperator::Min,
            AggregationOperator::Max,
            AggregationOperator::Topk,
        ]
        .map(AggregationOperator::as_str)
        .to_vec();
        spatial_pattern_blocks.insert(
            "generic".to_string(),
            PromQLPatternBuilder::aggregation(
                spatial_ops_all,
                PromQLPatternBuilder::metric(None, None, None, Some("metric")),
                None,
                None,
                None,
                Some("aggregation"),
            ),
        );

        // Helper functions (these would be closures or separate methods)
        fn temporal_pattern(
            pattern_type: &str,
            blocks: &HashMap<String, Option<HashMap<String, Value>>>,
        ) -> PromQLPattern {
            PromQLPattern::new(blocks[pattern_type].clone())
        }

        fn spatial_pattern(
            pattern_type: &str,
            blocks: &HashMap<String, Option<HashMap<String, Value>>>,
        ) -> PromQLPattern {
            PromQLPattern::new(blocks[pattern_type].clone())
        }

        // A spatial aggregation wrapping a temporal function only collapses into a
        // single equivalent statistic for specific (function, op) pairs (see
        // `get_is_collapsable`) — e.g. `sum(min_over_time(x[5m]))` cannot be served
        // by a single precomputed statistic the way `sum(sum_over_time(x[5m]))` can.
        // Building one narrow pattern per collapsable pair (rather than a broad
        // any-op-wrapping-any-function pattern) means a non-collapsable combination
        // never structurally matches at all, instead of matching and then silently
        // dropping the outer aggregation (see #508).
        let one_temporal_one_spatial_collapsable_patterns: Vec<PromQLPattern> = [
            PromQLFunction::Rate,
            PromQLFunction::Increase,
            PromQLFunction::SumOverTime,
            PromQLFunction::CountOverTime,
            PromQLFunction::AvgOverTime,
            PromQLFunction::MinOverTime,
            PromQLFunction::MaxOverTime,
            PromQLFunction::QuantileOverTime,
        ]
        .into_iter()
        .flat_map(|func| {
            [
                AggregationOperator::Sum,
                AggregationOperator::Count,
                AggregationOperator::Avg,
                AggregationOperator::Quantile,
                AggregationOperator::Min,
                AggregationOperator::Max,
            ]
            .into_iter()
            .filter_map(move |op| {
                if !get_is_collapsable(func, op) {
                    return None;
                }
                let range_vector = PromQLPatternBuilder::matrix_selector(
                    PromQLPatternBuilder::metric(None, None, None, Some("metric")),
                    None,
                    Some("range_vector"),
                );
                let function_pattern = PromQLPatternBuilder::function(
                    vec![func.as_str()],
                    vec![range_vector],
                    Some("function"),
                    Some("function_args"),
                );
                let pattern = PromQLPatternBuilder::aggregation(
                    vec![op.as_str()],
                    function_pattern,
                    None,
                    None,
                    None,
                    Some("aggregation"),
                );
                Some(PromQLPattern::new(pattern))
            })
        })
        .collect();

        // Create controller patterns: tried in order until one matches.
        let mut controller_patterns = vec![
            temporal_pattern("quantile", &temporal_pattern_blocks),
            temporal_pattern("generic", &temporal_pattern_blocks),
            spatial_pattern("generic", &spatial_pattern_blocks),
        ];
        controller_patterns.extend(one_temporal_one_spatial_collapsable_patterns);

        Self {
            store,
            // promsketch_store,
            inference_config: RwLock::new(inference_config),
            streaming_config: RwLock::new(streaming_config),
            data_ingestion_interval_ms,
            controller_patterns,
            query_language,
            instant_query_singleflight: SingleFlight::new(),
            instant_query_snapshot_cache: SnapshotResultCache::new(),
            query_execution_limiter: QueryExecutionLimiter::new(
                std::thread::available_parallelism()
                    .map(usize::from)
                    .unwrap_or(1),
            ),
        }
    }

    /// Replace the inference config at runtime. Called by the applier task after
    /// the planner fires.
    ///
    /// NOTE: streaming_config and inference_config are applied to their respective
    /// components independently (not atomically). A brief window may exist where
    /// the precompute engine has a new streaming_config but this engine still uses
    /// the old inference_config, causing query misses that fall back to Prometheus.
    pub fn update_inference_config(&self, new_config: InferenceConfig) {
        *self.inference_config.write().unwrap() = new_config;
    }

    /// Replace the streaming config at runtime. Called by the applier task after
    /// the planner fires.
    pub fn update_streaming_config(&self, new_config: Arc<StreamingConfig>) {
        *self.streaming_config.write().unwrap() = new_config;
    }

    /// Convert query timestamp (seconds) to data timestamp (milliseconds)
    pub fn convert_query_time_to_data_time(query_time: f64) -> u64 {
        (query_time * 1000.0) as u64
    }

    /// Finds the query configuration for a given query string
    fn find_query_config(&self, query: &str) -> Option<QueryConfig> {
        self.inference_config
            .read()
            .unwrap()
            .query_configs
            .iter()
            .find(|config| config.query == query)
            .cloned()
    }

    /// Creates query parameters for separate keys query
    fn create_keys_query_params(
        &self,
        metric: &str,
        end_timestamp: u64,
        agg_info: &AggregationIdInfo,
    ) -> Result<StoreQueryParams, String> {
        let (start_timestamp, end_timestamp) = match agg_info.aggregation_type_for_key {
            AggregationType::DeltaSetAggregator => {
                // All keys from beginning of time
                (0, end_timestamp)
            }
            AggregationType::SetAggregator => {
                // Latest window only
                let window_size = self
                    .streaming_config
                    .read()
                    .unwrap()
                    .get_aggregation_config(agg_info.aggregation_id_for_key)
                    .map(|config| config.window_size_ms)
                    .ok_or_else(|| {
                        format!(
                            "Failed to get window size for aggregation {}",
                            agg_info.aggregation_id_for_key
                        )
                    })?;
                (end_timestamp - window_size, end_timestamp)
            }
            other => {
                return Err(format!("Unsupported key aggregation type: {other:?}"));
            }
        };

        Ok(StoreQueryParams {
            metric: metric.to_string(),
            aggregation_id: agg_info.aggregation_id_for_key,
            start_timestamp,
            end_timestamp,
            is_exact_query: false, // Keys always use range queries
        })
    }

    /// Creates a plan for querying the store based on aggregation configuration.
    /// Also derives `do_merge`: true when the (bucket-aligned) requested time
    /// range spans more than one stored window.
    fn create_store_query_plan(
        &self,
        metric: &str,
        timestamps: &QueryTimestamps,
        agg_info: &AggregationIdInfo,
    ) -> Result<(StoreQueryPlan, bool), String> {
        let sc = self.streaming_config.read().unwrap().clone();
        // Get aggregation config for value to determine window type
        let aggregation_config_for_value = sc
            .get_aggregation_config(agg_info.aggregation_id_for_value)
            .ok_or_else(|| {
                format!(
                    "Aggregation config not found for aggregation_id: {}",
                    agg_info.aggregation_id_for_value
                )
            })?;

        let window_type = aggregation_config_for_value.window_type;
        let is_exact_query = window_type == WindowType::Sliding;

        // Determine start/end for values query based on window type
        let (values_start, values_end) = if is_exact_query {
            // Sliding window: exact window match
            let exact_start =
                timestamps.end_timestamp - aggregation_config_for_value.window_size_ms;
            (exact_start, timestamps.end_timestamp)
        } else {
            // Tumbling window: snap the requested range out to whole bucket
            // boundaries before querying the store. Stored buckets are
            // epoch-aligned (see window_manager::window_start_for) and
            // range_query_into only returns buckets FULLY CONTAINED in
            // [start, end) - a wall-clock-anchored request like "last N
            // minutes from now" almost never lands on those boundaries, so
            // an unaligned range silently matches zero buckets even though
            // real data covers the window. Flooring start down and ceiling
            // end up to the nearest bucket boundary guarantees every bucket
            // overlapping the requested range is fully contained in the
            // aligned range, at the cost of including a bit of data just
            // outside the original edges.
            let window_size_ms = aggregation_config_for_value.window_size_ms;
            let offset_ms = aggregation_config_for_value.offset_ms;
            let align_down = |ts: u64| -> u64 {
                offset_ms + ((ts.saturating_sub(offset_ms)) / window_size_ms) * window_size_ms
            };
            let aligned_start = align_down(timestamps.start_timestamp);
            let mut aligned_end = align_down(timestamps.end_timestamp);
            if aligned_end < timestamps.end_timestamp {
                aligned_end += window_size_ms;
            }
            (aligned_start, aligned_end)
        };

        let range_ms = values_end - values_start;
        let do_merge = range_ms > aggregation_config_for_value.window_size_ms;

        let values_query = StoreQueryParams {
            metric: metric.to_string(),
            aggregation_id: agg_info.aggregation_id_for_value,
            start_timestamp: values_start,
            end_timestamp: values_end,
            is_exact_query,
        };

        // Determine if we need a separate keys query
        let keys_query = if agg_info.aggregation_id_for_key != agg_info.aggregation_id_for_value {
            Some(self.create_keys_query_params(metric, timestamps.end_timestamp, agg_info)?)
        } else {
            None
        };

        let cover = |levels: &[(u64, u64)]| -> Result<Option<Vec<TemporalCoverSegment>>, String> {
            if levels.len() <= 1 {
                return Ok(None);
            }
            let levels = levels
                .iter()
                .map(|(aggregation_id, window_ms)| TemporalLevel {
                    aggregation_id: *aggregation_id,
                    window_ms: *window_ms,
                })
                .collect::<Vec<_>>();
            exact_temporal_cover(
                timestamps.start_timestamp,
                timestamps.end_timestamp,
                &levels,
                32,
            )
            .map(Some)
        };
        let values_temporal_cover = cover(&agg_info.temporal_levels_for_value)?;
        if let Some(segments) = &values_temporal_cover {
            info!(
                serving_path = "hierarchical-temporal-cover",
                requested_start_ms = timestamps.start_timestamp,
                requested_end_ms = timestamps.end_timestamp,
                selected_aggregation_id = agg_info.aggregation_id_for_value,
                temporal_levels = ?agg_info.temporal_levels_for_value,
                segment_count = segments.len(),
                segments = ?segments,
                "planned exact hierarchical window cover"
            );
        }
        // DeltaSetAggregator windows are deltas, not independent snapshots.
        // A key can be added in a window before the requested interval and
        // remain live throughout it; conversely an interval-local pane can
        // contain only removals.  Therefore an exact interval cover is not a
        // valid way to reconstruct the candidate-key set.  Keep the legacy
        // keys query produced by `create_keys_query_params` (from timestamp 0
        // through the query end) and merge that history.  Value sketches are
        // independent window summaries and still benefit from the hierarchy.
        let keys_temporal_cover = if keys_query.is_some()
            && agg_info.aggregation_type_for_key != AggregationType::DeltaSetAggregator
        {
            cover(&agg_info.temporal_levels_for_key)?
        } else {
            None
        };

        Ok((
            StoreQueryPlan {
                values_query,
                keys_query,
                values_temporal_cover,
                keys_temporal_cover,
            },
            do_merge,
        ))
    }

    /// Executes a single store query based on parameters
    fn execute_store_query(
        &self,
        params: &StoreQueryParams,
    ) -> Result<TimestampedBucketsMap, String> {
        debug!(
            "Querying store: metric={}, agg_id={}, range=[{}, {}], exact={}",
            params.metric,
            params.aggregation_id,
            params.start_timestamp,
            params.end_timestamp,
            params.is_exact_query
        );

        let store_query_start_time = Instant::now();

        let result = if params.is_exact_query {
            debug!(
                "Sliding window query: Looking for exact window [{}, {}]",
                params.start_timestamp, params.end_timestamp
            );
            let res = self.store.query_precomputed_output_exact(
                &params.metric,
                params.aggregation_id,
                params.start_timestamp,
                params.end_timestamp,
            );
            if let Ok(ref outputs) = res {
                let store_query_duration = store_query_start_time.elapsed();
                debug!(
                    "Sliding window exact query took: {:.2}ms, found {} unique keys",
                    store_query_duration.as_secs_f64() * 1000.0,
                    outputs.len()
                );
            }
            res
        } else {
            debug!(
                "Tumbling window query: range [{}, {}]",
                params.start_timestamp, params.end_timestamp
            );
            let res = self.store.query_precomputed_output(
                &params.metric,
                params.aggregation_id,
                params.start_timestamp,
                params.end_timestamp,
            );
            if res.is_ok() {
                let store_query_duration = store_query_start_time.elapsed();
                debug!(
                    "Tumbling window range query took: {:.2}ms",
                    store_query_duration.as_secs_f64() * 1000.0
                );
            }
            res
        };

        result.map_err(|e| {
            format!(
                "Error querying store for metric {}, agg {}, range [{}, {}]: {}",
                params.metric,
                params.aggregation_id,
                params.start_timestamp,
                params.end_timestamp,
                e
            )
        })
    }

    /// Execute a store query with planner-lifted outer-key equalities pushed
    /// into the range scan. Sliding-window exact lookups retain the defensive
    /// post-filter because their indexed lookup has a separate API.
    fn execute_store_query_for_outer_groups(
        &self,
        params: &StoreQueryParams,
        spatial_filter: &str,
        physical_grouping: &KeyByLabelNames,
    ) -> Result<TimestampedBucketsMap, String> {
        let constraints = lifted_outer_group_constraints(spatial_filter, physical_grouping);
        if constraints.is_empty() || params.is_exact_query {
            let mut outputs = self.execute_store_query(params)?;
            retain_matching_outer_groups(&mut outputs, spatial_filter, physical_grouping);
            return Ok(outputs);
        }
        let mut matches = |key: &Option<KeyByLabelValues>| {
            key.as_ref().is_some_and(|key| {
                constraints.iter().all(|(index, expected)| {
                    key.labels
                        .get(*index)
                        .is_some_and(|actual| actual == expected)
                })
            })
        };
        self.store
            .query_precomputed_output_filtered(
                &params.metric,
                params.aggregation_id,
                params.start_timestamp,
                params.end_timestamp,
                &mut matches,
            )
            .map_err(|error| {
                format!(
                    "Error querying filtered store for metric {}, agg {}, range [{}, {}]: {}",
                    params.metric,
                    params.aggregation_id,
                    params.start_timestamp,
                    params.end_timestamp,
                    error
                )
            })
    }

    /// Executes the full store query plan and returns merged results
    ///
    /// `treat_empty_as_valid` distinguishes "this aggregation was never
    /// computed" from "this aggregation was computed and its answer is
    /// zero/empty" - both look identical at the storage layer (no bucket
    /// ever gets created for a key that never had a single matching row),
    /// but only the latter should produce a normal result instead of an
    /// error. The caller decides this from the query shape (grouped vs.
    /// ungrouped) and statistic (see `execute_query_pipeline`).
    fn execute_and_merge_store_queries(
        &self,
        plan: &StoreQueryPlan,
        do_merge: bool,
        agg_info: &AggregationIdInfo,
        treat_empty_as_valid: bool,
        spatial_filter: &str,
        physical_grouping: &KeyByLabelNames,
    ) -> Result<(MergedOutputsMap, Option<MergedOutputsMap>), String> {
        // Query and merge values
        let temporal_values = if let Some(cover) = &plan.values_temporal_cover {
            let mut buckets = self.query_temporal_cover_buckets(
                &plan.values_query.metric,
                cover,
                spatial_filter,
                physical_grouping,
            )?;
            retain_matching_outer_groups(&mut buckets, spatial_filter, physical_grouping);
            Some(self.merge_precomputed_outputs(
                &buckets,
                true,
                agg_info.aggregation_type_for_value,
            ))
        } else {
            None
        };
        let mut values_map = if temporal_values.is_none() {
            self.execute_store_query_for_outer_groups(
                &plan.values_query,
                spatial_filter,
                physical_grouping,
            )
            .map_err(|e| {
                warn!("Error querying store for values: {}", e);
                e
            })?
        } else {
            TimestampedBucketsMap::new()
        };
        retain_matching_outer_groups(&mut values_map, spatial_filter, physical_grouping);

        if values_map.is_empty()
            && temporal_values
                .as_ref()
                .is_none_or(|values| values.is_empty())
        {
            if treat_empty_as_valid {
                debug!(
                    "No precomputed outputs for metric: {}, aggregation_id: {} - filter matched \
                     zero rows; treating as a legitimate empty/zero result rather than an error",
                    plan.values_query.metric, plan.values_query.aggregation_id
                );
                return Ok((HashMap::new(), None));
            }
            return Err(format!(
                "No precomputed outputs found for metric: {}, aggregation_id: {}",
                plan.values_query.metric, plan.values_query.aggregation_id
            ));
        }

        debug!("Store query returned {} unique keys", values_map.len());

        let merge_start_time = Instant::now();
        let window_type = if plan.values_query.is_exact_query {
            WindowType::Sliding
        } else {
            WindowType::Tumbling
        };

        let merged_values = if let Some(values) = temporal_values {
            values
        } else if plan.values_query.is_exact_query {
            // Sliding window: no merge needed, extract buckets from timestamped data
            debug!("Sliding window mode: Skipping merge (expecting 1 precompute per key)");
            values_map
                .into_iter()
                .map(|(key, timestamped_buckets)| {
                    if timestamped_buckets.len() != 1 {
                        warn!(
                            "Sliding window expected 1 precompute per key, found {}. Using first.",
                            timestamped_buckets.len()
                        );
                    }
                    // Extract bucket from timestamped tuple
                    let (_, bucket) = timestamped_buckets.into_iter().next().unwrap();
                    (key, bucket.as_ref().clone_boxed_core())
                })
                .collect()
        } else {
            // Tumbling window: merge needed
            debug!("Tumbling window mode: Merging {} outputs", values_map.len());
            self.merge_precomputed_outputs(
                &values_map,
                do_merge,
                agg_info.aggregation_type_for_value,
            )
        };

        let merge_duration = merge_start_time.elapsed();
        debug!(
            "[LATENCY] Precomputed output processing ({}): {:.2}ms, resulted in {} merged outputs",
            if window_type == WindowType::Sliding {
                "no merge"
            } else {
                "merge"
            },
            merge_duration.as_secs_f64() * 1000.0,
            merged_values.len()
        );

        // Query and merge keys if needed
        // A CountMinSketchWithHeap already carries the bounded candidate set
        // needed to answer top-k. Planner configurations may retain a paired
        // DeltaSetAggregator for compatibility, but reading and replaying that
        // full key history is wasted work (and can dominate latency for large
        // dimensions such as BGP prefixes). Skip the key-side store query just
        // as result collection below skips the independent key index.
        let value_is_self_keyed_heap =
            agg_info.aggregation_type_for_value == AggregationType::CountMinSketchWithHeap;
        let merged_keys = if value_is_self_keyed_heap {
            None
        } else if let Some(keys_params) = &plan.keys_query {
            if let Some(cover) = &plan.keys_temporal_cover {
                let mut buckets = self.query_temporal_cover_buckets(
                    &keys_params.metric,
                    cover,
                    spatial_filter,
                    physical_grouping,
                )?;
                retain_matching_outer_groups(&mut buckets, spatial_filter, physical_grouping);
                Some(self.merge_precomputed_outputs(
                    &buckets,
                    true,
                    agg_info.aggregation_type_for_key,
                ))
            } else {
                let keys_store_query_start_time = Instant::now();
                let mut keys_map = self
                    .execute_store_query_for_outer_groups(
                        keys_params,
                        spatial_filter,
                        physical_grouping,
                    )
                    .map_err(|e| {
                        warn!("Error querying store for keys: {}", e);
                        e
                    })?;
                retain_matching_outer_groups(&mut keys_map, spatial_filter, physical_grouping);
                debug!(
                    "[LATENCY] Keys store query (metric: {}, agg: {}): {}ms",
                    &keys_params.metric,
                    keys_params.aggregation_id,
                    keys_store_query_start_time.elapsed().as_millis()
                );
                debug!("Keys query returned {} unique keys", keys_map.len());

                let keys_merge_start_time = Instant::now();
                let merged = self.merge_precomputed_outputs(
                    &keys_map,
                    do_merge,
                    agg_info.aggregation_type_for_key,
                );
                debug!(
                    "[LATENCY] Keys merge operation: {:.2}ms, resulted in {} merged outputs",
                    keys_merge_start_time.elapsed().as_secs_f64() * 1000.0,
                    merged.len()
                );
                Some(merged)
            }
        } else {
            None
        };

        Ok((merged_values, merged_keys))
    }

    /// Collects all results based on whether keys are separate or not
    fn collect_all_results(
        &self,
        merged_values: &HashMap<Option<KeyByLabelValues>, Box<dyn AggregateCore>>,
        merged_keys: Option<&HashMap<Option<KeyByLabelValues>, Box<dyn AggregateCore>>>,
        statistic: &Statistic,
        query_kwargs: &HashMap<String, String>,
    ) -> Result<HashMap<Option<KeyByLabelValues>, f64>, String> {
        // CountMinSketchWithHeap is self-keyed: its bounded heap is the
        // candidate set and its CMS supplies the corresponding estimates.
        // Some older/planner-generated configurations also attach a paired
        // DeltaSetAggregator.  Using that independent change-log index here
        // is both unnecessary and fragile across temporal rollups (an
        // interval can contain removals without the earlier additions).
        // Prefer the merged value heap whenever it is present.
        if merged_values.values().any(|precompute| {
            precompute.get_accumulator_type() == AggregationType::CountMinSketchWithHeap
        }) {
            return self.collect_results_same_aggregation(merged_values, statistic, query_kwargs);
        }
        if let Some(keys_map) = merged_keys {
            // Separate keys and values
            self.collect_results_separate_keys(merged_values, keys_map, statistic, query_kwargs)
        } else {
            // Same aggregation for keys and values
            self.collect_results_same_aggregation(merged_values, statistic, query_kwargs)
        }
    }

    /// Executes the complete query pipeline: plan, execute, collect, and format.
    ///
    /// The two top-k flags are deliberately separate because the two engines
    /// need different halves of the behaviour:
    ///   * `enable_topk_limiting` — enumerate candidate keys from the sketch
    ///     heap and truncate to `k` during collection. Used by both PromQL and
    ///     SQL top-k (it's what makes the heap actually drive the result set).
    ///   * `enable_topk_formatting` — sort by value descending AND prepend the
    ///     metric name to each key's labels. This is PromQL `topk(...)` output
    ///     shape only; SQL returns bare `(group-by columns, value)` rows and
    ///     applies its own ORDER BY / LIMIT, so SQL leaves this `false`.
    pub fn execute_query_pipeline(
        &self,
        context: &QueryExecutionContext,
        enable_topk_limiting: bool,
        enable_topk_formatting: bool,
    ) -> Result<Vec<InstantVectorElement>, String> {
        // An ungrouped Count/Sum/Cardinality/Increase/Rate query whose filter
        // matches zero rows has a well-defined answer (0) - unlike Min/Max/
        // Quantile/Topk/ArgMax/ArgMin, which have no meaningful value over an
        // empty population. A grouped query needs no such treatment for any
        // statistic: zero matching rows there correctly means zero output
        // rows, not an error either way.
        //
        // "Grouped" must be read off `query_output_labels` (the columns the
        // *query itself* asked to group by, parsed straight from the SQL/
        // PromQL text) rather than `context.grouping_labels` (the *matched
        // aggregation config's* internal grouping) - the two can disagree:
        // a `GROUP BY peer_asn` query can still resolve to a value-side
        // config whose own grouping_labels is empty (e.g. a self-keyed
        // accumulator paired with a separate keys query), which would
        // otherwise misclassify a real grouped query as ungrouped and
        // synthesize a spurious single zero-value row instead of correctly
        // returning zero rows.
        let is_grouped = !context.metadata.query_output_labels.is_empty();
        let zero_is_valid_answer = matches!(
            context.metadata.statistic_to_compute,
            Statistic::Count
                | Statistic::Sum
                | Statistic::Cardinality
                | Statistic::Increase
                | Statistic::Rate
        );

        // Step 1: Execute the query plan (already created in context.store_plan)
        let (merged_values, merged_keys) = self.execute_and_merge_store_queries(
            &context.store_plan,
            context.do_merge,
            &context.agg_info,
            is_grouped || zero_is_valid_answer,
            &context.spatial_filter,
            &context.grouping_labels,
        )?;

        // Step 2: Collect results
        let unformatted_results_start_time = Instant::now();
        let mut unformatted_results = self.collect_all_results(
            &merged_values,
            merged_keys.as_ref(),
            &context.metadata.statistic_to_compute,
            &context.metadata.query_kwargs,
        )?;
        unformatted_results = apply_lifted_literal_residual(
            unformatted_results,
            &context.spatial_filter,
            &context.grouping_labels,
            &context.aggregated_labels,
            &context.metadata.query_output_labels,
        )?;
        // SQL's ungrouped COUNT(*)-style aggregates always return exactly one
        // row, even over zero matching rows - synthesize that row here, since
        // the store legitimately has no bucket to report it from.
        if unformatted_results.is_empty() && !is_grouped && zero_is_valid_answer {
            unformatted_results.insert(Some(KeyByLabelValues::new()), 0.0);
        }
        debug!(
            "[LATENCY] Unformatted results collection: {:.2}ms",
            unformatted_results_start_time.elapsed().as_secs_f64() * 1000.0
        );

        // Step 3: Format results
        let results_start_time = Instant::now();
        let mut results = self.format_final_results(
            unformatted_results,
            &context.metadata.statistic_to_compute,
            &context.metric,
            enable_topk_formatting,
        );
        // Truncate to k when limiting is active (heap may carry heap_size > k
        // candidates; the query only asked for the top k).
        if enable_topk_limiting {
            if let Some(k) = context
                .metadata
                .query_kwargs
                .get("k")
                .and_then(|s| s.parse::<usize>().ok())
            {
                results.truncate(k);
            }
        }
        debug!(
            "[LATENCY] Results collection: {}ms",
            results_start_time.elapsed().as_millis()
        );

        Ok(results)
    }

    /// Execute a query using the plan-based approach (for testing)
    ///
    /// This is an alternative execution path that uses DataFusion logical/physical
    /// plans instead of the existing execute_query_pipeline.
    ///
    /// # Arguments
    /// * `context` - The query execution context
    ///
    /// # Returns
    /// A Result containing the query results or an error
    #[allow(dead_code)]
    pub async fn execute_plan(
        &self,
        context: &QueryExecutionContext,
    ) -> Result<Vec<InstantVectorElement>, String> {
        use datafusion::execution::context::SessionContext;
        use datafusion::physical_plan::collect;

        use super::physical::conversion::record_batch_to_result_map;

        let total_start = Instant::now();

        // 1. Build logical plan from context
        let plan_build_start = Instant::now();
        let logical_plan = context
            .to_logical_plan()
            .map_err(|e| format!("Failed to build logical plan: {}", e))?;
        debug!(
            "[LATENCY] DataFusion: logical plan build: {:.2}ms",
            plan_build_start.elapsed().as_secs_f64() * 1000.0
        );
        debug!(
            "DataFusion logical plan:\n{}",
            logical_plan.display_indent()
        );

        // 2. Create session context with our custom extension planner
        let physical_plan_start = Instant::now();
        let session_ctx = SessionContext::new();
        #[allow(deprecated)]
        let state = session_ctx.state().with_query_planner(std::sync::Arc::new(
            super::physical::CustomQueryPlanner::new(self.store.clone()),
        ));

        // 3. Create physical plan
        let physical_plan = state
            .create_physical_plan(&logical_plan)
            .await
            .map_err(|e| format!("Failed to create physical plan: {}", e))?;
        debug!(
            "[LATENCY] DataFusion: physical plan creation: {:.2}ms",
            physical_plan_start.elapsed().as_secs_f64() * 1000.0
        );

        // 4. Execute
        let execute_start = Instant::now();
        let task_ctx = session_ctx.task_ctx();
        let batches = collect(physical_plan, task_ctx)
            .await
            .map_err(|e| format!("Failed to execute plan: {}", e))?;
        let total_rows: usize = batches.iter().map(|b| b.num_rows()).sum();
        debug!(
            "[LATENCY] DataFusion: plan execution: {:.2}ms, {} batch(es), {} total rows",
            execute_start.elapsed().as_secs_f64() * 1000.0,
            batches.len(),
            total_rows
        );

        // 5. Convert results
        let convert_start = Instant::now();
        let label_names: Vec<&str> = context
            .metadata
            .query_output_labels
            .labels
            .iter()
            .map(String::as_str)
            .collect();

        let mut all_results: HashMap<Option<KeyByLabelValues>, f64> = HashMap::new();
        for batch in &batches {
            let batch_results = record_batch_to_result_map(batch, &label_names, "value")
                .map_err(|e| format!("Failed to convert results: {}", e))?;
            all_results.extend(batch_results);
        }
        debug!(
            "[LATENCY] DataFusion: result conversion: {:.2}ms, {} output rows",
            convert_start.elapsed().as_secs_f64() * 1000.0,
            all_results.len()
        );

        // 6. Format results
        let format_start = Instant::now();
        let results = self.format_final_results(
            all_results,
            &context.metadata.statistic_to_compute,
            &context.metric,
            false,
        );
        debug!(
            "[LATENCY] DataFusion: result formatting: {:.2}ms, {} results",
            format_start.elapsed().as_secs_f64() * 1000.0,
            results.len()
        );

        debug!(
            "[LATENCY] DataFusion: total execute_plan: {:.2}ms",
            total_start.elapsed().as_secs_f64() * 1000.0
        );

        Ok(results)
    }

    /// Executes a pre-built DataFusion logical plan and returns results.
    ///
    /// This is the shared execution kernel used by both `execute_plan` (for single-metric
    /// queries) and the binary arithmetic dispatch path.
    pub async fn execute_logical_plan(
        &self,
        logical_plan: datafusion::logical_expr::LogicalPlan,
        label_names: Vec<String>,
        metric: &str,
        statistic: &Statistic,
    ) -> Result<Vec<InstantVectorElement>, String> {
        use datafusion::execution::context::SessionContext;
        use datafusion::physical_plan::collect;

        use super::physical::conversion::record_batch_to_result_map;

        // Create session context with our custom extension planner
        let session_ctx = SessionContext::new();
        #[allow(deprecated)]
        let state = session_ctx.state().with_query_planner(std::sync::Arc::new(
            super::physical::CustomQueryPlanner::new(self.store.clone()),
        ));

        let physical_plan = state
            .create_physical_plan(&logical_plan)
            .await
            .map_err(|e| format!("Failed to create physical plan: {}", e))?;

        let task_ctx = session_ctx.task_ctx();
        let batches = collect(physical_plan, task_ctx)
            .await
            .map_err(|e| format!("Failed to execute plan: {}", e))?;

        let label_name_strs: Vec<&str> = label_names.iter().map(String::as_str).collect();
        let mut all_results: HashMap<Option<KeyByLabelValues>, f64> = HashMap::new();
        for batch in &batches {
            let batch_results = record_batch_to_result_map(batch, &label_name_strs, "value")
                .map_err(|e| format!("Failed to convert results: {}", e))?;
            all_results.extend(batch_results);
        }

        Ok(self.format_final_results(all_results, statistic, metric, false))
    }

    /// Formats unformatted results into final InstantVectorElement format.
    ///
    /// For top-k queries the rows are always sorted by value descending (that's
    /// the semantics of top-k, and lets the caller truncate to `k` correctly
    /// regardless of HashMap iteration order). `enable_topk_formatting`
    /// additionally prepends the metric name to each key's labels — this is the
    /// PromQL `topk(...)` output shape only; SQL leaves it `false` so rows stay
    /// as bare `(group-by columns, value)`.
    fn format_final_results(
        &self,
        unformatted_results: HashMap<Option<KeyByLabelValues>, f64>,
        statistic: &Statistic,
        metric: &str,
        enable_topk_formatting: bool,
    ) -> Vec<InstantVectorElement> {
        let sorted_results: Vec<(Option<KeyByLabelValues>, f64)> = if *statistic == Statistic::Topk
        {
            // Sort by value descending for topk (independent of output formatting).
            let mut sorted: Vec<_> = unformatted_results.into_iter().collect();
            sorted.sort_by(|a, b| b.1.partial_cmp(&a.1).unwrap_or(std::cmp::Ordering::Equal));

            if enable_topk_formatting {
                // Prepend metric name to each key's label values (PromQL shape).
                sorted
                    .into_iter()
                    .map(|(key_opt, value)| {
                        let updated_key = key_opt.map(|mut key| {
                            let mut new_labels = vec![metric.to_string()];
                            new_labels.extend(key.labels);
                            key.labels = new_labels;
                            key
                        });
                        (updated_key, value)
                    })
                    .collect()
            } else {
                sorted
            }
        } else {
            unformatted_results.into_iter().collect()
        };

        sorted_results
            .into_iter()
            .filter_map(|(key, value)| key.map(|k| InstantVectorElement::new(k, value)))
            .collect()
    }

    /// Parse a lowercase aggregation name into exactly one `Statistic`.
    ///
    /// Returns `None` (with a warning) if the name is not a recognised
    /// `AggregationOperator` or if it maps to a number of statistics other
    /// than one. Centralises the three previously-scattered copies of this
    /// logic, which had inconsistent error handling (silent empty vec, panic,
    /// and warn+return-None).
    fn parse_single_statistic(statistic_name: &str) -> Option<Statistic> {
        // ARGMAX/ARGMIN (and any other name that maps 1:1 onto a Statistic)
        // aren't AggregationOperator variants at all - that enum only exists
        // for names whose `to_statistics()` mapping is meaningful (e.g. "avg"
        // legitimately produces more than one Statistic). Mirrors the same
        // AggregationOperator-then-Statistic::from_str fallback promql_utilities'
        // own statistic-extraction path already uses.
        if let Ok(op) = statistic_name.parse::<AggregationOperator>() {
            let stats = op.to_statistics();
            if stats.len() != 1 {
                warn!(
                    "Expected exactly one statistic for '{}', found {}",
                    statistic_name,
                    stats.len()
                );
                return None;
            }
            return stats.into_iter().next();
        }
        if let Some(stat) = Statistic::from_str(statistic_name) {
            return Some(stat);
        }
        warn!("Unsupported statistic name: '{}'", statistic_name);
        None
    }

    fn get_aggregation_id_info(
        &self,
        query_config: &QueryConfig,
    ) -> Result<AggregationIdInfo, String> {
        let query_config_aggregations = &query_config.aggregations;

        if query_config_aggregations.is_empty() {
            return Err("Query config has no aggregations defined".to_string());
        }
        if query_config_aggregations.len() > 2 {
            return Err("Query config with > 2 aggregations is not supported".to_string());
        }

        let mut aggregation_id_for_key: Option<u64> = None;
        let mut aggregation_id_for_value: Option<u64> = None;
        let mut aggregation_type_for_key: Option<AggregationType> = None;
        let mut aggregation_type_for_value: Option<AggregationType> = None;

        let sc = self.streaming_config.read().unwrap().clone();
        if query_config_aggregations.len() == 2 {
            for aggregation in query_config_aggregations {
                let aggregation_type = sc
                    .get_aggregation_config(aggregation.aggregation_id)
                    .map(|config| config.aggregation_type)
                    .ok_or_else(|| {
                        format!(
                            "No streaming config for aggregation_id {}",
                            aggregation.aggregation_id
                        )
                    })?;

                if matches!(
                    aggregation_type,
                    AggregationType::DeltaSetAggregator | AggregationType::SetAggregator
                ) {
                    if aggregation_id_for_key.is_some() {
                        return Err(
                            "Query config has two key-type aggregations (expected at most one)"
                                .to_string(),
                        );
                    }
                    aggregation_id_for_key = Some(aggregation.aggregation_id);
                    aggregation_type_for_key = Some(aggregation_type);
                } else {
                    if aggregation_id_for_value.is_some() {
                        return Err(
                            "Query config has two value-type aggregations (expected at most one)"
                                .to_string(),
                        );
                    }
                    aggregation_id_for_value = Some(aggregation.aggregation_id);
                    aggregation_type_for_value = Some(aggregation_type);
                }
            }
        } else {
            // Single aggregation: key and value share the same aggregation
            let id = query_config_aggregations[0].aggregation_id;
            let agg_type = sc
                .get_aggregation_config(id)
                .map(|config| config.aggregation_type)
                .ok_or_else(|| format!("No streaming config for aggregation_id {id}"))?;
            aggregation_id_for_key = Some(id);
            aggregation_id_for_value = Some(id);
            aggregation_type_for_key = Some(agg_type);
            aggregation_type_for_value = Some(agg_type);
        }

        Ok(AggregationIdInfo {
            aggregation_id_for_key: aggregation_id_for_key
                .ok_or("aggregation_id_for_key was not set")?,
            aggregation_id_for_value: aggregation_id_for_value
                .ok_or("aggregation_id_for_value was not set")?,
            aggregation_type_for_key: aggregation_type_for_key
                .ok_or("aggregation_type_for_key was not set")?,
            aggregation_type_for_value: aggregation_type_for_value
                .ok_or("aggregation_type_for_value was not set")?,
            temporal_levels_for_key: Vec::new(),
            temporal_levels_for_value: Vec::new(),
        })
    }

    /// Execute the query pipeline for an already-built context.
    ///
    /// Shared by `handle_query_sql`, `handle_query_elastic`, and `handle_query_promql`.
    fn execute_context(
        &self,
        context: QueryExecutionContext,
        enable_topk_limiting: bool,
        enable_topk_formatting: bool,
    ) -> Option<(KeyByLabelNames, QueryResult)> {
        let results = self
            .execute_query_pipeline(&context, enable_topk_limiting, enable_topk_formatting)
            .map_err(|e| {
                warn!("Query execution failed: {}", e);
                e
            })
            .ok()?;
        Some((
            context.metadata.query_output_labels,
            QueryResult::vector(results, context.query_time),
        ))
    }

    /// Handle a query following Python's unified architecture.
    ///
    /// Identical `(query, time)` requests that overlap join the same in-flight
    /// computation. A completed result remains reusable only for the current
    /// store revision; an ingest mutation changes that revision and therefore
    /// cannot observe the stale result.
    pub fn handle_query(&self, query: String, time: f64) -> Option<(KeyByLabelNames, QueryResult)> {
        let data_revision = self.store.data_revision();
        let key = InstantQueryFlightKey {
            query: query.clone(),
            // ClickHouse SQL requests do not carry an evaluation-time
            // parameter; the adapter fills `time` from SystemTime::now() for
            // every individual HTTP request. The SQL text itself contains
            // the requested temporal predicates, so including that synthetic
            // wall-clock value would prevent identical concurrent SQL from
            // ever sharing. PromQL/QueryDSL evaluation time is semantic and
            // remains part of their key.
            time_bits: match self.query_language {
                QueryLanguage::sql | QueryLanguage::elastic_sql => 0,
                QueryLanguage::promql | QueryLanguage::elastic_querydsl => time.to_bits(),
            },
            data_revision,
        };
        if data_revision != 0 {
            if let Some(result) = self.instant_query_snapshot_cache.get(&key) {
                let (cache_hits, cache_inserts) = self.instant_query_snapshot_cache.stats();
                info!(
                    serving_path = "snapshot-result-cache-hit",
                    data_revision,
                    cache_hits,
                    cache_inserts,
                    "reused identical query result from unchanged maintained state"
                );
                return Some(result);
            }
        }
        let cache_key = key.clone();
        let (result, joined) = self.instant_query_singleflight.run(key, || {
            // Acquire after registering the single-flight leader. Identical
            // followers wait for this leader without consuming execution
            // capacity; completed cache hits bypass the limiter entirely.
            let _permit = self.query_execution_limiter.acquire();
            let result = self.handle_query_uncached(query, time);
            if data_revision != 0 && self.store.data_revision() == data_revision {
                if let Some(value) = result.as_ref() {
                    self.instant_query_snapshot_cache
                        .insert(cache_key, value.clone());
                }
            }
            result
        });
        if joined {
            let (leader_executions, joined_requests) = self.instant_query_singleflight.stats();
            info!(
                serving_path = "singleflight-shared-result",
                query_time = time,
                leader_executions,
                joined_requests,
                "joined identical in-flight query"
            );
        }
        result
    }

    fn handle_query_uncached(
        &self,
        query: String,
        time: f64,
    ) -> Option<(KeyByLabelNames, QueryResult)> {
        match self.query_language {
            QueryLanguage::promql => self.handle_query_promql(query, time),
            QueryLanguage::sql => self.handle_query_sql(query, time),
            QueryLanguage::elastic_querydsl => self.handle_query_elastic(query, time),
            QueryLanguage::elastic_sql => self.handle_query_sql(query, time),
        }
    }

    /// Cumulative `(leader computations, joined duplicate requests)` counts.
    pub fn query_singleflight_stats(&self) -> (u64, u64) {
        self.instant_query_singleflight.stats()
    }

    /// Merge precomputed outputs (extracts buckets from timestamped data)
    fn merge_precomputed_outputs(
        &self,
        precomputed_outputs_map: &TimestampedBucketsMap,
        do_merge: bool,
        aggregation_type: AggregationType,
    ) -> HashMap<Option<KeyByLabelValues>, Box<dyn crate::data_model::AggregateCore>> {
        #[cfg(feature = "extra_debugging")]
        let start_time = Instant::now();
        #[cfg(feature = "extra_debugging")]
        debug!("Starting merge for {} keys", precomputed_outputs_map.len());
        #[cfg(feature = "extra_debugging")]
        debug!(
            "do_merge: {}, aggregation_type: {:?}",
            do_merge, aggregation_type
        );

        // Merge if: temporal query OR DeltaSetAggregator (which accumulates keys over time)
        let should_merge = do_merge || aggregation_type == AggregationType::DeltaSetAggregator;

        let mut merged: HashMap<Option<KeyByLabelValues>, Box<dyn AggregateCore>> =
            HashMap::with_capacity(precomputed_outputs_map.len());

        for (key, timestamped_buckets) in precomputed_outputs_map.iter() {
            if !timestamped_buckets.is_empty() {
                // Top-k panes are large. They are already held behind `Arc`s
                // in the store result, so merge borrowed references directly
                // instead of first cloning every pane into a second vector.
                if should_merge && aggregation_type == AggregationType::CountMinSketchWithHeap {
                    use crate::precompute_operators::count_min_sketch_with_heap_accumulator::CountMinSketchWithHeapAccumulator;
                    let pane_refs = timestamped_buckets
                        .iter()
                        .map(|(_, bucket)| bucket.as_ref())
                        .collect::<Vec<_>>();
                    match CountMinSketchWithHeapAccumulator::merge_multiple_refs(&pane_refs) {
                        Ok(merged_accumulator) => {
                            merged.insert(key.clone(), Box::new(merged_accumulator));
                            continue;
                        }
                        Err(error) => {
                            warn!(
                                "Borrowed batch top-k merge failed for key {:?}: {}. Falling back to cloned panes.",
                                key, error
                            );
                        }
                    }
                }

                // Extract just the buckets (without timestamps) for merging
                let precomputes: Vec<Box<dyn AggregateCore>> = timestamped_buckets
                    .iter()
                    .map(|(_, bucket)| bucket.clone_boxed_core())
                    .collect();

                if should_merge {
                    #[cfg(feature = "extra_debugging")]
                    debug!("  Merging accumulators (should_merge=true)");
                    #[cfg(feature = "extra_debugging")]
                    let merge_start = Instant::now();
                    match self.merge_accumulators(&precomputes) {
                        Ok(merged_accumulator) => {
                            #[cfg(feature = "extra_debugging")]
                            let merge_duration = merge_start.elapsed();
                            #[cfg(feature = "extra_debugging")]
                            debug!(
                                "  Merge completed in {:.2}ms, result type: {}",
                                merge_duration.as_secs_f64() * 1000.0,
                                merged_accumulator.get_accumulator_type()
                            );
                            merged.insert(key.clone(), merged_accumulator);
                        }
                        Err(e) => {
                            warn!("Failed to merge accumulators for key {:?}: {}", key, e);
                        }
                    }
                } else {
                    assert_eq!(
                        precomputes.len(),
                        1,
                        "Spatial queries should have exactly 1 precompute per key"
                    );
                    merged.insert(key.clone(), precomputes[0].clone_boxed_core());
                }
            }
        }

        #[cfg(feature = "extra_debugging")]
        let total_duration = start_time.elapsed();
        #[cfg(feature = "extra_debugging")]
        debug!(
            "[LATENCY] Complete merge operation: {:.2}ms, merged {} keys",
            total_duration.as_secs_f64() * 1000.0,
            merged.len()
        );

        merged
    }

    /// Merge multiple accumulators using the merge_with method from AggregateCore trait
    /// This follows the Python merge_accumulators approach
    fn merge_accumulators(
        &self,
        accumulators: &[Box<dyn crate::data_model::AggregateCore>],
    ) -> Result<Box<dyn crate::data_model::AggregateCore>, AccumulatorError> {
        if accumulators.is_empty() {
            return Err(AccumulatorError::EmptySlice);
        }

        if accumulators.len() == 1 {
            return Ok(accumulators[0].clone_boxed_core());
        }

        // Try to use optimized batch merge for KLL accumulators
        if accumulators[0].get_accumulator_type() == AggregationType::DatasketchesKLL {
            use crate::precompute_operators::datasketches_kll_accumulator::DatasketchesKLLAccumulator;

            match DatasketchesKLLAccumulator::merge_multiple(accumulators) {
                Ok(merged) => return Ok(Box::new(merged)),
                Err(e) => {
                    warn!(
                        "Batch merge failed: {}. Falling back to sequential merge.",
                        e
                    );
                    // Fall through to sequential merge below
                }
            }
        }

        // Try to use optimized batch merge for CountMinSketch accumulators
        if accumulators[0].get_accumulator_type() == AggregationType::CountMinSketch {
            use crate::precompute_operators::count_min_sketch_accumulator::CountMinSketchAccumulator;

            match CountMinSketchAccumulator::merge_multiple(accumulators) {
                Ok(merged) => return Ok(Box::new(merged)),
                Err(e) => {
                    warn!(
                        "Batch merge failed: {}. Falling back to sequential merge.",
                        e
                    );
                    // Fall through to sequential merge below
                }
            }
        }

        // Top-k sketches are large and W5 merges up to 60 temporal panes per
        // query. Use the sketch library's borrowed batch merge instead of the
        // generic pairwise path, which repeatedly cloned both operands.
        if accumulators[0].get_accumulator_type() == AggregationType::CountMinSketchWithHeap {
            use crate::precompute_operators::count_min_sketch_with_heap_accumulator::CountMinSketchWithHeapAccumulator;

            match CountMinSketchWithHeapAccumulator::merge_multiple(accumulators) {
                Ok(merged) => return Ok(Box::new(merged)),
                Err(e) => {
                    warn!(
                        "Batch top-k merge failed: {}. Falling back to sequential merge.",
                        e
                    );
                }
            }
        }

        // Fallback: sequential merge for other accumulator types
        // (Still benefits from Phase 1 optimization of merge_with)
        let mut result = accumulators[0].clone_boxed_core();

        for accumulator in &accumulators[1..] {
            match result.merge_with(accumulator.as_ref()) {
                Ok(merged) => {
                    result = merged;
                }
                Err(e) => {
                    warn!("Failed to merge accumulator: {}. Using existing result.", e);
                    // Continue with the current result if merge fails
                }
            }
        }

        Ok(result)
    }

    /// Collects results when key and value use different aggregations
    fn collect_results_separate_keys(
        &self,
        merged_values: &HashMap<Option<KeyByLabelValues>, Box<dyn AggregateCore>>,
        merged_keys: &HashMap<Option<KeyByLabelValues>, Box<dyn AggregateCore>>,
        statistic: &Statistic,
        query_kwargs: &HashMap<String, String>,
    ) -> Result<HashMap<Option<KeyByLabelValues>, f64>, String> {
        let mut unformatted_results = HashMap::new();

        for (key, precompute) in merged_keys {
            let keys_for_this_precompute = precompute
                .get_keys()
                .ok_or_else(|| "Keys required for separate aggregation".to_string())?;

            for key_for_this_precompute in keys_for_this_precompute {
                let value_precompute = merged_values
                    .get(key)
                    .ok_or_else(|| format!("No value for key: {:?}", key))?;

                let value = self
                    .query_precompute_for_statistic(
                        value_precompute.as_ref(),
                        statistic,
                        &Some(key_for_this_precompute.clone()),
                        query_kwargs,
                    )
                    .map_err(|e| format!("Query failed: {}", e))?;

                let semantic_key = combine_outer_and_inner_key(key, &key_for_this_precompute);
                unformatted_results.insert(Some(semantic_key), value);
            }
        }

        Ok(unformatted_results)
    }

    /// Collects results when key and value use same aggregation.
    ///
    /// For keyed accumulators (incl. `CountMinSketchWithHeap`) this enumerates
    /// every candidate key the accumulator exposes. Top-k ordering/truncation is
    /// applied later (sort in `format_final_results`, truncate-to-k in
    /// `execute_query_pipeline`) so we must NOT pre-truncate here — the sketch
    /// heap can hold more than `k` candidates and is not value-sorted, so
    /// dropping keys now could discard a true top-k member.
    fn collect_results_same_aggregation(
        &self,
        merged_outputs: &HashMap<Option<KeyByLabelValues>, Box<dyn AggregateCore>>,
        statistic: &Statistic,
        query_kwargs: &HashMap<String, String>,
    ) -> Result<HashMap<Option<KeyByLabelValues>, f64>, String> {
        let mut unformatted_results = HashMap::new();

        for (key, precompute) in merged_outputs {
            // SetAggregator's `get_keys()` returns the counted *members*
            // (e.g. every distinct prefix seen) - correct for SELECT
            // DISTINCT/MOAS's own dedicated rendering, which lists those
            // members as the result rows, but wrong for a numeric
            // `Statistic::Cardinality` request (`uniqExact(...) GROUP BY
            // ...`): that wants exactly one output row per outer/store key
            // (e.g. one per day) holding the member *count*, not one row
            // per member all showing the same total. Route this specific
            // combination through the single-value branch below instead,
            // using the outer key the store already partitioned by.
            let is_keyed_cardinality_count = *statistic == Statistic::Cardinality
                && precompute.get_accumulator_type() == AggregationType::SetAggregator;
            let member_keys = if is_keyed_cardinality_count {
                None
            } else {
                precompute.get_keys()
            };
            if let Some(unwrapped_keys) = member_keys {
                for key_for_this_precompute in unwrapped_keys {
                    let value = self
                        .query_precompute_for_statistic(
                            precompute.as_ref(),
                            statistic,
                            &Some(key_for_this_precompute.clone()),
                            query_kwargs,
                        )
                        .map_err(|e| format!("Query failed: {}", e))?;

                    let semantic_key = combine_outer_and_inner_key(key, &key_for_this_precompute);
                    unformatted_results.insert(Some(semantic_key), value);
                }
            } else {
                let value = self
                    .query_precompute_for_statistic(
                        precompute.as_ref(),
                        statistic,
                        &None,
                        query_kwargs,
                    )
                    .map_err(|e| format!("Query failed: {}", e))?;

                unformatted_results.insert(key.clone(), value);
            }
        }

        Ok(unformatted_results)
    }

    fn query_precompute_for_statistic(
        &self,
        precompute: &dyn AggregateCore,
        statistic: &Statistic,
        key: &Option<KeyByLabelValues>,
        query_kwargs: &HashMap<String, String>,
    ) -> Result<f64, Box<dyn std::error::Error + Send + Sync>> {
        precompute.query_statistic(*statistic, key, query_kwargs)
    }

    // ============================================================
    // Range Query Support
    // ============================================================

    /// Validate range query parameters
    fn validate_range_query_params(
        &self,
        start: u64,
        end: u64,
        step: u64,
        tumbling_window_ms: u64,
    ) -> Result<(), String> {
        if start >= end {
            return Err("start must be before end".to_string());
        }
        if step == 0 {
            return Err("step must be positive".to_string());
        }
        if !step.is_multiple_of(tumbling_window_ms) {
            return Err(format!(
                "step ({} ms) must be a multiple of tumbling window size ({} ms)",
                step, tumbling_window_ms
            ));
        }
        Ok(())
    }

    // /// Try to handle a PromQL range query via the sketch shortcut path.
    // /// Returns Some if the query is sketch-backed and PromSketchStore is available.
    // /// Returns None to fall through to the precomputed pipeline.
    // fn handle_sketch_range_query_promql(
    //     &self,
    //     query: &str,
    //     start: f64,
    //     end: f64,
    //     step: f64,
    // ) -> Option<(KeyByLabelNames, QueryResult)> {
    //     let ps = self.promsketch_store.as_ref()?;

    //     let components = match self.parse_sketch_query_components(query) {
    //         Some(c) => c,
    //         None => {
    //             debug!(
    //                 "Sketch range query: could not parse sketch components from '{}'",
    //                 query
    //             );
    //             return None;
    //         }
    //     };

    //     let eval_start = Instant::now();
    //     let range_ms = components.range_seconds * 1000;

    //     // Convert query params to ms
    //     let start_ms = Self::convert_query_time_to_data_time(start);
    //     let end_ms = Self::convert_query_time_to_data_time(end);
    //     let step_ms = (step * 1000.0) as u64;

    //     if step_ms == 0 || start_ms >= end_ms {
    //         warn!(
    //             "Sketch range query: invalid params step_ms={}, start_ms={}, end_ms={}",
    //             step_ms, start_ms, end_ms
    //         );
    //         return None;
    //     }

    //     // Get all matching series labels
    //     let series_labels = ps.matching_series_labels(&components.metric);
    //     if series_labels.is_empty() {
    //         debug!(
    //             "Sketch range query: no matching series for {}, falling through",
    //             components.metric
    //         );
    //         return None;
    //     }

    //     info!(
    //         "Sketch range query: {}({}) over [{}, {}] step {} with {} series",
    //         components.func_name,
    //         components.metric,
    //         start_ms,
    //         end_ms,
    //         step_ms,
    //         series_labels.len()
    //     );

    //     // For each matching series, iterate over time steps
    //     let mut range_elements: Vec<RangeVectorElement> = Vec::new();

    //     for series_label in &series_labels {
    //         let labels = KeyByLabelValues::new_with_labels(vec![series_label.clone()]);
    //         let mut element = RangeVectorElement::new(labels);

    //         let mut current_time = start_ms;
    //         while current_time <= end_ms {
    //             let step_end = current_time;
    //             let step_start = step_end.saturating_sub(range_ms);

    //             match ps.eval(
    //                 &components.func_name,
    //                 series_label,
    //                 components.args,
    //                 step_start,
    //                 step_end,
    //             ) {
    //                 Ok(value) => element.add_sample(current_time, value),
    //                 Err(e) => {
    //                     debug!(
    //                         "Sketch range query: eval failed for {} at t={}: {}",
    //                         series_label, current_time, e
    //                     );
    //                 }
    //             }

    //             current_time += step_ms;
    //         }

    //         if !element.samples.is_empty() {
    //             range_elements.push(element);
    //         }
    //     }

    //     if range_elements.is_empty() {
    //         debug!(
    //             "Sketch range query: all series produced empty results for {}({})",
    //             components.func_name, components.metric
    //         );
    //         ps_metrics::SKETCH_QUERIES_TOTAL
    //             .with_label_values(&["miss"])
    //             .inc();
    //         return None;
    //     }

    //     ps_metrics::SKETCH_QUERIES_TOTAL
    //         .with_label_values(&["hit"])
    //         .inc();
    //     ps_metrics::SKETCH_QUERY_DURATION.observe(eval_start.elapsed().as_secs_f64());

    //     let output_labels = KeyByLabelNames::new(vec!["__name__".to_string()]);
    //     Some((output_labels, QueryResult::matrix(range_elements)))
    // }

    /// Execute the range query pipeline
    fn execute_range_query_pipeline(
        &self,
        context: &RangeQueryExecutionContext,
    ) -> Result<Vec<crate::engines::query_result::RangeVectorElement>, String> {
        use crate::engines::query_result::RangeVectorElement;
        use crate::engines::window_merger::create_window_merger;

        // Step 1: Fetch all data needed for the entire range
        let all_data = self.execute_store_query(&context.base.store_plan.values_query)?;

        if all_data.is_empty() {
            return Err(format!("No data found for metric: {}", context.base.metric));
        }

        debug!(
            "Range query: fetched {} keys, {} total buckets",
            all_data.len(),
            all_data.values().map(|v| v.len()).sum::<usize>()
        );

        let mut results: HashMap<KeyByLabelValues, RangeVectorElement> = HashMap::new();

        // Determine accumulator type for merger selection
        let accumulator_type = &context.base.agg_info.aggregation_type_for_value;

        // Calculate step parameters
        let step_ms = context.range_params.step;
        let start_ms = context.range_params.start;
        let end_ms = context.range_params.end;
        let buckets_per_step = context.buckets_per_step;
        let lookback_bucket_count = context.lookback_bucket_count;

        let window_mode = if buckets_per_step <= lookback_bucket_count {
            "sliding (slide <= size)"
        } else {
            "hopping (slide > size)"
        };
        debug!(
            "Range query params: start={}, end={}, step_ms={}, tumbling_window_ms={}, \
             buckets_per_step (slide)={}, lookback_bucket_count (size)={}, mode={}",
            start_ms,
            end_ms,
            step_ms,
            context.tumbling_window_ms,
            buckets_per_step,
            lookback_bucket_count,
            window_mode
        );

        // Process each key independently
        for (key_opt, timestamped_buckets) in &all_data {
            let key = match key_opt {
                Some(k) => k.clone(),
                None => continue, // Skip None keys for now
            };

            // Build lookup: bucket_start_timestamp -> bucket for O(1) access
            let bucket_map: HashMap<u64, &dyn AggregateCore> = timestamped_buckets
                .iter()
                .map(|((start, _), bucket)| (*start, bucket.as_ref()))
                .collect();

            debug!(
                "Key {:?}: built bucket_map with {} entries, timestamps: {:?}",
                key,
                bucket_map.len(),
                bucket_map.keys().collect::<Vec<_>>()
            );

            // Create result element for this key
            let mut element = RangeVectorElement::new(key.clone());

            // Calculate window parameters
            let tumbling_window_ms = context.tumbling_window_ms;
            let lookback_ms = (lookback_bucket_count as u64) * tumbling_window_ms;

            debug!(
                "Key {:?}: range [{}, {}], step={}, lookback_ms={}, tumbling_window_ms={}",
                key, start_ms, end_ms, step_ms, lookback_ms, tumbling_window_ms
            );

            // Iterate by OUTPUT timestamp, not by bucket index
            let mut current_time = start_ms;
            while current_time <= end_ms {
                // Window covers [current_time - lookback_ms, current_time)
                // This means we look at buckets that START within this range
                let window_start = current_time.saturating_sub(lookback_ms);

                // Collect all AVAILABLE buckets in this window (skip missing ones)
                let mut window_buckets: Vec<Box<dyn AggregateCore>> = Vec::new();

                let mut t = window_start;
                while t < current_time {
                    if let Some(bucket) = bucket_map.get(&t) {
                        window_buckets.push((*bucket).clone_boxed_core());
                    }
                    // If bucket missing at timestamp t, just skip it (partial data is okay)
                    t += tumbling_window_ms;
                }

                if !window_buckets.is_empty() {
                    // Merge available buckets
                    let mut merger = create_window_merger(*accumulator_type);
                    merger.initialize(window_buckets);

                    match merger.get_merged() {
                        Ok(merged) => {
                            // Query statistic and emit sample at current_time
                            match self.query_precompute_for_statistic(
                                merged.as_ref(),
                                &context.base.metadata.statistic_to_compute,
                                &Some(key.clone()),
                                &context.base.metadata.query_kwargs,
                            ) {
                                Ok(value) => {
                                    debug!(
                                        "Key {:?}: emitting sample (t={}, value={})",
                                        key, current_time, value
                                    );
                                    element.add_sample(current_time, value);
                                }
                                Err(e) => {
                                    debug!(
                                        "Failed to query statistic at t={} for key {:?}: {}",
                                        current_time, key, e
                                    );
                                }
                            }
                        }
                        Err(e) => {
                            debug!(
                                "Failed to get merged result at t={} for key {:?}: {}",
                                current_time, key, e
                            );
                        }
                    }
                } else {
                    // No data at all for this window - skip sample
                    debug!(
                        "Key {:?}: skipping sample at {} - no data in window [{}, {})",
                        key, current_time, window_start, current_time
                    );
                }

                current_time += step_ms;
            }

            debug!(
                "Key {:?}: finished with {} samples",
                key,
                element.samples.len()
            );

            // Only include keys with samples
            if !element.samples.is_empty() {
                results.insert(key, element);
            }
        }

        // Convert to Vec
        Ok(results.into_values().collect())
    }
}

#[cfg(test)]
mod singleflight_tests {
    use super::{InstantQueryFlightKey, QueryExecutionLimiter, SingleFlight, SnapshotResultCache};
    use crate::engines::query_result::QueryResult;
    use promql_utilities::data_model::KeyByLabelNames;
    use std::sync::atomic::{AtomicUsize, Ordering};
    use std::sync::{Arc, Barrier, Condvar, Mutex};
    use std::thread;
    use std::time::{Duration, Instant};

    struct CloneProbe {
        clones: Arc<AtomicUsize>,
    }

    impl Clone for CloneProbe {
        fn clone(&self) -> Self {
            self.clones.fetch_add(1, Ordering::SeqCst);
            Self {
                clones: Arc::clone(&self.clones),
            }
        }
    }

    #[test]
    fn concurrent_identical_operations_execute_once() {
        const REQUESTS: usize = 8;
        let singleflight = Arc::new(SingleFlight::<&'static str, usize>::new());
        let starts = Arc::new(AtomicUsize::new(0));
        let start_together = Arc::new(Barrier::new(REQUESTS + 1));
        let release = Arc::new((Mutex::new(false), Condvar::new()));

        let handles = (0..REQUESTS)
            .map(|_| {
                let singleflight = Arc::clone(&singleflight);
                let starts = Arc::clone(&starts);
                let start_together = Arc::clone(&start_together);
                let release = Arc::clone(&release);
                thread::spawn(move || {
                    start_together.wait();
                    singleflight
                        .run("same-query-and-time", || {
                            starts.fetch_add(1, Ordering::SeqCst);
                            let (lock, ready) = &*release;
                            let mut released = lock.lock().unwrap();
                            while !*released {
                                released = ready.wait(released).unwrap();
                            }
                            42
                        })
                        .0
                })
            })
            .collect::<Vec<_>>();

        start_together.wait();
        let deadline = Instant::now() + Duration::from_secs(2);
        while singleflight.stats().1 != (REQUESTS - 1) as u64 {
            assert!(Instant::now() < deadline, "duplicate requests did not join");
            thread::yield_now();
        }

        let (lock, ready) = &*release;
        *lock.lock().unwrap() = true;
        ready.notify_all();

        for handle in handles {
            assert_eq!(handle.join().unwrap(), 42);
        }
        assert_eq!(starts.load(Ordering::SeqCst), 1);
        assert_eq!(singleflight.stats(), (1, (REQUESTS - 1) as u64));
    }

    #[test]
    fn completed_operations_are_not_cached() {
        let singleflight = SingleFlight::<&'static str, usize>::new();
        let executions = AtomicUsize::new(0);

        for expected in 1..=2 {
            let (value, joined) = singleflight.run("same-query-and-time", || {
                executions.fetch_add(1, Ordering::SeqCst) + 1
            });
            assert_eq!(value, expected);
            assert!(!joined);
        }

        assert_eq!(executions.load(Ordering::SeqCst), 2);
        assert_eq!(singleflight.stats(), (2, 0));
    }

    #[test]
    fn uncontended_operation_does_not_clone_its_result() {
        let singleflight = SingleFlight::<&'static str, CloneProbe>::new();
        let clones = Arc::new(AtomicUsize::new(0));
        let (value, joined) = singleflight.run("only-request", || CloneProbe {
            clones: Arc::clone(&clones),
        });

        assert!(!joined);
        assert_eq!(clones.load(Ordering::SeqCst), 0);
        drop(value);
    }

    #[test]
    fn snapshot_cache_reuses_only_the_current_store_revision() {
        let cache = SnapshotResultCache::new();
        let key_v1 = InstantQueryFlightKey {
            query: "SELECT 1".into(),
            time_bits: 0,
            data_revision: 1,
        };
        let value = (KeyByLabelNames::empty(), QueryResult::vector(Vec::new(), 0));
        cache.insert(key_v1.clone(), value.clone());
        assert!(cache.get(&key_v1).is_some());

        let key_v2 = InstantQueryFlightKey {
            data_revision: 2,
            ..key_v1.clone()
        };
        assert!(cache.get(&key_v2).is_none());
        cache.insert(key_v2.clone(), value);
        assert!(cache.get(&key_v2).is_some());

        // A request that began before the new revision cannot roll the cache
        // backward or evict the current snapshot.
        assert!(cache.get(&key_v1).is_none());
        assert!(cache.get(&key_v2).is_some());
    }

    #[test]
    fn execution_limiter_bounds_distinct_leaders() {
        const REQUESTS: usize = 6;
        const LIMIT: usize = 2;
        let limiter = Arc::new(QueryExecutionLimiter::new(LIMIT));
        let start_together = Arc::new(Barrier::new(REQUESTS + 1));
        let active = Arc::new(AtomicUsize::new(0));
        let maximum = Arc::new(AtomicUsize::new(0));

        let handles = (0..REQUESTS)
            .map(|_| {
                let limiter = Arc::clone(&limiter);
                let start_together = Arc::clone(&start_together);
                let active = Arc::clone(&active);
                let maximum = Arc::clone(&maximum);
                thread::spawn(move || {
                    start_together.wait();
                    let _permit = limiter.acquire();
                    let now_active = active.fetch_add(1, Ordering::SeqCst) + 1;
                    maximum.fetch_max(now_active, Ordering::SeqCst);
                    thread::sleep(Duration::from_millis(20));
                    active.fetch_sub(1, Ordering::SeqCst);
                })
            })
            .collect::<Vec<_>>();

        start_together.wait();
        for handle in handles {
            handle.join().unwrap();
        }
        assert_eq!(maximum.load(Ordering::SeqCst), LIMIT);
    }
}

#[cfg(test)]
mod lifted_predicate_tests {
    use super::{
        apply_lifted_literal_residual, combine_outer_and_inner_key, lifted_outer_group_constraints,
        KeyByLabelNames, KeyByLabelValues,
    };
    use std::collections::HashMap;

    #[test]
    fn filters_and_projects_internal_resource_dimension() {
        let results = HashMap::from([
            (
                Some(KeyByLabelValues::new_with_labels(vec![
                    "65001".into(),
                    "10.0.0.0/8".into(),
                ])),
                7.0,
            ),
            (
                Some(KeyByLabelValues::new_with_labels(vec![
                    "65001".into(),
                    "192.0.2.0/24".into(),
                ])),
                11.0,
            ),
        ]);

        let projected = apply_lifted_literal_residual(
            results,
            "collector = 'rrc00' AND prefix = '192.0.2.0/24'",
            &KeyByLabelNames::new(vec!["peer_asn".into(), "prefix".into()]),
            &KeyByLabelNames::empty(),
            &KeyByLabelNames::new(vec!["peer_asn".into()]),
        )
        .unwrap();

        assert_eq!(projected.len(), 1);
        assert_eq!(
            projected.get(&Some(KeyByLabelValues::new_with_labels(vec![
                "65001".into()
            ]))),
            Some(&11.0)
        );
    }

    #[test]
    fn identifies_only_physical_outer_group_predicates_for_pushdown() {
        let constraints = lifted_outer_group_constraints(
            "collector = 'rrc00' AND origin_as = '16509' AND prefix = '192.0.2.0/24'",
            &KeyByLabelNames::new(vec!["origin_as".into(), "peer_asn".into()]),
        );
        assert_eq!(constraints, vec![(0, "16509".into())]);
    }

    #[test]
    fn maps_terminal_as_path_filter_to_physical_origin_dimension() {
        let constraints = lifted_outer_group_constraints(
            "collector = 'rrc00' AND match(as_path, '(^| )7018$')",
            &KeyByLabelNames::new(vec!["origin_as".into()]),
        );
        assert_eq!(constraints, vec![(0, "7018".into())]);
    }

    #[test]
    fn keyed_results_preserve_outer_group_before_inner_key() {
        let outer = Some(KeyByLabelValues::new_with_labels(vec![
            "192.0.2.0/24".into()
        ]));
        let inner = KeyByLabelValues::new_with_labels(vec!["65001".into()]);
        assert_eq!(
            combine_outer_and_inner_key(&outer, &inner).labels,
            vec!["192.0.2.0/24", "65001"]
        );
    }

    #[test]
    fn keeps_resource_dimension_when_the_query_selected_it() {
        let key = KeyByLabelValues::new_with_labels(vec!["192.0.2.0/24".into()]);
        let projected = apply_lifted_literal_residual(
            HashMap::from([(Some(key.clone()), 3.0)]),
            "prefix = '192.0.2.0/24'",
            &KeyByLabelNames::new(vec!["prefix".into()]),
            &KeyByLabelNames::empty(),
            &KeyByLabelNames::new(vec!["prefix".into()]),
        )
        .unwrap();
        assert_eq!(projected.get(&Some(key)), Some(&3.0));
    }

    #[test]
    fn filters_an_existing_aggregated_resource_dimension() {
        let wanted = KeyByLabelValues::new_with_labels(vec!["192.0.2.0/24".into()]);
        let projected = apply_lifted_literal_residual(
            HashMap::from([
                (
                    Some(KeyByLabelValues::new_with_labels(vec!["10.0.0.0/8".into()])),
                    2.0,
                ),
                (Some(wanted.clone()), 5.0),
            ]),
            "prefix = '192.0.2.0/24'",
            &KeyByLabelNames::empty(),
            &KeyByLabelNames::new(vec!["prefix".into()]),
            &KeyByLabelNames::new(vec!["prefix".into()]),
        )
        .unwrap();
        assert_eq!(projected, HashMap::from([(Some(wanted), 5.0)]));
    }

    #[test]
    fn projects_duplicate_physical_grouping_but_keeps_aggregated_output() {
        let projected = apply_lifted_literal_residual(
            HashMap::from([(
                Some(KeyByLabelValues::new_with_labels(vec![
                    "192.0.2.0/24".into(),
                    "192.0.2.0/24".into(),
                ])),
                9.0,
            )]),
            "prefix = '192.0.2.0/24'",
            &KeyByLabelNames::new(vec!["prefix".into()]),
            &KeyByLabelNames::new(vec!["prefix".into()]),
            &KeyByLabelNames::new(vec!["prefix".into()]),
        )
        .unwrap();
        assert_eq!(
            projected.get(&Some(KeyByLabelValues::new_with_labels(vec![
                "192.0.2.0/24".into()
            ]))),
            Some(&9.0)
        );
    }
}

#[cfg(test)]
mod range_query_tests {
    use crate::data_model::{AggregateCore, AggregationType, KeyByLabelValues, SerializableToSink};
    use crate::engines::window_merger::NaiveMerger;
    use serde_json::Value;
    use std::any::Any;

    /// Mock accumulator that stores a unique ID to detect stale window reuse
    #[derive(Clone, Debug)]
    struct MockBucketAccumulator {
        bucket_id: u64,
        value: f64,
    }

    impl MockBucketAccumulator {
        fn new(bucket_id: u64, value: f64) -> Self {
            Self { bucket_id, value }
        }
    }

    impl SerializableToSink for MockBucketAccumulator {
        fn serialize_to_json(&self) -> Value {
            serde_json::json!({"bucket_id": self.bucket_id, "value": self.value})
        }

        fn serialize_to_bytes(&self) -> Vec<u8> {
            format!("{}:{}", self.bucket_id, self.value).into_bytes()
        }
    }

    impl AggregateCore for MockBucketAccumulator {
        fn clone_boxed_core(&self) -> Box<dyn AggregateCore> {
            Box::new(self.clone())
        }

        fn type_name(&self) -> &'static str {
            "MockBucketAccumulator"
        }

        fn as_any(&self) -> &dyn Any {
            self
        }

        fn merge_with(
            &self,
            other: &dyn AggregateCore,
        ) -> Result<Box<dyn AggregateCore>, Box<dyn std::error::Error + Send + Sync>> {
            if let Some(other_mock) = other.as_any().downcast_ref::<MockBucketAccumulator>() {
                // Sum values, keep max bucket_id to track which buckets are in window
                Ok(Box::new(MockBucketAccumulator::new(
                    self.bucket_id.max(other_mock.bucket_id),
                    self.value + other_mock.value,
                )))
            } else {
                Err("Cannot merge with different accumulator type".into())
            }
        }

        fn get_accumulator_type(&self) -> AggregationType {
            AggregationType::Sum
        }

        fn get_keys(&self) -> Option<Vec<KeyByLabelValues>> {
            None
        }

        fn query_statistic(
            &self,
            _statistic: promql_utilities::query_logics::enums::Statistic,
            _key: &Option<KeyByLabelValues>,
            _query_kwargs: &std::collections::HashMap<String, String>,
        ) -> Result<f64, Box<dyn std::error::Error + Send + Sync>> {
            Err("MockBucketAccumulator does not support query_statistic".into())
        }
    }

    /// Simulates the sliding window loop from execute_range_query_pipeline
    /// Returns: Vec of (timestamp, merged_value, max_bucket_id_in_window)
    fn simulate_sliding_window(
        buckets: Vec<Box<dyn AggregateCore>>,
        lookback_bucket_count: usize,
        buckets_per_step: usize,
        start_ms: u64,
        end_ms: u64,
        step_ms: u64,
    ) -> Vec<(u64, f64, u64)> {
        use crate::engines::window_merger::WindowMerger;

        let mut results = Vec::new();

        if buckets.len() < lookback_bucket_count {
            return results;
        }

        let mut merger = NaiveMerger::new();

        // Initialize with first window
        let initial_window: Vec<_> = buckets[0..lookback_bucket_count]
            .iter()
            .map(|b| b.clone_boxed_core())
            .collect();
        merger.initialize(initial_window);

        let mut bucket_index = lookback_bucket_count;
        let mut current_time = start_ms;

        while current_time <= end_ms {
            // Query current window
            if let Ok(merged) = merger.get_merged() {
                if let Some(mock) = merged.as_any().downcast_ref::<MockBucketAccumulator>() {
                    results.push((current_time, mock.value, mock.bucket_id));
                }
            }

            // Slide window for next step
            current_time += step_ms;

            if current_time <= end_ms {
                if bucket_index + buckets_per_step <= buckets.len() {
                    let new_buckets: Vec<_> = buckets
                        [bucket_index..bucket_index + buckets_per_step]
                        .iter()
                        .map(|b| b.clone_boxed_core())
                        .collect();
                    merger.slide(buckets_per_step, new_buckets);
                    bucket_index += buckets_per_step;
                } else {
                    // Not enough buckets to continue - stop to avoid stale data
                    break;
                }
            }
        }

        results
    }

    /// Simulates sliding window with proper timestamp alignment for missing data.
    /// This accounts for the scenario where the store returns fewer buckets than
    /// expected because data is missing at the start of the query range.
    ///
    /// # Arguments
    /// * `expected_bucket_count` - How many buckets we would have if data was complete
    fn simulate_sliding_window_with_alignment(
        buckets: Vec<Box<dyn AggregateCore>>,
        lookback_bucket_count: usize,
        buckets_per_step: usize,
        start_ms: u64,
        end_ms: u64,
        step_ms: u64,
        expected_bucket_count: usize,
    ) -> Vec<(u64, f64, u64)> {
        use crate::engines::window_merger::WindowMerger;

        let mut results = Vec::new();

        // Check if we have enough buckets for at least one window
        if buckets.len() < lookback_bucket_count {
            return results;
        }

        // Calculate missing data offset
        let missing_buckets = expected_bucket_count.saturating_sub(buckets.len());
        let tumbling_window_ms = step_ms / (buckets_per_step as u64);

        // First valid sample is offset by missing buckets (data missing at the start)
        let first_valid_sample_ms = start_ms + (missing_buckets as u64) * tumbling_window_ms;

        // Round up to step boundary if needed
        let first_sample_ms = if first_valid_sample_ms <= start_ms {
            start_ms
        } else {
            let offset = first_valid_sample_ms - start_ms;
            if offset.is_multiple_of(step_ms) {
                first_valid_sample_ms
            } else {
                start_ms + ((offset / step_ms) + 1) * step_ms
            }
        };

        // When we have missing buckets at the start, we need to figure out where to
        // start reading from the available buckets. The missing buckets are conceptually
        // at the beginning, so we start reading from the first available bucket.
        //
        // However, if we rounded up to a step boundary, we may need to skip some
        // additional buckets from what we have.
        let extra_offset_ms = first_sample_ms.saturating_sub(first_valid_sample_ms);
        let extra_buckets_to_skip = (extra_offset_ms / tumbling_window_ms) as usize;

        // Check if we have enough data for at least one window after any extra skip
        if extra_buckets_to_skip + lookback_bucket_count > buckets.len() {
            return results;
        }

        let mut merger = NaiveMerger::new();

        // Initialize with window at adjusted position
        let initial_window: Vec<_> = buckets
            [extra_buckets_to_skip..extra_buckets_to_skip + lookback_bucket_count]
            .iter()
            .map(|b| b.clone_boxed_core())
            .collect();
        merger.initialize(initial_window);

        let mut bucket_index = extra_buckets_to_skip + lookback_bucket_count;
        let mut current_time = first_sample_ms;

        while current_time <= end_ms {
            // Query current window
            if let Ok(merged) = merger.get_merged() {
                if let Some(mock) = merged.as_any().downcast_ref::<MockBucketAccumulator>() {
                    results.push((current_time, mock.value, mock.bucket_id));
                }
            }

            // Slide window for next step
            current_time += step_ms;

            if current_time <= end_ms {
                if bucket_index + buckets_per_step <= buckets.len() {
                    let new_buckets: Vec<_> = buckets
                        [bucket_index..bucket_index + buckets_per_step]
                        .iter()
                        .map(|b| b.clone_boxed_core())
                        .collect();
                    merger.slide(buckets_per_step, new_buckets);
                    bucket_index += buckets_per_step;
                } else {
                    break;
                }
            }
        }

        results
    }

    #[test]
    fn test_sliding_window_sufficient_buckets() {
        // Setup: 7 buckets, lookback=5, step=1
        // Should produce 3 valid samples
        let buckets: Vec<Box<dyn AggregateCore>> = (0..7)
            .map(|i| Box::new(MockBucketAccumulator::new(i, 10.0)) as Box<dyn AggregateCore>)
            .collect();

        let results = simulate_sliding_window(
            buckets, 5,    // lookback_bucket_count
            1,    // buckets_per_step
            1000, // start_ms
            3000, // end_ms (3 steps: 1000, 2000, 3000)
            1000, // step_ms
        );

        assert_eq!(results.len(), 3, "Should produce 3 samples");

        // Window 1: buckets [0,1,2,3,4], max_id=4, value=50
        assert_eq!(results[0], (1000, 50.0, 4));
        // Window 2: buckets [1,2,3,4,5], max_id=5, value=50
        assert_eq!(results[1], (2000, 50.0, 5));
        // Window 3: buckets [2,3,4,5,6], max_id=6, value=50
        assert_eq!(results[2], (3000, 50.0, 6));
    }

    #[test]
    fn test_sliding_window_insufficient_buckets_stops_early() {
        // 6 buckets, lookback=5, step=1
        // Requesting 3 timestamps but only have data for 2
        // Should stop early rather than produce stale samples
        let buckets: Vec<Box<dyn AggregateCore>> = (0..6)
            .map(|i| Box::new(MockBucketAccumulator::new(i, 10.0)) as Box<dyn AggregateCore>)
            .collect();

        let results = simulate_sliding_window(
            buckets, 5,    // lookback_bucket_count
            1,    // buckets_per_step
            1000, // start_ms
            3000, // end_ms (requests 3 steps: 1000, 2000, 3000)
            1000, // step_ms
        );

        println!("Results: {:?}", results);

        // Should only produce 2 valid samples (not 3 with stale data)
        assert_eq!(
            results.len(),
            2,
            "Should only produce 2 samples when data is insufficient for 3rd"
        );

        // Window 1: buckets [0,1,2,3,4], max_id=4
        assert_eq!(results[0], (1000, 50.0, 4));
        // Window 2: buckets [1,2,3,4,5], max_id=5
        assert_eq!(results[1], (2000, 50.0, 5));
        // No window 3 - not enough buckets to slide
    }

    #[test]
    fn test_sliding_window_exactly_enough_buckets() {
        // 5 buckets, lookback=5, step=1
        // Should produce exactly 1 sample (initial window only, can't slide)
        let buckets: Vec<Box<dyn AggregateCore>> = (0..5)
            .map(|i| Box::new(MockBucketAccumulator::new(i, 10.0)) as Box<dyn AggregateCore>)
            .collect();

        let results = simulate_sliding_window(
            buckets, 5,    // lookback_bucket_count
            1,    // buckets_per_step
            1000, // start_ms
            3000, // end_ms
            1000, // step_ms
        );

        println!("Results with exactly enough buckets: {:?}", results);

        // Should produce only 1 sample - can't slide without more buckets
        assert_eq!(results.len(), 1, "Should produce exactly 1 sample");
        assert_eq!(results[0], (1000, 50.0, 4));
    }

    #[test]
    fn test_sliding_window_multi_bucket_step() {
        // 10 buckets, lookback=4, step=2 buckets at a time
        // Should produce samples at positions requiring new data
        let buckets: Vec<Box<dyn AggregateCore>> = (0..10)
            .map(|i| Box::new(MockBucketAccumulator::new(i, 10.0)) as Box<dyn AggregateCore>)
            .collect();

        let results = simulate_sliding_window(
            buckets, 4,    // lookback_bucket_count
            2,    // buckets_per_step (slide 2 at a time)
            1000, // start_ms
            4000, // end_ms (4 steps)
            1000, // step_ms
        );

        // Initial: [0,1,2,3], max_id=3
        // After slide 1: [2,3,4,5], max_id=5
        // After slide 2: [4,5,6,7], max_id=7
        // After slide 3: [6,7,8,9], max_id=9
        assert_eq!(results.len(), 4, "Should produce 4 samples");
        assert_eq!(results[0].2, 3, "Window 1 max_id should be 3");
        assert_eq!(results[1].2, 5, "Window 2 max_id should be 5");
        assert_eq!(results[2].2, 7, "Window 3 max_id should be 7");
        assert_eq!(results[3].2, 9, "Window 4 max_id should be 9");
    }

    #[test]
    fn test_sliding_window_missing_data_at_start_aligns_timestamps() {
        // Scenario: Query requests timestamps 1000, 2000, 3000
        // But only 5 buckets exist (enough for 1 sample), not 7 (for 3 samples)
        // lookback=5, step=1 bucket
        // Expected buckets for [1000, 3000]: 7 (5 for first window + 2 steps)
        // Actual buckets: 5 (missing 2 at start)
        // Missing 2 buckets = 2000ms offset
        // First valid sample at: 1000 + 2000 = 3000ms

        let buckets: Vec<Box<dyn AggregateCore>> = (0..5)
            .map(|i| Box::new(MockBucketAccumulator::new(i, 10.0)) as Box<dyn AggregateCore>)
            .collect();

        let results = simulate_sliding_window_with_alignment(
            buckets, 5,    // lookback_bucket_count
            1,    // buckets_per_step
            1000, // start_ms
            3000, // end_ms
            1000, // step_ms
            7,    // expected_bucket_count for full range
        );

        // Should have 1 sample at timestamp 3000, NOT at 1000
        assert_eq!(results.len(), 1, "Should produce 1 sample");
        assert_eq!(results[0].0, 3000, "Sample should be at t=3000, not t=1000");
    }

    #[test]
    fn test_sliding_window_missing_data_rounds_to_step_boundary() {
        // Query: start=0, end=6000, step=2000 (timestamps: 0, 2000, 4000, 6000)
        // Lookback: 4 buckets, step: 2 buckets
        // Expected buckets: 4 + 6 = 10 buckets for full range
        // Actual: 7 buckets (missing 3 at start)
        // Missing 3 buckets = 3000ms offset
        // First valid sample time = 0 + 3000 = 3000ms
        // But 3000 is not on step boundary, so round UP to 4000ms

        let buckets: Vec<Box<dyn AggregateCore>> = (0..7)
            .map(|i| Box::new(MockBucketAccumulator::new(i, 10.0)) as Box<dyn AggregateCore>)
            .collect();

        let results = simulate_sliding_window_with_alignment(
            buckets, 4,    // lookback_bucket_count
            2,    // buckets_per_step (2000ms step / 1000ms tumbling = 2)
            0,    // start_ms
            6000, // end_ms
            2000, // step_ms
            10,   // expected_bucket_count
        );

        // First sample at 4000 (rounded up from 3000), second at 6000
        assert_eq!(results.len(), 2, "Should produce 2 samples");
        assert_eq!(results[0].0, 4000, "First sample at step boundary 4000");
        assert_eq!(results[1].0, 6000, "Second sample at 6000");
    }

    #[test]
    fn test_sliding_window_full_data_starts_at_query_start() {
        // All data present - should behave same as before (start at start_ms)
        // lookback=5, step=1, query [1000, 3000] = 3 samples
        // Expected buckets: 7, Actual: 7 (no missing data)

        let buckets: Vec<Box<dyn AggregateCore>> = (0..7)
            .map(|i| Box::new(MockBucketAccumulator::new(i, 10.0)) as Box<dyn AggregateCore>)
            .collect();

        let results = simulate_sliding_window_with_alignment(
            buckets, 5,    // lookback_bucket_count
            1,    // buckets_per_step
            1000, // start_ms
            3000, // end_ms
            1000, // step_ms
            7,    // expected_bucket_count (matches actual - no missing data)
        );

        assert_eq!(results.len(), 3, "Should produce 3 samples");
        assert_eq!(results[0].0, 1000, "First sample at query start");
        assert_eq!(results[1].0, 2000);
        assert_eq!(results[2].0, 3000);
    }

    #[test]
    fn test_sliding_window_insufficient_data_for_any_window_returns_empty() {
        // lookback=5 but only 3 buckets - can't form even one window
        let buckets: Vec<Box<dyn AggregateCore>> = (0..3)
            .map(|i| Box::new(MockBucketAccumulator::new(i, 10.0)) as Box<dyn AggregateCore>)
            .collect();

        let results = simulate_sliding_window_with_alignment(
            buckets, 5, // lookback_bucket_count (need 5, have 3)
            1, 1000, 5000, 1000, 9,
        );

        assert_eq!(
            results.len(),
            0,
            "No samples when insufficient data for any window"
        );
    }

    // ============================================================================
    // Tests for timestamp-based lookup implementation (handles gaps in data)
    // ============================================================================

    /// Simulates the timestamp-based lookup approach from execute_range_query_pipeline.
    /// This is the new implementation that handles gaps in data correctly.
    ///
    /// # Arguments
    /// * `timestamped_buckets` - Vec of (bucket_start_timestamp, bucket)
    /// * `lookback_bucket_count` - Number of buckets in each window
    /// * `tumbling_window_ms` - Duration of each tumbling window bucket
    /// * `start_ms` - Query start time
    /// * `end_ms` - Query end time
    /// * `step_ms` - Step between output samples
    ///
    /// # Returns
    /// Vec of (timestamp, merged_value, max_bucket_id_in_window)
    fn simulate_timestamp_based_lookup(
        timestamped_buckets: Vec<(u64, Box<dyn AggregateCore>)>,
        lookback_bucket_count: usize,
        tumbling_window_ms: u64,
        start_ms: u64,
        end_ms: u64,
        step_ms: u64,
    ) -> Vec<(u64, f64, u64)> {
        use crate::engines::window_merger::WindowMerger;
        use std::collections::HashMap;

        let mut results = Vec::new();

        // Build lookup: bucket_start_timestamp -> bucket for O(1) access
        let bucket_map: HashMap<u64, &Box<dyn AggregateCore>> = timestamped_buckets
            .iter()
            .map(|(start, bucket)| (*start, bucket))
            .collect();

        let lookback_ms = (lookback_bucket_count as u64) * tumbling_window_ms;

        // Iterate by OUTPUT timestamp, not by bucket index
        let mut current_time = start_ms;
        while current_time <= end_ms {
            // Window covers [current_time - lookback_ms, current_time)
            let window_start = current_time.saturating_sub(lookback_ms);

            // Collect all AVAILABLE buckets in this window (skip missing ones)
            let mut window_buckets: Vec<Box<dyn AggregateCore>> = Vec::new();

            let mut t = window_start;
            while t < current_time {
                if let Some(bucket) = bucket_map.get(&t) {
                    window_buckets.push((*bucket).clone_boxed_core());
                }
                t += tumbling_window_ms;
            }

            if !window_buckets.is_empty() {
                // Merge available buckets
                let mut merger = NaiveMerger::new();
                merger.initialize(window_buckets);

                if let Ok(merged) = merger.get_merged() {
                    if let Some(mock) = merged.as_any().downcast_ref::<MockBucketAccumulator>() {
                        results.push((current_time, mock.value, mock.bucket_id));
                    }
                }
            }
            // If no buckets available, skip this sample (no entry in results)

            current_time += step_ms;
        }

        results
    }

    #[test]
    fn test_timestamp_lookup_missing_data_at_start() {
        // Scenario: Query range [1000, 5000] with step=1000, lookback=3 buckets
        // Tumbling window = 1000ms
        // Expected buckets for full window coverage starting at t=1000:
        //   - t=1000 needs buckets at -2000, -1000, 0 (before query range)
        // But data only exists at t=3000, 4000, 5000
        //
        // Sample at t=1000: window [1000-3000, 1000) = [-2000, 1000) -> no buckets -> skip
        // Sample at t=2000: window [2000-3000, 2000) = [-1000, 2000) -> no buckets -> skip
        // Sample at t=3000: window [3000-3000, 3000) = [0, 3000) -> no buckets -> skip
        // Sample at t=4000: window [4000-3000, 4000) = [1000, 4000) -> bucket at 3000 -> emit
        // Sample at t=5000: window [5000-3000, 5000) = [2000, 5000) -> buckets at 3000, 4000 -> emit

        let timestamped_buckets: Vec<(u64, Box<dyn AggregateCore>)> = vec![
            (3000, Box::new(MockBucketAccumulator::new(3, 10.0))),
            (4000, Box::new(MockBucketAccumulator::new(4, 10.0))),
            (5000, Box::new(MockBucketAccumulator::new(5, 10.0))),
        ];

        let results = simulate_timestamp_based_lookup(
            timestamped_buckets,
            3,    // lookback_bucket_count
            1000, // tumbling_window_ms
            1000, // start_ms
            5000, // end_ms
            1000, // step_ms
        );

        // Should skip samples at 1000, 2000, 3000 (no data in window)
        // Should emit samples at 4000 (partial data) and 5000 (partial data)
        assert_eq!(
            results.len(),
            2,
            "Should produce 2 samples (skipping early ones with no data)"
        );
        assert_eq!(results[0].0, 4000, "First sample at t=4000");
        assert_eq!(results[0].1, 10.0, "Value at t=4000 (1 bucket)");
        assert_eq!(results[1].0, 5000, "Second sample at t=5000");
        assert_eq!(results[1].1, 20.0, "Value at t=5000 (2 buckets merged)");
    }

    #[test]
    fn test_timestamp_lookup_missing_data_in_middle() {
        // Scenario: Buckets at t=1000, 2000, 4000, 5000 (missing t=3000)
        // Query range [4000, 6000], step=1000, lookback=3 buckets
        // Tumbling window = 1000ms
        //
        // Sample at t=4000: window [1000, 4000) -> buckets at 1000, 2000 (missing 3000) -> 2 buckets
        // Sample at t=5000: window [2000, 5000) -> buckets at 2000, 4000 (missing 3000) -> 2 buckets
        // Sample at t=6000: window [3000, 6000) -> buckets at 4000, 5000 (missing 3000) -> 2 buckets

        let timestamped_buckets: Vec<(u64, Box<dyn AggregateCore>)> = vec![
            (1000, Box::new(MockBucketAccumulator::new(1, 10.0))),
            (2000, Box::new(MockBucketAccumulator::new(2, 10.0))),
            // Missing bucket at 3000
            (4000, Box::new(MockBucketAccumulator::new(4, 10.0))),
            (5000, Box::new(MockBucketAccumulator::new(5, 10.0))),
        ];

        let results = simulate_timestamp_based_lookup(
            timestamped_buckets,
            3,    // lookback_bucket_count
            1000, // tumbling_window_ms
            4000, // start_ms
            6000, // end_ms
            1000, // step_ms
        );

        // All samples should be emitted with partial data (missing bucket is skipped)
        assert_eq!(
            results.len(),
            3,
            "Should produce 3 samples with partial data"
        );

        // t=4000: window [1000, 4000) contains buckets 1000, 2000 -> value=20, max_id=2
        assert_eq!(results[0].0, 4000);
        assert_eq!(results[0].1, 20.0, "2 buckets merged");
        assert_eq!(results[0].2, 2, "max bucket_id = 2");

        // t=5000: window [2000, 5000) contains buckets 2000, 4000 -> value=20, max_id=4
        assert_eq!(results[1].0, 5000);
        assert_eq!(results[1].1, 20.0, "2 buckets merged");
        assert_eq!(results[1].2, 4, "max bucket_id = 4");

        // t=6000: window [3000, 6000) contains buckets 4000, 5000 -> value=20, max_id=5
        assert_eq!(results[2].0, 6000);
        assert_eq!(results[2].1, 20.0, "2 buckets merged");
        assert_eq!(results[2].2, 5, "max bucket_id = 5");
    }

    #[test]
    fn test_timestamp_lookup_all_data_missing_for_window() {
        // Scenario: Query window where no buckets exist at all
        // Buckets at t=10000, 11000, 12000
        // Query range [1000, 3000], step=1000, lookback=3 buckets
        // All windows have no data -> should skip all samples

        let timestamped_buckets: Vec<(u64, Box<dyn AggregateCore>)> = vec![
            (10000, Box::new(MockBucketAccumulator::new(10, 10.0))),
            (11000, Box::new(MockBucketAccumulator::new(11, 10.0))),
            (12000, Box::new(MockBucketAccumulator::new(12, 10.0))),
        ];

        let results = simulate_timestamp_based_lookup(
            timestamped_buckets,
            3,    // lookback_bucket_count
            1000, // tumbling_window_ms
            1000, // start_ms
            3000, // end_ms
            1000, // step_ms
        );

        assert_eq!(
            results.len(),
            0,
            "Should produce 0 samples when all windows have no data"
        );
    }

    #[test]
    fn test_timestamp_lookup_full_data_matches_expected() {
        // Scenario: Full data available, should behave like contiguous case
        // Buckets at t=0, 1000, 2000, 3000, 4000
        // Query range [3000, 5000], step=1000, lookback=3 buckets
        //
        // Sample at t=3000: window [0, 3000) -> buckets 0, 1000, 2000 -> value=30
        // Sample at t=4000: window [1000, 4000) -> buckets 1000, 2000, 3000 -> value=30
        // Sample at t=5000: window [2000, 5000) -> buckets 2000, 3000, 4000 -> value=30

        let timestamped_buckets: Vec<(u64, Box<dyn AggregateCore>)> = vec![
            (0, Box::new(MockBucketAccumulator::new(0, 10.0))),
            (1000, Box::new(MockBucketAccumulator::new(1, 10.0))),
            (2000, Box::new(MockBucketAccumulator::new(2, 10.0))),
            (3000, Box::new(MockBucketAccumulator::new(3, 10.0))),
            (4000, Box::new(MockBucketAccumulator::new(4, 10.0))),
        ];

        let results = simulate_timestamp_based_lookup(
            timestamped_buckets,
            3,    // lookback_bucket_count
            1000, // tumbling_window_ms
            3000, // start_ms
            5000, // end_ms
            1000, // step_ms
        );

        assert_eq!(results.len(), 3, "Should produce 3 samples");

        assert_eq!(results[0], (3000, 30.0, 2), "t=3000: buckets 0,1,2");
        assert_eq!(results[1], (4000, 30.0, 3), "t=4000: buckets 1,2,3");
        assert_eq!(results[2], (5000, 30.0, 4), "t=5000: buckets 2,3,4");
    }

    #[test]
    fn test_timestamp_lookup_sparse_data() {
        // Scenario: Very sparse data - only every 3rd bucket exists
        // Buckets at t=0, 3000, 6000, 9000
        // Query range [3000, 9000], step=3000, lookback=3 buckets (3000ms)
        //
        // Sample at t=3000: window [0, 3000) -> bucket 0 -> value=10
        // Sample at t=6000: window [3000, 6000) -> bucket 3000 -> value=10
        // Sample at t=9000: window [6000, 9000) -> bucket 6000 -> value=10

        let timestamped_buckets: Vec<(u64, Box<dyn AggregateCore>)> = vec![
            (0, Box::new(MockBucketAccumulator::new(0, 10.0))),
            (3000, Box::new(MockBucketAccumulator::new(3, 10.0))),
            (6000, Box::new(MockBucketAccumulator::new(6, 10.0))),
            (9000, Box::new(MockBucketAccumulator::new(9, 10.0))),
        ];

        let results = simulate_timestamp_based_lookup(
            timestamped_buckets,
            3,    // lookback_bucket_count
            1000, // tumbling_window_ms
            3000, // start_ms
            9000, // end_ms
            3000, // step_ms
        );

        assert_eq!(
            results.len(),
            3,
            "Should produce 3 samples with sparse data"
        );

        // Each window only has 1 bucket because data is sparse
        assert_eq!(
            results[0],
            (3000, 10.0, 0),
            "t=3000: only bucket 0 in window"
        );
        assert_eq!(
            results[1],
            (6000, 10.0, 3),
            "t=6000: only bucket 3 in window"
        );
        assert_eq!(
            results[2],
            (9000, 10.0, 6),
            "t=9000: only bucket 6 in window"
        );
    }

    #[test]
    fn test_timestamp_lookup_missing_data_at_end() {
        // Scenario: Data missing at end of query range
        // Buckets at t=0, 1000, 2000
        // Query range [3000, 6000], step=1000, lookback=3 buckets
        //
        // Sample at t=3000: window [0, 3000) -> buckets 0, 1000, 2000 -> full data
        // Sample at t=4000: window [1000, 4000) -> buckets 1000, 2000 -> partial (missing 3000)
        // Sample at t=5000: window [2000, 5000) -> bucket 2000 -> partial
        // Sample at t=6000: window [3000, 6000) -> no buckets -> skip

        let timestamped_buckets: Vec<(u64, Box<dyn AggregateCore>)> = vec![
            (0, Box::new(MockBucketAccumulator::new(0, 10.0))),
            (1000, Box::new(MockBucketAccumulator::new(1, 10.0))),
            (2000, Box::new(MockBucketAccumulator::new(2, 10.0))),
        ];

        let results = simulate_timestamp_based_lookup(
            timestamped_buckets,
            3,    // lookback_bucket_count
            1000, // tumbling_window_ms
            3000, // start_ms
            6000, // end_ms
            1000, // step_ms
        );

        assert_eq!(
            results.len(),
            3,
            "Should produce 3 samples (last one skipped)"
        );

        assert_eq!(results[0], (3000, 30.0, 2), "t=3000: full window");
        assert_eq!(
            results[1],
            (4000, 20.0, 2),
            "t=4000: partial window (2 buckets)"
        );
        assert_eq!(
            results[2],
            (5000, 10.0, 2),
            "t=5000: partial window (1 bucket)"
        );
        // t=6000 is skipped because no data
    }
}

#[cfg(test)]
mod sketch_query_tests {
    // use crate::data_model::{CleanupPolicy, InferenceConfig, QueryLanguage, StreamingConfig};
    // use crate::engines::simple_engine::SimpleEngine;
    // use crate::stores::promsketch_store::PromSketchStore;
    // use crate::stores::{Store, TimestampedBucketsMap};
    // use std::collections::HashMap;
    // use std::sync::Arc;

    // /// Minimal no-op store — sketch queries bypass the store entirely
    // struct NoOpStore;

    // impl Store for NoOpStore {
    //     fn query_precomputed_output(
    //         &self,
    //         _: &str,
    //         _: u64,
    //         _: u64,
    //         _: u64,
    //     ) -> Result<TimestampedBucketsMap, Box<dyn std::error::Error + Send + Sync>> {
    //         panic!("NoOpStore should not be called for sketch queries");
    //     }
    //     fn query_precomputed_output_exact(
    //         &self,
    //         _: &str,
    //         _: u64,
    //         _: u64,
    //         _: u64,
    //     ) -> Result<TimestampedBucketsMap, Box<dyn std::error::Error + Send + Sync>> {
    //         panic!("NoOpStore should not be called for sketch queries");
    //     }
    //     fn insert_precomputed_output(
    //         &self,
    //         _: crate::data_model::PrecomputedOutput,
    //         _: Box<dyn crate::data_model::AggregateCore>,
    //     ) -> Result<(), Box<dyn std::error::Error + Send + Sync>> {
    //         panic!("NoOpStore should not be called for sketch queries");
    //     }
    //     fn insert_precomputed_output_batch(
    //         &self,
    //         _: Vec<(
    //             crate::data_model::PrecomputedOutput,
    //             Box<dyn crate::data_model::AggregateCore>,
    //         )>,
    //     ) -> Result<(), Box<dyn std::error::Error + Send + Sync>> {
    //         panic!("NoOpStore should not be called for sketch queries");
    //     }
    //     fn get_earliest_timestamp_per_aggregation_id(
    //         &self,
    //     ) -> Result<HashMap<u64, u64>, Box<dyn std::error::Error + Send + Sync>> {
    //         Ok(HashMap::new())
    //     }
    //     fn close(&self) -> Result<(), Box<dyn std::error::Error + Send + Sync>> {
    //         Ok(())
    //     }
    // }

    // /// Helper: create an engine with a populated PromSketchStore.
    // /// Inserts data points 1..=100 into a series with labels = `series_key`.
    // fn engine_with_sketch_data(series_key: &str) -> SimpleEngine {
    //     let ps = Arc::new(PromSketchStore::with_default_config());
    //     ps.ensure_all_sketches(series_key).unwrap();
    //     for i in 1..=100u64 {
    //         ps.sketch_insert(series_key, i, i as f64).unwrap();
    //     }

    //     let inference_config =
    //         InferenceConfig::new(QueryLanguage::promql, CleanupPolicy::NoCleanup);
    //     let streaming_config = Arc::new(StreamingConfig::default());

    //     SimpleEngine::new(
    //         Arc::new(NoOpStore),
    //         Some(ps),
    //         inference_config,
    //         streaming_config,
    //         15,
    //         QueryLanguage::promql,
    //     )
    // }

    // // ---- Instant query tests ----

    // #[test]
    // fn test_sketch_instant_entropy_over_time() {
    //     let engine = engine_with_sketch_data("mymetric");
    //     // Query at time 0.1s (= 100ms) with a 100ms range
    //     let result = engine.handle_query_promql("entropy_over_time(mymetric[100s])".into(), 0.1);
    //     assert!(result.is_some(), "entropy_over_time should return a result");
    //     let (labels, qr) = result.unwrap();
    //     assert!(!labels.labels.is_empty());
    //     if let crate::engines::query_result::QueryResult::Vector(iv) = qr {
    //         assert!(!iv.values.is_empty(), "should have at least one result");
    //         let val = iv.values[0].value;
    //         assert!(val >= 0.0, "entropy should be non-negative, got {}", val);
    //     } else {
    //         panic!("expected Vector result");
    //     }
    // }

    // #[test]
    // fn test_sketch_instant_quantile_over_time() {
    //     let engine = engine_with_sketch_data("mymetric");
    //     let result =
    //         engine.handle_query_promql("quantile_over_time(0.5, mymetric[100s])".into(), 0.1);
    //     assert!(
    //         result.is_some(),
    //         "quantile_over_time should return a result"
    //     );
    //     let (_labels, qr) = result.unwrap();
    //     if let crate::engines::query_result::QueryResult::Vector(iv) = qr {
    //         assert!(!iv.values.is_empty());
    //         let val = iv.values[0].value;
    //         // Median of 1..100 should be roughly 50
    //         assert!(
    //             val > 20.0 && val < 80.0,
    //             "median should be roughly 50, got {}",
    //             val
    //         );
    //     } else {
    //         panic!("expected Vector result");
    //     }
    // }

    // #[test]
    // fn test_sketch_instant_avg_over_time() {
    //     let engine = engine_with_sketch_data("cpu");
    //     let result = engine.handle_query_promql("avg_over_time(cpu[100s])".into(), 0.1);
    //     assert!(result.is_some(), "avg_over_time should return a result");
    //     let (_labels, qr) = result.unwrap();
    //     if let crate::engines::query_result::QueryResult::Vector(iv) = qr {
    //         assert!(!iv.values.is_empty());
    //         let val = iv.values[0].value;
    //         // avg of 1..100 = 50.5
    //         assert!(val > 30.0 && val < 70.0, "avg should be ~50.5, got {}", val);
    //     } else {
    //         panic!("expected Vector result");
    //     }
    // }

    // #[test]
    // fn test_sketch_instant_returns_none_without_store() {
    //     // Engine with promsketch_store = None
    //     let inference_config =
    //         InferenceConfig::new(QueryLanguage::promql, CleanupPolicy::NoCleanup);
    //     let streaming_config = Arc::new(StreamingConfig::default());
    //     let engine = SimpleEngine::new(
    //         Arc::new(NoOpStore),
    //         None,
    //         inference_config,
    //         streaming_config,
    //         15,
    //         QueryLanguage::promql,
    //     );
    //     // Sketch function should fall through (return None) without panicking
    //     let result = engine.handle_sketch_query_promql("entropy_over_time(metric[5m])", 100.0);
    //     assert!(result.is_none());
    // }

    // #[test]
    // fn test_sketch_instant_returns_none_for_non_sketch_function() {
    //     let engine = engine_with_sketch_data("mymetric");
    //     // "rate" is not sketch-backed, so should return None from sketch path
    //     let result = engine.handle_sketch_query_promql("rate(mymetric[100s])", 0.1);
    //     assert!(result.is_none());
    // }

    // #[test]
    // fn test_sketch_instant_returns_none_for_missing_series() {
    //     let engine = engine_with_sketch_data("mymetric");
    //     // Query a metric that doesn't exist in the sketch store
    //     let result = engine.handle_sketch_query_promql("entropy_over_time(nonexistent[100s])", 0.1);
    //     assert!(result.is_none());
    // }

    // ---- Range query tests ----

    // #[test]
    // fn test_sketch_range_entropy_over_time() {
    //     let engine = engine_with_sketch_data("mymetric");
    //     // Range query: start=0.01, end=0.1 (10ms to 100ms), step=0.01 (10ms)
    //     // with a 50ms window [50s range]
    //     let result = engine.handle_range_query_promql(
    //         "entropy_over_time(mymetric[50s])".into(),
    //         0.01,
    //         0.1,
    //         0.01,
    //     );
    //     assert!(
    //         result.is_some(),
    //         "sketch range query should return a result"
    //     );
    //     let (_labels, qr) = result.unwrap();
    //     if let crate::engines::query_result::QueryResult::Matrix(rv) = qr {
    //         assert!(!rv.values.is_empty(), "should have at least one series");
    //         let samples = &rv.values[0].samples;
    //         assert!(
    //             samples.len() > 1,
    //             "range query should produce multiple samples, got {}",
    //             samples.len()
    //         );
    //         for sample in samples {
    //             assert!(
    //                 sample.value >= 0.0,
    //                 "entropy should be non-negative, got {}",
    //                 sample.value
    //             );
    //         }
    //     } else {
    //         panic!("expected Matrix result");
    //     }
    // }

    // #[test]
    // fn test_sketch_range_returns_none_without_store() {
    //     let inference_config =
    //         InferenceConfig::new(QueryLanguage::promql, CleanupPolicy::NoCleanup);
    //     let streaming_config = Arc::new(StreamingConfig::default());
    //     let engine = SimpleEngine::new(
    //         Arc::new(NoOpStore),
    //         None,
    //         inference_config,
    //         streaming_config,
    //         15,
    //         QueryLanguage::promql,
    //     );
    //     let result = engine.handle_sketch_range_query_promql(
    //         "entropy_over_time(metric[5m])",
    //         0.0,
    //         100.0,
    //         10.0,
    //     );
    //     assert!(result.is_none());
    // }

    // #[test]
    // fn test_sketch_range_returns_none_for_non_sketch_function() {
    //     let engine = engine_with_sketch_data("mymetric");
    //     let result =
    //         engine.handle_sketch_range_query_promql("rate(mymetric[100s])", 0.01, 0.1, 0.01);
    //     assert!(result.is_none());
    // }
}
