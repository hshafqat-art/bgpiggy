use crate::data_model::{AggregateCore, KeyByLabelValues, PrecomputedOutput};
use crate::stores::simple_map_store::StoreDiagnostics;
use std::collections::HashMap;
use std::sync::Arc;

/// A bucket with its timestamp range: ((start_timestamp, end_timestamp), aggregate)
pub type TimestampedBucket = ((u64, u64), Arc<dyn AggregateCore>);

/// Map from key to timestamped buckets (sparse - only contains buckets that exist)
pub type TimestampedBucketsMap = HashMap<Option<KeyByLabelValues>, Vec<TimestampedBucket>>;

/// Diagnostics from a borrowed, single-pane store scan. The callback sees
/// accumulator references while the store's read guard is held, so callers can
/// project scalar values without cloning large accumulator payloads.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct BorrowedPaneVisitStats {
    pub groups_visited: usize,
}

#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct MultipleSumVisitStats {
    pub panes_read: usize,
    pub groups_visited: usize,
    pub group_keys_cloned: usize,
    pub boxed_accumulator_clones: usize,
}

/// Trait defining the interface for precomputed data storage backends
// #[async_trait::async_trait]
pub trait Store: Send + Sync {
    /// Monotonic revision of query-visible maintained state. Implementations
    /// increment it after each successful mutation batch. Query engines can
    /// safely reuse a completed result only while this value is unchanged.
    /// Zero means revision-aware completed-result reuse is unsupported.
    fn data_revision(&self) -> u64 {
        0
    }

    /// Visit every group in a range only when that range resolves to exactly
    /// one physical pane. Implementations return `Ok(None)` when the store
    /// cannot provide this borrowed fast path or when multiple panes match;
    /// callers must then use the ordinary owned/merge path.
    fn visit_single_pane(
        &self,
        _metric: &str,
        _aggregation_id: u64,
        _start: u64,
        _end: u64,
        _visitor: &mut dyn FnMut(&Option<KeyByLabelValues>, &dyn AggregateCore),
    ) -> Result<Option<BorrowedPaneVisitStats>, Box<dyn std::error::Error + Send + Sync>> {
        Ok(None)
    }

    /// Visit finalized per-group values from a MultipleSum state. A single
    /// pane is borrowed directly. Multiple panes are reduced into a scalar
    /// key/value map, without cloning boxed accumulators.
    fn visit_multiple_sum_groups(
        &self,
        _metric: &str,
        _aggregation_id: u64,
        _start: u64,
        _end: u64,
        _visitor: &mut dyn FnMut(&KeyByLabelValues, f64) -> bool,
    ) -> Result<Option<MultipleSumVisitStats>, Box<dyn std::error::Error + Send + Sync>> {
        Ok(None)
    }

    /// Visit finalized MultipleSum values after selecting physical outer
    /// groups. This is the resource-aware counterpart of
    /// `visit_multiple_sum_groups`: planner-lifted predicates (for example a
    /// collector, peer, or prefix fixed by a dashboard panel) are evaluated
    /// before any per-group scalar map is merged.
    fn visit_multiple_sum_groups_filtered(
        &self,
        _metric: &str,
        _aggregation_id: u64,
        _start: u64,
        _end: u64,
        _outer_predicate: &mut dyn FnMut(&Option<KeyByLabelValues>) -> bool,
        _visitor: &mut dyn FnMut(&KeyByLabelValues, f64) -> bool,
    ) -> Result<Option<MultipleSumVisitStats>, Box<dyn std::error::Error + Send + Sync>> {
        Ok(None)
    }

    /// Visit the raw per-pane entries backing a MultipleSum range without
    /// first merging them into a temporary owned map. Callers that already
    /// have a final keyed reduction can accumulate these borrowed entries
    /// directly, avoiding one full key clone per group in the store layer.
    fn visit_multiple_sum_pane_entries(
        &self,
        _metric: &str,
        _aggregation_id: u64,
        _start: u64,
        _end: u64,
        _visitor: &mut dyn FnMut(&KeyByLabelValues, f64) -> bool,
    ) -> Result<Option<MultipleSumVisitStats>, Box<dyn std::error::Error + Send + Sync>> {
        Ok(None)
    }

    /// Insert a single precomputed output
    fn insert_precomputed_output(
        &self,
        output: PrecomputedOutput,
        precompute: Box<dyn AggregateCore>,
    ) -> Result<(), Box<dyn std::error::Error + Send + Sync>>;

    /// Insert multiple precomputed outputs in a batch (for Kafka consumer)
    fn insert_precomputed_output_batch(
        &self,
        outputs: Vec<(PrecomputedOutput, Box<dyn AggregateCore>)>,
    ) -> Result<(), Box<dyn std::error::Error + Send + Sync>>;

    /// Query precomputed outputs for a given metric and time range.
    /// Returns timestamped buckets sorted by timestamp.
    /// Results are sparse - only contains buckets that actually exist.
    fn query_precomputed_output(
        &self,
        metric: &str,
        aggregation_id: u64,
        start: u64,
        end: u64,
    ) -> Result<TimestampedBucketsMap, Box<dyn std::error::Error + Send + Sync>>;

    /// Query a time range while selecting physical groups before their
    /// accumulator Arcs are copied into the result map.  Planner-lifted
    /// predicates use this to avoid materializing every tenant/resource
    /// group and discarding all but one in the query engine.
    ///
    /// Stores without a native filtered scan retain correctness through this
    /// default implementation; in-memory stores override it to push the
    /// predicate below result materialization.
    fn query_precomputed_output_filtered(
        &self,
        metric: &str,
        aggregation_id: u64,
        start: u64,
        end: u64,
        predicate: &mut dyn FnMut(&Option<KeyByLabelValues>) -> bool,
    ) -> Result<TimestampedBucketsMap, Box<dyn std::error::Error + Send + Sync>> {
        let mut outputs = self.query_precomputed_output(metric, aggregation_id, start, end)?;
        outputs.retain(|key, _| predicate(key));
        Ok(outputs)
    }

    /// Query precomputed outputs for exact timestamp match (Issue #236 - Sliding Windows)
    ///
    /// For sliding windows, we need to find a precompute with EXACTLY matching start and end timestamps.
    /// This is used to retrieve a single sliding window aggregate without merging.
    ///
    /// Returns precomputes only if an exact match is found for the timestamp range [exact_start, exact_end].
    /// Returns empty HashMap if no exact match exists (strict matching, no tolerance).
    fn query_precomputed_output_exact(
        &self,
        metric: &str,
        aggregation_id: u64,
        exact_start: u64,
        exact_end: u64,
    ) -> Result<TimestampedBucketsMap, Box<dyn std::error::Error + Send + Sync>>;

    /// Get earliest timestamp for each aggregation ID (for monitoring)
    fn get_earliest_timestamp_per_aggregation_id(
        &self,
    ) -> Result<HashMap<u64, u64>, Box<dyn std::error::Error + Send + Sync>>;

    /// Optional diagnostic snapshot for stores that can report recovered state
    /// size by aggregation ID.
    fn diagnostic_info(&self) -> Option<StoreDiagnostics> {
        None
    }

    /// Close the store and clean up resources
    fn close(&self) -> Result<(), Box<dyn std::error::Error + Send + Sync>>;
}

/// Result type for store operations
pub type StoreResult<T> = Result<T, Box<dyn std::error::Error + Send + Sync>>;
