mod common;
pub mod global;
pub mod legacy;
pub mod per_key;

use crate::data_model::{
    AggregateCore, CleanupPolicy, KeyByLabelValues, LockStrategy, PrecomputedOutput,
    StreamingConfig,
};
use crate::stores::{Store, StoreResult, TimestampedBucketsMap};
use global::SimpleMapStoreGlobal;
use per_key::SimpleMapStorePerKey;
use serde::Serialize;
use std::collections::HashMap;
use std::sync::Arc;

/// Diagnostic snapshot from a single aggregation ID in the store.
#[derive(Debug, Clone, Serialize)]
pub struct AggregationDiagnostic {
    pub aggregation_id: u64,
    pub aggregation_type: String,
    pub aggregation_sub_type: String,
    pub metric: String,
    pub window_size_ms: u64,
    pub num_aggregates_to_retain: Option<u64>,
    pub time_map_len: usize,
    pub read_counts_len: usize,
    pub num_aggregate_objects: usize,
    pub accumulator_estimated_bytes: usize,
    pub store_metadata_estimated_bytes: usize,
    pub total_estimated_memory_bytes: usize,
    pub sketch_bytes: usize,
}

/// Diagnostic snapshot of the entire store.
#[derive(Debug, Clone, Serialize)]
pub struct StoreDiagnostics {
    pub num_aggregations: usize,
    pub total_time_map_entries: usize,
    pub total_accumulator_estimated_bytes: usize,
    pub total_store_metadata_estimated_bytes: usize,
    pub total_estimated_memory_bytes: usize,
    pub total_sketch_bytes: usize,
    pub per_aggregation: Vec<AggregationDiagnostic>,
}

/// Enum wrapper that dispatches to either global or per-key lock implementation
pub enum SimpleMapStore {
    Global(SimpleMapStoreGlobal),
    PerKey(SimpleMapStorePerKey),
}

impl SimpleMapStore {
    /// Constructor with default strategy (backward compatibility for tests)
    pub fn new(streaming_config: Arc<StreamingConfig>, cleanup_policy: CleanupPolicy) -> Self {
        Self::new_with_strategy(streaming_config, cleanup_policy, LockStrategy::PerKey)
    }

    /// Collect diagnostic info for memory investigation.
    pub fn diagnostic_info(&self) -> StoreDiagnostics {
        match self {
            SimpleMapStore::Global(store) => store.diagnostic_info(),
            SimpleMapStore::PerKey(store) => store.diagnostic_info(),
        }
    }

    /// Constructor with explicit lock strategy (used by main.rs)
    pub fn new_with_strategy(
        streaming_config: Arc<StreamingConfig>,
        cleanup_policy: CleanupPolicy,
        lock_strategy: LockStrategy,
    ) -> Self {
        match lock_strategy {
            LockStrategy::Global => {
                SimpleMapStore::Global(SimpleMapStoreGlobal::new(streaming_config, cleanup_policy))
            }
            LockStrategy::PerKey => {
                SimpleMapStore::PerKey(SimpleMapStorePerKey::new(streaming_config, cleanup_policy))
            }
        }
    }

    /// Replace the streaming config at runtime. Delegates to the active variant.
    pub fn update_streaming_config(&self, new_config: StreamingConfig) {
        match self {
            SimpleMapStore::Global(store) => store.update_streaming_config(new_config),
            SimpleMapStore::PerKey(store) => store.update_streaming_config(new_config),
        }
    }
}

#[async_trait::async_trait]
impl Store for SimpleMapStore {
    fn data_revision(&self) -> u64 {
        match self {
            SimpleMapStore::Global(store) => store.data_revision(),
            SimpleMapStore::PerKey(store) => store.data_revision(),
        }
    }

    fn visit_multiple_sum_pane_entries(
        &self,
        metric: &str,
        aggregation_id: u64,
        start: u64,
        end: u64,
        visitor: &mut dyn FnMut(&KeyByLabelValues, f64) -> bool,
    ) -> Result<
        Option<crate::stores::MultipleSumVisitStats>,
        Box<dyn std::error::Error + Send + Sync>,
    > {
        match self {
            SimpleMapStore::Global(store) => {
                store.visit_multiple_sum_pane_entries(metric, aggregation_id, start, end, visitor)
            }
            SimpleMapStore::PerKey(store) => {
                store.visit_multiple_sum_pane_entries(metric, aggregation_id, start, end, visitor)
            }
        }
    }

    fn visit_multiple_sum_groups(
        &self,
        metric: &str,
        aggregation_id: u64,
        start: u64,
        end: u64,
        visitor: &mut dyn FnMut(&KeyByLabelValues, f64) -> bool,
    ) -> Result<
        Option<crate::stores::MultipleSumVisitStats>,
        Box<dyn std::error::Error + Send + Sync>,
    > {
        match self {
            SimpleMapStore::Global(store) => {
                store.visit_multiple_sum_groups(metric, aggregation_id, start, end, visitor)
            }
            SimpleMapStore::PerKey(store) => {
                store.visit_multiple_sum_groups(metric, aggregation_id, start, end, visitor)
            }
        }
    }

    fn visit_multiple_sum_groups_filtered(
        &self,
        metric: &str,
        aggregation_id: u64,
        start: u64,
        end: u64,
        outer_predicate: &mut dyn FnMut(&Option<KeyByLabelValues>) -> bool,
        visitor: &mut dyn FnMut(&KeyByLabelValues, f64) -> bool,
    ) -> Result<
        Option<crate::stores::MultipleSumVisitStats>,
        Box<dyn std::error::Error + Send + Sync>,
    > {
        match self {
            SimpleMapStore::Global(store) => store.visit_multiple_sum_groups_filtered(
                metric,
                aggregation_id,
                start,
                end,
                outer_predicate,
                visitor,
            ),
            SimpleMapStore::PerKey(store) => store.visit_multiple_sum_groups_filtered(
                metric,
                aggregation_id,
                start,
                end,
                outer_predicate,
                visitor,
            ),
        }
    }

    fn visit_single_pane(
        &self,
        metric: &str,
        aggregation_id: u64,
        start: u64,
        end: u64,
        visitor: &mut dyn FnMut(&Option<KeyByLabelValues>, &dyn AggregateCore),
    ) -> Result<
        Option<crate::stores::BorrowedPaneVisitStats>,
        Box<dyn std::error::Error + Send + Sync>,
    > {
        match self {
            SimpleMapStore::Global(store) => {
                store.visit_single_pane(metric, aggregation_id, start, end, visitor)
            }
            SimpleMapStore::PerKey(store) => {
                store.visit_single_pane(metric, aggregation_id, start, end, visitor)
            }
        }
    }

    fn insert_precomputed_output(
        &self,
        output: PrecomputedOutput,
        precompute: Box<dyn AggregateCore>,
    ) -> StoreResult<()> {
        match self {
            SimpleMapStore::Global(store) => store.insert_precomputed_output(output, precompute),
            SimpleMapStore::PerKey(store) => store.insert_precomputed_output(output, precompute),
        }
    }

    fn insert_precomputed_output_batch(
        &self,
        outputs: Vec<(PrecomputedOutput, Box<dyn AggregateCore>)>,
    ) -> StoreResult<()> {
        match self {
            SimpleMapStore::Global(store) => store.insert_precomputed_output_batch(outputs),
            SimpleMapStore::PerKey(store) => store.insert_precomputed_output_batch(outputs),
        }
    }

    fn query_precomputed_output(
        &self,
        metric: &str,
        aggregation_id: u64,
        start: u64,
        end: u64,
    ) -> Result<TimestampedBucketsMap, Box<dyn std::error::Error + Send + Sync>> {
        match self {
            SimpleMapStore::Global(store) => {
                store.query_precomputed_output(metric, aggregation_id, start, end)
            }
            SimpleMapStore::PerKey(store) => {
                store.query_precomputed_output(metric, aggregation_id, start, end)
            }
        }
    }

    fn query_precomputed_output_filtered(
        &self,
        metric: &str,
        aggregation_id: u64,
        start: u64,
        end: u64,
        predicate: &mut dyn FnMut(&Option<KeyByLabelValues>) -> bool,
    ) -> Result<TimestampedBucketsMap, Box<dyn std::error::Error + Send + Sync>> {
        match self {
            SimpleMapStore::Global(store) => store.query_precomputed_output_filtered(
                metric,
                aggregation_id,
                start,
                end,
                predicate,
            ),
            SimpleMapStore::PerKey(store) => store.query_precomputed_output_filtered(
                metric,
                aggregation_id,
                start,
                end,
                predicate,
            ),
        }
    }

    fn query_precomputed_output_exact(
        &self,
        metric: &str,
        aggregation_id: u64,
        exact_start: u64,
        exact_end: u64,
    ) -> Result<TimestampedBucketsMap, Box<dyn std::error::Error + Send + Sync>> {
        match self {
            SimpleMapStore::Global(store) => {
                store.query_precomputed_output_exact(metric, aggregation_id, exact_start, exact_end)
            }
            SimpleMapStore::PerKey(store) => {
                store.query_precomputed_output_exact(metric, aggregation_id, exact_start, exact_end)
            }
        }
    }

    fn get_earliest_timestamp_per_aggregation_id(
        &self,
    ) -> Result<HashMap<u64, u64>, Box<dyn std::error::Error + Send + Sync>> {
        match self {
            SimpleMapStore::Global(store) => store.get_earliest_timestamp_per_aggregation_id(),
            SimpleMapStore::PerKey(store) => store.get_earliest_timestamp_per_aggregation_id(),
        }
    }

    fn diagnostic_info(&self) -> Option<StoreDiagnostics> {
        Some(SimpleMapStore::diagnostic_info(self))
    }

    fn close(&self) -> StoreResult<()> {
        match self {
            SimpleMapStore::Global(store) => store.close(),
            SimpleMapStore::PerKey(store) => store.close(),
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::data_model::{AggregationType, PrecomputedOutput};
    use crate::precompute_operators::multiple_sum_accumulator::MultipleSumAccumulator;
    use crate::precompute_operators::set_aggregator_accumulator::SetAggregatorAccumulator;
    use crate::precompute_operators::sum_accumulator::SumAccumulator;
    use crate::stores::Store;
    use asap_types::aggregation_config::AggregationConfig;
    use asap_types::enums::WindowType;
    use promql_utilities::data_model::key_by_label_names::KeyByLabelNames;
    use std::collections::HashMap;

    fn make_agg_config(id: u64, metric: &str) -> AggregationConfig {
        AggregationConfig::new(
            id,
            AggregationType::SingleSubpopulation,
            "Sum".to_string(),
            HashMap::new(),
            KeyByLabelNames::new(vec![]),
            KeyByLabelNames::new(vec![]),
            KeyByLabelNames::new(vec![]),
            String::new(),
            10_000,
            0,
            WindowType::Tumbling,
            0, // offset_ms
            metric.to_string(),
            metric.to_string(),
            None,
            None,
            None,
            None,
        )
    }

    /// Verify that `update_streaming_config` makes newly added aggregation IDs visible
    /// to the store. Inserts for an unknown agg_id are silently dropped; after a config
    /// update that adds the agg_id, inserts are accepted and queryable.
    ///
    /// Tested for both the Global and PerKey variants.
    #[test]
    fn test_update_streaming_config_accepts_new_agg_insert() {
        for strategy in [LockStrategy::Global, LockStrategy::PerKey] {
            let store = SimpleMapStore::new_with_strategy(
                Arc::new(StreamingConfig::new(HashMap::new())),
                CleanupPolicy::NoCleanup,
                strategy,
            );

            // Insert for unknown agg_id=1 — should be silently dropped.
            store
                .insert_precomputed_output(
                    PrecomputedOutput::new(0, 10_000, None, 1),
                    Box::new(SumAccumulator::with_sum(99.0)),
                )
                .unwrap();
            let result = store.query_precomputed_output("cpu", 1, 0, 20_000).unwrap();
            assert!(
                result.is_empty(),
                "insert for unknown agg_id should be silently dropped ({strategy:?})"
            );

            // Update streaming config to include agg_id=1.
            let mut agg_configs = HashMap::new();
            agg_configs.insert(1, make_agg_config(1, "cpu"));
            store.update_streaming_config(StreamingConfig::new(agg_configs));

            // Insert again — now accepted.
            store
                .insert_precomputed_output(
                    PrecomputedOutput::new(0, 10_000, None, 1),
                    Box::new(SumAccumulator::with_sum(42.0)),
                )
                .unwrap();
            let result = store.query_precomputed_output("cpu", 1, 0, 20_000).unwrap();
            assert!(
                !result.is_empty(),
                "insert after config update should be accepted ({strategy:?})"
            );
        }
    }

    #[test]
    fn filtered_range_query_materializes_only_matching_outer_groups() {
        for strategy in [LockStrategy::Global, LockStrategy::PerKey] {
            let store = SimpleMapStore::new_with_strategy(
                Arc::new(StreamingConfig::new(HashMap::from([(
                    2,
                    make_agg_config(2, "counts"),
                )]))),
                CleanupPolicy::NoCleanup,
                strategy,
            );
            for (resource, value) in [("wanted", 2.0), ("unrelated", 99.0)] {
                store
                    .insert_precomputed_output(
                        PrecomputedOutput::new(
                            0,
                            10_000,
                            Some(KeyByLabelValues::new_with_labels(vec![resource.into()])),
                            2,
                        ),
                        Box::new(SumAccumulator::with_sum(value)),
                    )
                    .unwrap();
            }
            let mut predicate = |key: &Option<KeyByLabelValues>| {
                key.as_ref()
                    .and_then(|key| key.labels.first())
                    .map(String::as_str)
                    == Some("wanted")
            };
            let result = store
                .query_precomputed_output_filtered("counts", 2, 0, 10_000, &mut predicate)
                .unwrap();
            assert_eq!(result.len(), 1, "strategy={strategy:?}");
            assert!(
                result.contains_key(&Some(KeyByLabelValues::new_with_labels(vec![
                    "wanted".into()
                ])))
            );
        }
    }

    #[test]
    fn borrowed_single_pane_cardinality_reads_shared_state_without_deep_clone() {
        for strategy in [LockStrategy::Global, LockStrategy::PerKey] {
            let mut config = make_agg_config(7, "distinct_values");
            config.aggregation_type = AggregationType::SetAggregator;
            let store = SimpleMapStore::new_with_strategy(
                Arc::new(StreamingConfig::new(HashMap::from([(7, config)]))),
                CleanupPolicy::NoCleanup,
                strategy,
            );
            let group = KeyByLabelValues::new_with_labels(vec!["pfx".into(), "peer".into()]);
            let mut set = SetAggregatorAccumulator::new();
            set.add_key(KeyByLabelValues::new_with_labels(vec!["a".into()]));
            set.add_key(KeyByLabelValues::new_with_labels(vec!["b".into()]));
            store
                .insert_precomputed_output(
                    PrecomputedOutput::new(0, 10_000, Some(group.clone()), 7),
                    Box::new(set),
                )
                .unwrap();

            SetAggregatorAccumulator::reset_deep_clone_count();
            for _ in 0..2 {
                let mut rows = Vec::new();
                let stats = store
                    .visit_single_pane("distinct_values", 7, 0, 10_000, &mut |key, agg| {
                        rows.push((
                            key.clone().unwrap(),
                            agg.query_statistic(
                                promql_utilities::query_logics::enums::Statistic::Cardinality,
                                &None,
                                &HashMap::new(),
                            )
                            .unwrap(),
                        ));
                    })
                    .unwrap()
                    .unwrap();
                assert_eq!(stats.groups_visited, 1);
                assert_eq!(rows, vec![(group.clone(), 2.0)]);
            }
            assert_eq!(SetAggregatorAccumulator::deep_clone_count(), 0);
        }
    }

    #[test]
    fn borrowed_single_pane_falls_back_when_multiple_panes_match() {
        let mut config = make_agg_config(8, "distinct_values");
        config.aggregation_type = AggregationType::SetAggregator;
        let store = SimpleMapStore::new_with_strategy(
            Arc::new(StreamingConfig::new(HashMap::from([(8, config)]))),
            CleanupPolicy::NoCleanup,
            LockStrategy::PerKey,
        );
        for (start, end) in [(0, 10_000), (10_000, 20_000)] {
            store
                .insert_precomputed_output(
                    PrecomputedOutput::new(
                        start,
                        end,
                        Some(KeyByLabelValues::new_with_labels(vec!["pfx".into()])),
                        8,
                    ),
                    Box::new(SetAggregatorAccumulator::new()),
                )
                .unwrap();
        }
        let result = store
            .visit_single_pane("distinct_values", 8, 0, 20_000, &mut |_, _| {
                panic!("multi-pane fallback must not invoke the borrowed visitor")
            })
            .unwrap();
        assert!(result.is_none());
    }

    #[test]
    fn multiple_sum_visitor_borrows_one_pane_and_sums_multiple_panes() {
        for strategy in [LockStrategy::Global, LockStrategy::PerKey] {
            let mut config = make_agg_config(9, "counts");
            config.aggregation_type = AggregationType::MultipleSum;
            let store = SimpleMapStore::new_with_strategy(
                Arc::new(StreamingConfig::new(HashMap::from([(9, config)]))),
                CleanupPolicy::NoCleanup,
                strategy,
            );
            let a = KeyByLabelValues::new_with_labels(vec!["a".into()]);
            let b = KeyByLabelValues::new_with_labels(vec!["b".into()]);
            let c = KeyByLabelValues::new_with_labels(vec!["c".into()]);
            for (start, values) in [
                (0, vec![(a.clone(), 2.0), (b.clone(), 3.0)]),
                (10_000, vec![(a.clone(), 5.0), (c.clone(), 7.0)]),
            ] {
                let mut acc = MultipleSumAccumulator::new();
                for (key, value) in values {
                    acc.add_sum(key, value);
                }
                store
                    .insert_precomputed_output(
                        PrecomputedOutput::new(start, start + 10_000, None, 9),
                        Box::new(acc),
                    )
                    .unwrap();
            }

            let mut one = HashMap::new();
            let stats = store
                .visit_multiple_sum_groups("counts", 9, 0, 10_000, &mut |k, v| {
                    one.insert(k.clone(), v);
                    true
                })
                .unwrap()
                .unwrap();
            assert_eq!(one, HashMap::from([(a.clone(), 2.0), (b.clone(), 3.0)]));
            assert_eq!(stats.panes_read, 1);
            assert_eq!(stats.group_keys_cloned, 0);
            assert_eq!(stats.boxed_accumulator_clones, 0);

            let mut both = HashMap::new();
            let stats = store
                .visit_multiple_sum_groups("counts", 9, 0, 20_000, &mut |k, v| {
                    both.insert(k.clone(), v);
                    true
                })
                .unwrap()
                .unwrap();
            assert_eq!(both, HashMap::from([(a.clone(), 7.0), (b, 3.0), (c, 7.0)]));
            assert_eq!(stats.panes_read, 2);
            assert_eq!(stats.groups_visited, 3);
            assert_eq!(stats.boxed_accumulator_clones, 0);
        }
    }

    #[test]
    fn filtered_multiple_sum_visitor_selects_outer_groups_before_merging() {
        for strategy in [LockStrategy::Global, LockStrategy::PerKey] {
            let mut config = make_agg_config(10, "counts");
            config.aggregation_type = AggregationType::MultipleSum;
            let store = SimpleMapStore::new_with_strategy(
                Arc::new(StreamingConfig::new(HashMap::from([(10, config)]))),
                CleanupPolicy::NoCleanup,
                strategy,
            );
            let inner = KeyByLabelValues::new_with_labels(vec!["shared-prefix".into()]);
            for (resource, value) in [("rrc00", 2.0), ("rrc01", 50.0)] {
                let mut acc = MultipleSumAccumulator::new();
                acc.add_sum(inner.clone(), value);
                store
                    .insert_precomputed_output(
                        PrecomputedOutput::new(
                            0,
                            10_000,
                            Some(KeyByLabelValues::new_with_labels(vec![resource.into()])),
                            10,
                        ),
                        Box::new(acc),
                    )
                    .unwrap();
            }
            assert_eq!(store.data_revision(), 2);

            let mut selected = HashMap::new();
            let stats = store
                .visit_multiple_sum_groups_filtered(
                    "counts",
                    10,
                    0,
                    10_000,
                    &mut |outer| {
                        outer
                            .as_ref()
                            .and_then(|key| key.get(0))
                            .map(String::as_str)
                            == Some("rrc00")
                    },
                    &mut |key, value| {
                        selected.insert(key.clone(), value);
                        true
                    },
                )
                .unwrap()
                .unwrap();
            assert_eq!(selected, HashMap::from([(inner, 2.0)]));
            assert_eq!(stats.panes_read, 1);
            assert_eq!(stats.groups_visited, 1);
            assert_eq!(stats.boxed_accumulator_clones, 0);
        }
    }
}
